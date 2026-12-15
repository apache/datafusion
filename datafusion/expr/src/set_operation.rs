// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Internal logical handoff for INTERSECT ALL and EXCEPT ALL.

use std::fmt;
use std::sync::{Arc, LazyLock};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::float_semantics::has_float_leaf;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Dependency, HashSet, JoinType, NullEquality, Result,
    internal_err, plan_err,
};
use datafusion_expr_common::type_coercion::binary::BinaryTypeCoercer;

use crate::expr::{Cast, WindowFunction};
use crate::logical_plan::{Extension, UserDefinedLogicalNodeCore};
use crate::row_number::RowNumber;
use crate::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, Projection,
    ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    Window, WindowUDF, build_join_schema, requalify_sides_if_needed,
};

/// The bag law and intersection schema policy carried by a set operation.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd)]
pub enum SetOperationKind {
    /// Intersection with the primary input's nullability.
    IntersectAll,
    /// Intersection with Substrait's nullability derived from both inputs.
    IntersectAllWithRequiredFields,
    /// Subtraction with the primary input's nullability.
    ExceptAll,
}

/// Carries the inputs and multiplicity law until coercion and decorrelation are complete.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SetOperation {
    left: Arc<LogicalPlan>,
    right: Arc<LogicalPlan>,
    kind: SetOperationKind,
    schema: DFSchemaRef,
}

impl SetOperation {
    /// Builds an ALL set operation. Substrait can require fields supplied by either input.
    pub fn plan(
        left: LogicalPlan,
        right: LogicalPlan,
        kind: SetOperationKind,
    ) -> Result<LogicalPlan> {
        let (left, right, _) = requalify_sides_if_needed(
            LogicalPlanBuilder::from(left),
            LogicalPlanBuilder::from(right),
        )?;
        let set = Self::try_new(Arc::new(left.build()?), Arc::new(right.build()?), kind)?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(set),
        }))
    }

    fn try_new(
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        kind: SetOperationKind,
    ) -> Result<Self> {
        let left_len = left.schema().fields().len();
        let right_len = right.schema().fields().len();
        if left_len != right_len {
            return plan_err!(
                "INTERSECT/EXCEPT query must have the same number of columns. Left is {left_len} and right is {right_len}."
            );
        }
        let schema =
            build_join_schema(left.schema(), right.schema(), &JoinType::LeftSemi)?;
        let schema = if kind == SetOperationKind::IntersectAllWithRequiredFields {
            let fields = schema
                .iter()
                .zip(right.schema().fields())
                .map(|((qualifier, left), right)| {
                    let field = if from_right(left, right) {
                        Arc::new(left.as_ref().clone().with_nullable(false))
                    } else {
                        Arc::clone(left)
                    };
                    (qualifier.cloned(), field)
                })
                .collect();
            DFSchema::new_with_metadata(fields, schema.metadata().clone())?
        } else {
            schema
        };
        Ok(Self {
            left,
            right,
            kind,
            schema: Arc::new(schema),
        })
    }

    /// Returns the input plans in primary and secondary order.
    pub fn sides(&self) -> (&Arc<LogicalPlan>, &Arc<LogicalPlan>) {
        (&self.left, &self.right)
    }

    /// Returns the operation and its output nullability semantics.
    pub fn kind(&self) -> SetOperationKind {
        self.kind
    }

    /// Uses membership when each left comparison key occurs at most once.
    pub fn lower_unique_left(
        &self,
        session_time_zone: Option<&str>,
    ) -> Result<Option<LogicalPlan>> {
        let slots = (0..self.left.schema().fields().len()).collect::<Vec<_>>();
        if self.left.max_rows().is_none_or(|rows| rows > 1)
            && !known_unique_rows(&self.left, &slots)
        {
            return Ok(None);
        }
        self.lower_as_membership(session_time_zone)
    }

    /// Uses the support of INTERSECT ALL for a direct EXISTS or IN consumer.
    pub fn lower_for_membership(
        &self,
        session_time_zone: Option<&str>,
    ) -> Result<Option<LogicalPlan>> {
        if self.kind != SetOperationKind::IntersectAll {
            return Ok(None);
        }
        self.lower_as_membership(session_time_zone)
    }

    fn lower_as_membership(
        &self,
        session_time_zone: Option<&str>,
    ) -> Result<Option<LogicalPlan>> {
        if self.kind == SetOperationKind::IntersectAllWithRequiredFields
            || self.schema.fields().is_empty()
        {
            return Ok(None);
        }
        for (left, right) in self
            .left
            .schema()
            .fields()
            .iter()
            .zip(self.right.schema().fields())
        {
            let left = left.data_type();
            let right = right.data_type();
            let (left_type, right_type) =
                BinaryTypeCoercer::new(left, &Operator::Eq, right)
                    .with_session_time_zone(session_time_zone)
                    .get_input_types()?;
            if &left_type != left || &right_type != right || left != right {
                return Ok(None);
            }
        }
        let (left, right, requalified) = requalify_sides_if_needed(
            LogicalPlanBuilder::from(Arc::clone(&self.left)),
            LogicalPlanBuilder::from(Arc::clone(&self.right)),
        )?;
        let left_columns = left.schema().columns();
        let right_columns = right.schema().columns();
        let join_type = if self.kind == SetOperationKind::ExceptAll {
            JoinType::LeftAnti
        } else {
            JoinType::LeftSemi
        };
        let joined = left
            .join_detailed(
                right.build()?,
                join_type,
                (left_columns.clone(), right_columns),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;
        if !requalified {
            return Ok(Some(joined));
        }
        let expressions = left_columns
            .into_iter()
            .zip(self.schema.iter())
            .map(|(column, (qualifier, field))| {
                Expr::Column(column).alias_qualified(qualifier.cloned(), field.name())
            })
            .collect();
        Ok(Some(LogicalPlan::Projection(Projection::try_new(
            expressions,
            Arc::new(joined),
        )?)))
    }

    /// Pairs equal occurrences and projects the original result fields.
    pub fn lower(&self, session_time_zone: Option<&str>) -> Result<LogicalPlan> {
        if let Some(membership) = self.lower_unique_left(session_time_zone)? {
            return Ok(membership);
        }
        self.lower_with_inputs(
            Arc::clone(&self.left),
            Arc::clone(&self.right),
            session_time_zone,
        )
    }

    /// Lowers inputs aligned by visible columns followed by exact binding keys.
    pub fn lower_with_inputs(
        &self,
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        session_time_zone: Option<&str>,
    ) -> Result<LogicalPlan> {
        let visible_width = self.schema.fields().len();
        let output = Self::try_new(Arc::clone(&left), Arc::clone(&right), self.kind)?;
        let (left, right, _) = requalify_sides_if_needed(
            LogicalPlanBuilder::from(left),
            LogicalPlanBuilder::from(right),
        )?;
        let left = left.build()?;
        let right = right.build()?;
        let left_schema = left.schema();
        let right_schema = right.schema();
        let left_columns = left_schema.columns();
        let right_columns = right_schema.columns();
        let mut from_right_fields = Vec::new();
        let mut pairs = Vec::with_capacity(left_columns.len());
        for (ordinal, (left_col, right_col)) in
            left_columns.iter().zip(&right_columns).enumerate()
        {
            let left_field = left_schema.field(ordinal);
            let right_field = right_schema.field(ordinal);
            from_right_fields.push(
                self.kind == SetOperationKind::IntersectAllWithRequiredFields
                    && ordinal < visible_width
                    && from_right(left_field, right_field),
            );
            let left_type = left_field.data_type();
            let right_type = right_field.data_type();
            let (left_expr, right_expr) = (
                Expr::Column(left_col.clone()),
                Expr::Column(right_col.clone()),
            );
            pairs.push(if ordinal < visible_width {
                let (left_type, right_type) =
                    BinaryTypeCoercer::new(left_type, &Operator::Eq, right_type)
                        .with_session_time_zone(session_time_zone)
                        .get_input_types()?;
                (
                    comparison_key(
                        left_expr.cast_to(&left_type, left_schema)?,
                        &left_type,
                    ),
                    comparison_key(
                        right_expr.cast_to(&right_type, right_schema)?,
                        &right_type,
                    ),
                )
            } else {
                if left_type != right_type {
                    return internal_err!("set binding keys must have identical types");
                }
                (left_expr, right_expr)
            });
        }
        let (left_keys, right_keys) = pairs.into_iter().unzip();
        let mut names = left_columns
            .iter()
            .chain(&right_columns)
            .map(|column| column.name.clone())
            .collect::<HashSet<_>>();
        let mut next = 0;
        let mut fresh_name = || loop {
            let name = format!("__datafusion_set_key_{next}");
            next += 1;
            if names.insert(name.clone()) {
                break name;
            }
        };
        let (left, left_keys) = number_rows(left, left_keys, &mut fresh_name)?;
        let (right, right_keys) = number_rows(right, right_keys, &mut fresh_name)?;
        let join_type = if from_right_fields.contains(&true) {
            JoinType::Inner
        } else if self.kind != SetOperationKind::ExceptAll {
            JoinType::LeftSemi
        } else {
            JoinType::LeftAnti
        };
        let joined = LogicalPlanBuilder::from(left)
            .join_detailed(
                right,
                join_type,
                (left_keys, right_keys),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;
        let expressions = output
            .schema
            .iter()
            .enumerate()
            .map(|(ordinal, (qualifier, field))| {
                if from_right_fields[ordinal] {
                    // An explicit cast field replaces metadata from the secondary input.
                    Expr::Cast(Cast::new_from_field(
                        Box::new(Expr::Column(right_columns[ordinal].clone())),
                        Arc::clone(field),
                    ))
                    .alias_qualified(qualifier.cloned(), field.name())
                } else {
                    let column = left_columns[ordinal].clone();
                    let expression = Expr::Column(column.clone());
                    if column.relation.as_ref() == qualifier {
                        expression
                    } else {
                        expression.alias_qualified(qualifier.cloned(), field.name())
                    }
                }
            })
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expressions,
            Arc::new(joined),
        )?))
    }
}

impl PartialOrd for SetOperation {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        (&self.left, &self.right, self.kind).partial_cmp(&(
            &other.left,
            &other.right,
            other.kind,
        ))
    }
}

impl UserDefinedLogicalNodeCore for SetOperation {
    fn name(&self) -> &'static str {
        if self.kind == SetOperationKind::ExceptAll {
            "ExceptAll"
        } else {
            "IntersectAll"
        }
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.left.as_ref(), self.right.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let ([], Ok([left, right])) =
            (exprs.as_slice(), <[LogicalPlan; 2]>::try_from(inputs))
        else {
            return internal_err!("set operation requires two inputs and no expressions");
        };
        Self::try_new(Arc::new(left), Arc::new(right), self.kind)
    }
}

#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn known_unique_rows(plan: &LogicalPlan, slots: &[usize]) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let schema = &scan.projected_schema;
            let constrained = schema.functional_dependencies().iter().any(|dependency| {
                dependency.mode == Dependency::Single
                    && !dependency.source_indices.is_empty()
                    && dependency
                        .source_indices
                        .iter()
                        .all(|slot| slots.contains(slot))
                    && dependency.is_valid_across_nulls(schema)
            });
            constrained
                || match &scan.projection {
                    Some(projection) => {
                        let columns = slots
                            .iter()
                            .map(|slot| projection[*slot])
                            .collect::<Vec<_>>();
                        scan.source.scan_has_unique_rows(&columns)
                    }
                    None => scan.source.scan_has_unique_rows(slots),
                }
        }
        LogicalPlan::Values(values) => {
            let mut seen = HashSet::new();
            values.values.iter().all(|row| {
                let tuple = slots
                    .iter()
                    .map(|&slot| match &row[slot] {
                        Expr::Literal(value, _)
                            if &value.data_type()
                                == values.schema.field(slot).data_type() =>
                        {
                            Some(value.clone().normalize())
                        }
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>();
                tuple.is_some_and(|tuple| seen.insert(tuple))
            })
        }
        LogicalPlan::Distinct(crate::Distinct::All(input)) => {
            (0..plan.schema().fields().len()).all(|slot| slots.contains(&slot))
                || known_unique_rows(input, slots)
        }
        LogicalPlan::SubqueryAlias(alias) => known_unique_rows(&alias.input, slots),
        LogicalPlan::Filter(filter) => known_unique_rows(&filter.input, slots),
        LogicalPlan::Projection(projection) => {
            let mapped = slots
                .iter()
                .map(|&slot| {
                    let Expr::Column(column) = projection.expr[slot].clone().unalias()
                    else {
                        return None;
                    };
                    projection.input.schema().index_of_column(&column).ok()
                })
                .collect::<Option<Vec<_>>>();
            mapped.is_some_and(|slots| known_unique_rows(&projection.input, &slots))
        }
        _ => false,
    }
}

fn from_right(left: &arrow::datatypes::Field, right: &arrow::datatypes::Field) -> bool {
    left.is_nullable() && !right.is_nullable() && left.data_type() == right.data_type()
}

fn number_rows(
    input: LogicalPlan,
    keys: Vec<Expr>,
    fresh_name: &mut impl FnMut() -> String,
) -> Result<(LogicalPlan, Vec<Column>)> {
    let mut fields = input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let width = fields.len();
    let mut keys = keys
        .into_iter()
        .map(|key| {
            if let Expr::Column(column) = key {
                column
            } else {
                let name = fresh_name();
                fields.push(key.alias(&name));
                Column::from_name(name)
            }
        })
        .collect::<Vec<_>>();
    let input = if fields.len() == width {
        input
    } else {
        LogicalPlan::Projection(Projection::try_new(fields, Arc::new(input))?)
    };
    static ROW_NUMBER: LazyLock<Arc<WindowUDF>> =
        LazyLock::new(|| Arc::new(WindowUDF::from(RowNumber::new())));
    let mut row_number = WindowFunction::new(Arc::clone(&ROW_NUMBER), vec![]);
    row_number.params.partition_by = keys.iter().cloned().map(Expr::Column).collect();
    let name = fresh_name();
    let window = Window::try_new(
        vec![Expr::WindowFunction(Box::new(row_number)).alias(&name)],
        Arc::new(input),
    )?;
    keys.push(Column::from_name(name));
    Ok((LogicalPlan::Window(window), keys))
}

fn comparison_key(expression: Expr, data_type: &DataType) -> Expr {
    // SQL equality merges both zeros, but sorting a window partition uses total order.
    if has_float_leaf(data_type) {
        normalize_set_key_udf().call(vec![expression])
    } else {
        expression
    }
}

/// The internal scalar function name used in transported set comparison keys.
pub const NORMALIZE_SET_KEY: &str = "__datafusion_normalize_set_key";

/// Returns the float normalization function used by set comparison keys and their codecs.
pub fn normalize_set_key_udf() -> Arc<ScalarUDF> {
    static NORMALIZE: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
        Arc::new(ScalarUDF::from(NormalizeSetKey(Signature::any(
            1,
            Volatility::Immutable,
        ))))
    });
    Arc::clone(&NORMALIZE)
}

/// Whether this is the internal set comparison implementation, regardless of name.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
pub fn is_normalize_set_key_udf(udf: &ScalarUDF) -> bool {
    udf.inner().is::<NormalizeSetKey>()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct NormalizeSetKey(Signature);

impl ScalarUDFImpl for NormalizeSetKey {
    fn name(&self) -> &str {
        NORMALIZE_SET_KEY
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [key] = arg_types else {
            return plan_err!("expected one set comparison key");
        };
        Ok(key.clone())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field] = args.arg_fields else {
            return plan_err!("expected one set comparison key");
        };
        Ok(Arc::clone(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<crate::ColumnarValue> {
        let [value] = <[_; 1]>::try_from(args.args).map_err(|_| {
            datafusion_common::internal_datafusion_err!("expected one set comparison key")
        })?;
        Ok(value.normalize())
    }
}
