// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`DependentJoin`], the logical node that [`super::DecorrelateDependentJoins`]
//! works on.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use std::collections::HashMap;

use arrow::datatypes::{DataType, Field};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, assert_eq_or_internal_err, internal_err,
};
use datafusion_expr::logical_plan::builder::build_join_schema;
use datafusion_expr::{
    Expr, Extension, JoinType, LogicalPlan, SubqueryAlias, UserDefinedLogicalNodeCore,
};

/// How a [`DependentJoin`] combines each row of its left input with the rows
/// its right input returns for that row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) enum DependentJoinKind {
    Inner,
    Left,
    Semi,
    /// Keeps each row of the left input for which the right input returns no
    /// row. With a condition, as for `NOT IN`, keeps each row for which the
    /// condition is FALSE for every row of the right input: a row for which it
    /// is NULL for some row, and TRUE for none, is dropped, as a filter drops
    /// a NULL `NOT IN`.
    Anti,
    /// Adds a Boolean column with the given name to each row of the left
    /// input. Without a condition, the column is TRUE if the right input
    /// returns a row and FALSE otherwise. With a condition and
    /// `three_valued`, the column follows SQL three-valued logic, as `IN`
    /// does: TRUE if the condition is TRUE for a row of the right input,
    /// otherwise NULL if it is NULL for a row, and FALSE otherwise. With a
    /// condition and without `three_valued`, the column is TRUE if the
    /// condition is TRUE for a row of the right input and FALSE otherwise.
    Mark {
        column: String,
        three_valued: bool,
    },
    Single,
}

impl DependentJoinKind {
    /// The output schema of a dependent join of this kind.
    fn schema(&self, left: &DFSchema, right: &DFSchema) -> Result<DFSchema> {
        let join_type = match self {
            Self::Inner => JoinType::Inner,
            Self::Left => JoinType::Left,
            Self::Semi => JoinType::LeftSemi,
            Self::Anti => JoinType::LeftAnti,
            // The join type `LeftMark` names its column `mark`, which two mark
            // joins over the same table would both add.
            Self::Mark { column, .. } => {
                let mark = Field::new(column, DataType::Boolean, true);
                return left.join(&DFSchema::from_unqualified_fields(
                    vec![mark].into(),
                    HashMap::new(),
                )?);
            }
            // A single join adds the one column of its right input, which is
            // NULL for a row of the left input without a match, as in a left
            // join.
            Self::Single => JoinType::Left,
        };
        build_join_schema(left, right, &join_type)
    }
}

impl fmt::Display for DependentJoinKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Inner => "inner",
            Self::Left => "left",
            Self::Semi => "semi",
            Self::Anti => "anti",
            Self::Mark { .. } => "mark",
            Self::Single => "single",
        };
        f.write_str(name)
    }
}

/// A join that evaluates its right input once for each row of its left input.
/// The right input may read the columns of that row, its bindings.
///
/// The right input, the condition and the guard read a column of an enclosing
/// query as an outer reference, which a dependent join further out binds. In
/// the right input, an outer reference to a column of the left input is a
/// binding of this join. The condition and the guard read the columns of the
/// left input as columns, so each of their outer references reads an
/// enclosing query.
///
/// The node exists only inside [`super::DecorrelateDependentJoins`]: the rule
/// creates the nodes, removes all of them, and never returns a plan that
/// contains one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DependentJoin {
    pub(crate) left: Arc<LogicalPlan>,
    pub(crate) right: Arc<LogicalPlan>,
    /// The qualifier under which the condition reads the columns of `right`.
    /// It is a fresh name, so no column of `left` or of an enclosing query
    /// has it. The schema of the node returns the columns of `right` under
    /// their own names.
    pub(crate) right_alias: String,
    pub(crate) kind: DependentJoinKind,
    /// The columns of `left` that `right` reads as outer references.
    pub(crate) bindings: Vec<Column>,
    /// The join condition. It reads the columns of `left` as columns, and those
    /// of `right` as the columns of `right` under the alias `right_alias`
    /// ([`Self::aliased_right_columns`]). For `IN`, it is
    /// `probe = value`, where `value` is the subquery's column, or for a
    /// multi-column `IN` the conjunction of one such equality per tuple
    /// element.
    pub(crate) condition: Option<Expr>,
    /// A predicate on `left`: `right` must be evaluated only for the rows of
    /// `left` for which it is true.
    pub(crate) guard: Option<Expr>,
    schema: DFSchemaRef,
}

impl DependentJoin {
    pub(crate) fn try_new(
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        right_alias: String,
        kind: DependentJoinKind,
        bindings: Vec<Column>,
        condition: Option<Expr>,
        guard: Option<Expr>,
    ) -> Result<Self> {
        let schema = kind.schema(left.schema(), right.schema())?;
        Ok(Self {
            left,
            right,
            right_alias,
            kind,
            bindings,
            condition,
            guard,
            schema: Arc::new(schema),
        })
    }

    /// Returns the node if `plan` is a [`DependentJoin`].
    pub(crate) fn from_plan(plan: &LogicalPlan) -> Option<&Self> {
        match plan {
            LogicalPlan::Extension(extension) => {
                extension.node.as_any().downcast_ref::<Self>()
            }
            _ => None,
        }
    }

    /// Returns the columns of `right` as a condition reads them with
    /// `right_alias`: the columns of [`SubqueryAlias`] over `right`, which
    /// qualifies each column with the alias and makes repeated names unique,
    /// in the order of the schema of `right`.
    pub(crate) fn aliased_right_columns(
        right: &Arc<LogicalPlan>,
        right_alias: &str,
    ) -> Result<Vec<Column>> {
        let aliased = SubqueryAlias::try_new(Arc::clone(right), right_alias)?;
        Ok(aliased.schema.columns())
    }

    /// Returns the column of the right input that `column`, a column that the
    /// condition reads under `right_alias`, stands for.
    pub(crate) fn unaliased_right_column(&self, column: &Column) -> Result<Column> {
        let aliased = Self::aliased_right_columns(&self.right, &self.right_alias)?;
        match aliased.iter().position(|aliased| aliased == column) {
            Some(index) => Ok(Column::from(self.right.schema().qualified_field(index))),
            None => internal_err!(
                "{} is not a column of the right input under the alias {}",
                column.flat_name(),
                self.right_alias
            ),
        }
    }

    pub(crate) fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

// `DFSchemaRef` has no ordering, and the schema follows from the other fields.
impl PartialOrd for DependentJoin {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let Self {
            left,
            right,
            right_alias,
            kind,
            bindings,
            condition,
            guard,
            schema: _,
        } = self;
        (left, right, right_alias, kind, bindings, condition, guard).partial_cmp(&(
            &other.left,
            &other.right,
            &other.right_alias,
            &other.kind,
            &other.bindings,
            &other.condition,
            &other.guard,
        ))
    }
}

impl UserDefinedLogicalNodeCore for DependentJoin {
    fn name(&self) -> &str {
        "DependentJoin"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.left, &self.right]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    /// The bindings, then the condition and the guard if they are set.
    fn expressions(&self) -> Vec<Expr> {
        self.bindings
            .iter()
            .cloned()
            .map(Expr::Column)
            .chain(self.condition.clone())
            .chain(self.guard.clone())
            .collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let bindings = self
            .bindings
            .iter()
            .map(|c| c.flat_name())
            .collect::<Vec<_>>()
            .join(", ");
        write!(
            f,
            "DependentJoin: kind={}, bindings=[{bindings}], right_alias={}",
            self.kind, self.right_alias
        )?;
        if let Some(condition) = &self.condition {
            write!(f, ", condition={condition}")?;
        }
        if let Some(guard) = &self.guard {
            write!(f, ", guard={guard}")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        mut exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        assert_eq_or_internal_err!(
            inputs.len(),
            2,
            "DependentJoin should have exactly two inputs"
        );
        let expected = self.bindings.len()
            + usize::from(self.condition.is_some())
            + usize::from(self.guard.is_some());
        assert_eq_or_internal_err!(
            exprs.len(),
            expected,
            "DependentJoin should have one expression per binding, then its condition and its guard if it has them"
        );
        let right = inputs.remove(1);
        let left = inputs.remove(0);

        // `expressions` returns the bindings, then the condition, then the guard.
        let mut rest = exprs.split_off(self.bindings.len()).into_iter();
        let bindings = exprs
            .into_iter()
            .map(|expr| match expr {
                Expr::Column(column) => Ok(column),
                other => internal_err!("DependentJoin binding is not a column: {other}"),
            })
            .collect::<Result<Vec<_>>>()?;
        let condition = if self.condition.is_some() {
            rest.next()
        } else {
            None
        };
        let guard = if self.guard.is_some() {
            rest.next()
        } else {
            None
        };

        Self::try_new(
            Arc::new(left),
            Arc::new(right),
            self.right_alias.clone(),
            self.kind.clone(),
            bindings,
            condition,
            guard,
        )
    }
}
