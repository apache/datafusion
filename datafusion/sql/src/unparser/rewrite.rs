// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::{collections::HashSet, sync::Arc};

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{TreeNodeContainer, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, HashMap, JoinType, NullEquality, Result, TableReference,
    not_impl_err,
    tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRewriter},
};
use datafusion_expr::dependent_scalar::{DependentScalar, ScalarCapture};
use datafusion_expr::expr::{Alias, UNNEST_COLUMN_PREFIX};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{InvariantLevel, Subquery};
use datafusion_expr::table_function_expansion::TableFunctionExpansion;
use datafusion_expr::{
    Expr, ExprSchemable, Join, JoinConstraint, LogicalPlan, LogicalPlanBuilder, Operator,
    Projection, Sort, SortExpr, UserDefinedLogicalNodeCore, cast, lit, when,
};
use sqlparser::ast::Ident;

// Keep the scalar in its original branch. In particular, an empty aggregate
// is only evaluated when a left join found no group for this binding.
pub(super) fn restore_dependent_scalars(
    plan: LogicalPlan,
    scoped: &mut super::Unparser,
) -> Result<LogicalPlan> {
    plan.transform_up(|mut node| {
        let output = Arc::clone(node.schema());
        let (input, expressions) = match &mut node {
            LogicalPlan::Projection(p) => (&mut p.input, p.expr.as_slice()),
            LogicalPlan::Filter(f) => (&mut f.input, std::slice::from_ref(&f.predicate)),
            _ => return Ok(Transformed::no(node)),
        };
        let original = Arc::clone(input.schema());
        // Aggregate and window outputs can have plan qualifiers without a
        // corresponding FROM item in the caller's SELECT.
        let aggregate_or_window = matches!(
            input.as_ref(),
            LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
        );
        let mut computed = Vec::new();
        let mut qualify = false;
        for expr in expressions {
            expr.apply(|expr| {
                if let Expr::ScalarFunction(call) = expr
                    && call.func.inner().is::<DependentScalar>()
                {
                    for binding in call.args.iter().skip(1) {
                        if matches!(binding, Expr::OuterReferenceColumn(..)) {
                            continue;
                        }
                        if let Expr::Column(column) = binding {
                            qualify |= aggregate_or_window || column.relation.is_none();
                        } else if !computed.contains(binding) {
                            check_scalar_binding(binding, &original)?;
                            computed.push(binding.clone());
                            qualify = true;
                        }
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        // Filter pushdown can strip both aliases from a comparison of two
        // VALUES inputs. A fresh name keeps the inner columns from shadowing
        // the caller's fields, even if some already have qualifiers.
        if qualify {
            let mut source = LogicalPlanBuilder::from(Arc::clone(input));
            if !computed.is_empty() || aggregate_or_window {
                let mut columns: Vec<_> =
                    original.columns().into_iter().map(Expr::Column).collect();
                for binding in &computed {
                    columns.push(
                        binding.clone().alias(scoped.next_input_name("__capture")?),
                    );
                }
                source = source.project(columns)?;
            }
            *input =
                Arc::new(source.alias(scoped.next_input_name("__scalar")?)?.build()?);
        }
        let schema = Arc::clone(input.schema());
        let bind = |expr: &Expr| -> Result<Expr> {
            let slot = match expr {
                Expr::Column(column) => original.index_of_column(column)?,
                Expr::OuterReferenceColumn(..) => return Ok(expr.clone()),
                _ => {
                    let Some(i) = computed.iter().position(|arg| arg == expr) else {
                        return not_impl_err!(
                            "No caller field for scalar binding {expr}"
                        );
                    };
                    original.fields().len() + i
                }
            };
            Ok(Expr::Column(Column::from(schema.qualified_field(slot))))
        };
        let names = NamePreserver::new(&node);
        let restored = node.map_expressions(|expr| {
            if !qualify && !expr.contains_scalar_subquery() {
                return Ok(Transformed::no(expr));
            }
            let name = names.save(&expr);
            Ok(expr
                .transform_down(|mut expr| {
                    if qualify && matches!(expr, Expr::Column(_)) {
                        return bind(&expr).map(Transformed::yes);
                    }
                    if let Expr::ScalarFunction(call) = &mut expr
                        && let Some(demand) =
                            call.func.inner().downcast_ref::<DependentScalar>()
                    {
                        if qualify {
                            for binding in call.args.iter_mut().skip(1) {
                                *binding = bind(binding)?;
                            }
                        }
                        return restore_scalar_subquery(demand, &call.args, &schema)
                            .map(Transformed::yes);
                    }
                    Ok(Transformed::no(expr))
                })?
                .update_data(|expr| name.restore(expr)))
        })?;
        if !qualify {
            return Ok(restored);
        }
        // An enclosing SELECT or ORDER BY still sees the original owners.
        // Extra arguments belong only to this filter or projection.
        let columns = restored
            .data
            .schema()
            .columns()
            .into_iter()
            .take(output.fields().len())
            .map(Expr::Column)
            .collect();
        Ok(Transformed::yes(LogicalPlan::Projection(
            Projection::try_new_with_schema(columns, Arc::new(restored.data), output)?,
        )))
    })
    .data()
}

// A caller projection evaluates its expressions even on inactive rows.
// Int64 addition, subtraction and multiplication use wrapping kernels.
// Inlining a cast inside the subquery could lose an error on empty input.
fn check_scalar_binding(binding: &Expr, schema: &DFSchema) -> Result<()> {
    let unsafe_to_move = binding.exists(|arg| {
        Ok(match arg {
            Expr::Column(_) | Expr::Literal(_, _) => false,
            Expr::BinaryExpr(binary)
                if matches!(
                    binary.op,
                    Operator::Plus | Operator::Minus | Operator::Multiply
                ) =>
            {
                binary.left.get_type(schema)? != DataType::Int64
                    || binary.right.get_type(schema)? != DataType::Int64
            }
            _ => true,
        })
    })?;
    if unsafe_to_move {
        return not_impl_err!(
            "SQL cannot move a potentially fallible or volatile scalar binding out of its guard"
        );
    }
    Ok(())
}

fn restore_scalar_subquery(
    demand: &DependentScalar,
    args: &[Expr],
    schema: &DFSchema,
) -> Result<Expr> {
    let [Expr::ScalarSubquery(body), bindings @ ..] = args else {
        return not_impl_err!(
            "Dependent scalar requires a scalar subquery as its first argument"
        );
    };
    let alias = match body.subquery.as_ref() {
        LogicalPlan::SubqueryAlias(alias) if alias.has_scalar_occurrence() => alias,
        _ => return not_impl_err!("Dependent scalar has no occurrence"),
    };
    // Only this body's immediate expressions read these slots. A nested
    // subquery can own a different binding at the same ordinal.
    let capture_binding = |expr: &Expr| {
        if let Expr::ScalarSubquery(query) = expr
            && let LogicalPlan::Extension(ext) = query.subquery.as_ref()
            && let Some(capture) = ext.node.as_any().downcast_ref::<ScalarCapture>()
        {
            let slot = capture.slot();
            let Some(binding) = bindings.get(slot) else {
                return not_impl_err!(
                    "No input column for dependent scalar capture {slot}"
                );
            };
            let (field, column) = match binding {
                Expr::Column(column) => {
                    let qualified = schema.qualified_field_from_column(column)?;
                    (qualified.1, Column::from(qualified))
                }
                Expr::OuterReferenceColumn(field, column) => (field, column.clone()),
                _ => {
                    return not_impl_err!(
                        "A dependent scalar can only capture input columns"
                    );
                }
            };
            if field.data_type() != query.subquery.schema().field(0).data_type() {
                return not_impl_err!(
                    "Dependent scalar capture {slot} has a different type from '{column}'"
                );
            }
            return Ok(Some((
                binding,
                Expr::OuterReferenceColumn(Arc::clone(field), column),
            )));
        }
        Ok(None)
    };
    // A SELECT of a capture without FROM returns the caller's argument.
    // It can already refer to a field in an enclosing query.
    if let LogicalPlan::Projection(p) = alias.input.as_ref()
        && matches!(p.input.as_ref(), LogicalPlan::EmptyRelation(e) if e.produce_one_row)
        && let [expr] = p.expr.as_slice()
        && let Some((binding, _)) = capture_binding(&expr.clone().unalias())?
    {
        return Ok(binding.clone());
    }
    let restore_capture = |expr| {
        Ok(match capture_binding(&expr)? {
            Some((_, reference)) => Transformed::yes(reference),
            None => Transformed::no(expr),
        })
    };
    let input = alias
        .input
        .as_ref()
        .clone()
        .transform_up(|node| {
            node.map_expressions(|expr| expr.transform_up(restore_capture))
        })
        .data()?;
    let captures = input.all_out_ref_exprs();
    if captures.is_empty() && !demand.allows_memoization() {
        return not_impl_err!(
            "SQL would share a per-row scalar without a captured column"
        );
    }
    Ok(Expr::ScalarSubquery(Subquery {
        subquery: Arc::new(LogicalPlan::SubqueryAlias(
            alias.with_input(Arc::new(input))?,
        )),
        outer_ref_columns: captures,
        spans: body.spans.clone(),
    }))
}

/// Restore lateral joins and normalize sorts before binding each SELECT's inputs.
/// A sort key omitted from the output can remove a projection boundary.
/// UNION erases qualifiers in both the output and its sort expressions.
///
/// DataFusion will return an error if two columns in the schema have the same name with no table qualifiers.
/// There are certain types of UNION queries that can result in having two columns with the same name, and the
/// solution was to add table qualifiers to the schema fields.
/// See <https://github.com/apache/datafusion/issues/5410> for more context on this decision.
///
/// However, this causes a problem when unparsing these queries back to SQL - as the table qualifier has
/// logically been erased and is no longer a valid reference.
///
/// The following input SQL:
/// ```sql
/// SELECT table1.foo FROM table1
/// UNION ALL
/// SELECT table2.foo FROM table2
/// ORDER BY foo
/// ```
///
/// Would be unparsed into the following invalid SQL without this transformation:
/// ```sql
/// SELECT table1.foo FROM table1
/// UNION ALL
/// SELECT table2.foo FROM table2
/// ORDER BY table1.foo
/// ```
///
/// Which would result in a SQL error, as `table1.foo` is not a valid reference in the context of the UNION.
pub(super) fn normalize_for_sql(plan: &LogicalPlan) -> Result<LogicalPlan> {
    let plan = plan.clone();
    let transformed_plan = plan.transform_up(|plan| match plan {
        LogicalPlan::Join(_) => plan.map_children(|input| {
            if matches!(input, LogicalPlan::Window(_)) {
                return Ok(Transformed::yes(project_window_columns(Arc::new(input))?));
            }
            // A join reads the groups and aggregate values in schema order.
            // Without its own SELECT, the aggregate would group the joined rows.
            if matches!(input, LogicalPlan::Aggregate(_)) {
                let columns = input.schema().columns();
                let projection =
                    LogicalPlanBuilder::from(input).project(columns)?.build()?;
                return Ok(Transformed::yes(projection));
            }
            Ok(Transformed::no(input))
        }),
        LogicalPlan::Extension(ref extension) => {
            let Some(expansion) = extension
                .node
                .as_any()
                .downcast_ref::<TableFunctionExpansion>()
            else {
                return Ok(Transformed::no(plan));
            };
            expansion.check_invariants(InvariantLevel::Always)?;
            if TableFunctionExpansion::from_lateral(&plan).is_some() {
                return Ok(Transformed::no(plan));
            }
            Ok(Transformed::yes(restore_lateral_join(expansion)?))
        }
        LogicalPlan::Projection(_) | LogicalPlan::Window(_) => restore_set_keys(plan)?
            .transform_data(|plan| {
                if let LogicalPlan::Projection(p) = &plan
                    && let Some(rewritten) =
                        rewrite_plan_for_sort_on_non_projected_fields(p)
                {
                    return Ok(Transformed::yes(rewritten));
                }
                Ok(Transformed::no(plan))
            }),
        LogicalPlan::Union(mut union) => {
            let schema = Arc::unwrap_or_clone(union.schema);
            let schema = schema.strip_qualifiers();

            union.schema = Arc::new(schema);
            Ok(Transformed::yes(LogicalPlan::Union(union)))
        }
        LogicalPlan::Sort(sort) => {
            // Only rewrite Sort expressions that have a UNION as their input
            if !matches!(&*sort.input, LogicalPlan::Union(_)) {
                return Ok(Transformed::no(LogicalPlan::Sort(sort)));
            }

            Ok(Transformed::yes(LogicalPlan::Sort(Sort {
                expr: rewrite_sort_expr_for_union(sort.expr)?,
                input: sort.input,
                fetch: sort.fetch,
            })))
        }
        _ => Ok(Transformed::no(plan)),
    });
    transformed_plan.data()
}

// DISTINCT ON partitions a window directly. INTERSECT ALL and EXCEPT ALL
// project the same keys before numbering occurrences. Both need the input
// type before the SELECT folds projections or changes column names.
fn restore_set_keys(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    fn key_column(expr: &Expr) -> Option<&Expr> {
        if let Expr::ScalarFunction(call) = expr
            && datafusion_expr::set_operation::is_normalize_set_key_udf(&call.func)
            && let [key @ Expr::Column(_)] = call.args.as_slice()
        {
            return Some(key);
        }
        None
    }

    let schema = Arc::clone(plan.inputs()[0].schema());
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        if !expr.exists(|expr| Ok(key_column(expr).is_some()))? {
            return Ok(Transformed::no(expr));
        }
        let name = names.save(&expr);
        Ok(expr
            .transform_down(|expr| {
                if let Some(key) = key_column(&expr)
                    && let ty @ (DataType::Float32 | DataType::Float64) =
                        key.get_type(&schema)?
                {
                    // Equality merges signed zeros. Keep every other bit, including
                    // NaN payloads, and never evaluate a computed argument twice.
                    let zero = cast(lit(0), ty);
                    let normalized = when(key.clone().eq(zero.clone()), zero)
                        .otherwise(key.clone())?;
                    return Ok(Transformed::yes(normalized));
                }
                Ok(Transformed::no(expr))
            })?
            .update_data(|expr| name.restore(expr)))
    })
}

// Lowering moved the left input into the expansion. Recover the join before
// binding so nested joins, derived inputs and ON all see the same SQL scopes.
fn restore_lateral_join(expansion: &TableFunctionExpansion) -> Result<LogicalPlan> {
    let input = expansion.inputs()[0];
    let schema = expansion.schema();
    let generated = expansion
        .predicate_schema()?
        .iter()
        .skip(input.schema().fields().len())
        .map(|(q, f)| (q.cloned(), Arc::clone(f)))
        .collect();
    let generated = DFSchema::new_with_metadata(generated, schema.metadata().clone())?;
    let owner = generated.qualified_field(0).0;
    if generated.iter().any(|(qualifier, _)| qualifier != owner) {
        return not_impl_err!(
            "A lateral table function must have a single output relation"
        );
    }
    let owner = owner.cloned();
    let args = expansion
        .args()
        .iter()
        .cloned()
        .map(|arg| {
            arg.transform_up(|expr| {
                let Expr::Column(column) = expr else {
                    return Ok(Transformed::no(expr));
                };
                let (q, field) = input.schema().qualified_field_from_column(&column)?;
                Ok(Transformed::yes(Expr::OuterReferenceColumn(
                    Arc::clone(field),
                    Column::new(q.cloned(), field.name()),
                )))
            })
            .data()
        })
        .collect::<Result<Vec<_>>>()?;
    let right = expansion.with_input(
        Arc::new(LogicalPlanBuilder::empty(true).build()?),
        args,
        None,
        false,
        Arc::new(generated),
    );
    let right = LogicalPlan::Subquery(Subquery {
        outer_ref_columns: right.all_out_ref_exprs(),
        subquery: Arc::new(right),
        spans: Default::default(),
    });
    let right = if let Some(owner) = owner {
        LogicalPlanBuilder::from(right).alias(owner)?.build()?
    } else {
        right
    };
    let mut filter = expansion.filter().cloned();
    let kind = if expansion.preserve_empty() {
        filter.get_or_insert_with(|| lit(true));
        JoinType::Left
    } else {
        JoinType::Inner
    };
    let join = Join::try_new(
        Arc::new(input.clone()),
        Arc::new(right),
        vec![],
        filter,
        kind,
        JoinConstraint::On,
        NullEquality::NullEqualsNothing,
        false,
    )?;
    Ok(LogicalPlan::Join(join))
}

/// Rewrite sort expressions that have a UNION plan as their input to remove the table reference.
fn rewrite_sort_expr_for_union(exprs: Vec<SortExpr>) -> Result<Vec<SortExpr>> {
    let sort_exprs = exprs
        .map_elements(&mut |expr: Expr| {
            expr.transform_up(|expr| {
                if let Expr::Column(mut col) = expr {
                    col.relation = None;
                    Ok(Transformed::yes(Expr::Column(col)))
                } else {
                    Ok(Transformed::no(expr))
                }
            })
        })
        .data()?;

    Ok(sort_exprs)
}

// Both a join and a filter outside the window need to read named
// results. Preserve the input owners until the SELECT binds its table.
fn project_window_columns(input: Arc<LogicalPlan>) -> Result<LogicalPlan> {
    let schema = Arc::clone(input.schema());
    let columns = schema
        .iter()
        .map(|(qualifier, field)| {
            Expr::Column(Column::from((qualifier, field)))
                .alias_qualified(qualifier.cloned(), field.name())
        })
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
        columns, input, schema,
    )?))
}

pub(super) fn rewrite_qualify(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_up(|mut plan| {
        if let LogicalPlan::Filter(filter) = &mut plan
            && matches!(filter.input.as_ref(), LogicalPlan::Window(_))
        {
            filter.input = Arc::new(project_window_columns(Arc::clone(&filter.input))?);
            return Ok(Transformed::yes(plan));
        }
        Ok(Transformed::no(plan))
    })
    .data()
}

/// Rewrite logic plan for query that order by columns are not in projections
/// Plan before rewrite:
///
/// Projection: j1.j1_string, j2.j2_string
///   Sort: j1.j1_id DESC NULLS FIRST, j2.j2_id DESC NULLS FIRST
///     Projection: j1.j1_string, j2.j2_string, j1.j1_id, j2.j2_id
///       Inner Join:  Filter: j1.j1_id = j2.j2_id
///         TableScan: j1
///         TableScan: j2
///
/// Plan after rewrite
///
/// Sort: j1.j1_id DESC NULLS FIRST, j2.j2_id DESC NULLS FIRST
///   Projection: j1.j1_string, j2.j2_string
///     Inner Join:  Filter: j1.j1_id = j2.j2_id
///       TableScan: j1
///       TableScan: j2
///
/// This prevents the original plan generate query with derived table but missing alias.
fn rewrite_plan_for_sort_on_non_projected_fields(p: &Projection) -> Option<LogicalPlan> {
    let LogicalPlan::Sort(sort) = p.input.as_ref() else {
        return None;
    };

    let LogicalPlan::Projection(inner_p) = sort.input.as_ref() else {
        return None;
    };

    let mut map = HashMap::with_capacity(inner_p.expr.len());
    let inner_exprs = inner_p
        .expr
        .iter()
        .enumerate()
        .map(|(i, f)| match f {
            Expr::Alias(alias) => {
                let a = Expr::Column(alias.name.clone().into());
                map.insert(a.clone(), f.clone());
                a
            }
            Expr::Column(_) => {
                map.insert(
                    Expr::Column(inner_p.schema.field(i).name().into()),
                    f.clone(),
                );
                f.clone()
            }
            _ => {
                let a = Expr::Column(inner_p.schema.field(i).name().into());
                map.insert(a.clone(), f.clone());
                a
            }
        })
        .collect::<Vec<_>>();

    let mut collects = p.expr.clone();
    for sort in &sort.expr {
        // Strip aliases from sort expressions so the comparison matches
        // the inner Projection's raw expressions. The optimizer may add
        // sort expressions to the inner Projection without aliases, while
        // the Sort node's expressions carry aliases from the original plan.
        let mut expr = sort.expr.clone();
        while let Expr::Alias(alias) = expr {
            expr = *alias.expr;
        }
        collects.push(expr);
    }

    // Compare outer collects Expr::to_string with inner collected transformed values
    // alias -> alias column
    // column -> remain
    // others, extract schema field name
    let outer_collects = collects.iter().map(Expr::to_string).collect::<HashSet<_>>();
    let inner_collects = inner_exprs
        .iter()
        .map(Expr::to_string)
        .collect::<HashSet<_>>();

    if outer_collects == inner_collects {
        let mut sort = sort.clone();
        let mut inner_p = inner_p.clone();

        let new_exprs = p
            .expr
            .iter()
            .map(|e| map.get(e).unwrap_or(e).clone())
            .collect::<Vec<_>>();

        // The inner Projection may define aliases that the Sort references
        // but the outer Projection does not include.  Since we are about to
        // replace the inner Projection's expressions with `new_exprs` (which
        // only contains the outer Projection's columns), those alias
        // definitions will be lost.  To keep the Sort valid, rewrite any
        // sort expression that references a dropped alias so that it uses
        // the alias's underlying expression instead.
        let projected_aliases: HashSet<&str> = new_exprs
            .iter()
            .filter_map(|e| match e {
                Expr::Alias(alias) => Some(alias.name.as_str()),
                _ => None,
            })
            .collect();

        let dropped_aliases: HashMap<String, Expr> = inner_p
            .expr
            .iter()
            .filter_map(|e| match e {
                Expr::Alias(alias)
                    if !projected_aliases.contains(alias.name.as_str()) =>
                {
                    Some((alias.name.clone(), (*alias.expr).clone()))
                }
                _ => None,
            })
            .collect();

        if !dropped_aliases.is_empty() {
            for sort_expr in &mut sort.expr {
                let mut expr = sort_expr.expr.clone();
                while let Expr::Alias(alias) = expr {
                    expr = *alias.expr;
                }
                if let Expr::Column(ref col) = expr
                    && let Some(underlying) = dropped_aliases.get(col.name())
                {
                    sort_expr.expr = underlying.clone();
                }
            }
        }

        inner_p.expr = new_exprs;
        inner_p.schema = Arc::clone(&p.schema);
        sort.input = Arc::new(LogicalPlan::Projection(inner_p));

        Some(LogicalPlan::Sort(sort))
    } else {
        None
    }
}

/// This logic is to work out the columns and inner query for SubqueryAlias plan for some types of
/// subquery or unnest
/// - `(SELECT column_a as a from table) AS A`
/// - `(SELECT column_a from table) AS A (a)`
/// - `SELECT * FROM t1 CROSS JOIN UNNEST(t1.c1) AS u(c1)` (see [find_unnest_column_alias])
///
/// A roundtrip example for table alias with columns
///
/// query: SELECT id FROM (SELECT j1_id from j1) AS c (id)
///
/// LogicPlan:
/// Projection: c.id
///   SubqueryAlias: c
///     Projection: j1.j1_id AS id
///       Projection: j1.j1_id
///         TableScan: j1
///
/// Before introducing this logic, the unparsed query would be `SELECT c.id FROM (SELECT j1.j1_id AS
/// id FROM (SELECT j1.j1_id FROM j1)) AS c`.
/// The query is invalid as `j1.j1_id` is not a valid identifier in the derived table
/// `(SELECT j1.j1_id FROM j1)`
///
/// With this logic, the unparsed query will be:
/// `SELECT c.id FROM (SELECT j1.j1_id FROM j1) AS c (id)`
///
/// Caveat: this won't handle the case like `select * from (select 1, 2) AS a (b, c)`
/// as the parser gives a wrong plan which has mismatch `Int(1)` types: Literal and
/// Column in the Projections. Once the parser side is fixed, this logic should work
pub(super) fn subquery_alias_inner_query_and_columns(
    subquery_alias: &datafusion_expr::SubqueryAlias,
) -> (&LogicalPlan, Vec<Ident>) {
    let plan: &LogicalPlan = subquery_alias.input.as_ref();

    if let LogicalPlan::Subquery(subquery) = plan {
        let (inner_projection, Some(column)) =
            find_unnest_column_alias(subquery.subquery.as_ref())
        else {
            return (plan, vec![]);
        };
        return (inner_projection, vec![Ident::new(column)]);
    }

    let LogicalPlan::Projection(outer_projections) = plan else {
        return (plan, vec![]);
    };

    // Check if it's projection inside projection
    let Some(inner_projection) = find_projection(outer_projections.input.as_ref()) else {
        return (plan, vec![]);
    };

    let mut columns: Vec<Ident> = vec![];
    // Check if the inner projection and outer projection have a matching pattern like
    //     Projection: j1.j1_id AS id
    //       Projection: j1.j1_id
    if outer_projections.expr.len() != inner_projection.expr.len() {
        return (plan, vec![]);
    }

    for (i, inner_expr) in inner_projection.expr.iter().enumerate() {
        let Expr::Alias(outer_alias) = &outer_projections.expr[i] else {
            return (plan, vec![]);
        };

        // Inner projection schema fields store the projection name which is used in outer
        // projection expr
        let inner_expr_string = match inner_expr {
            Expr::Column(_) => inner_expr.to_string(),
            _ => inner_projection.schema.field(i).name().clone(),
        };

        if outer_alias.expr.to_string() != inner_expr_string {
            return (plan, vec![]);
        }

        columns.push(outer_alias.name.as_str().into());
    }

    (outer_projections.input.as_ref(), columns)
}

/// Try to find the column alias for UNNEST in the inner projection.
/// For example:
/// ```sql
///     SELECT * FROM t1 CROSS JOIN UNNEST(t1.c1) AS u(c1)
/// ```
/// The above query will be parsed into the following plan:
/// ```text
/// Projection: *
///   Cross Join:
///     SubqueryAlias: t1
///       TableScan: t
///     SubqueryAlias: u
///       Subquery:
///         Projection: UNNEST(outer_ref(t1.c1)) AS c1
///           Projection: __unnest_placeholder(outer_ref(t1.c1),depth=1) AS UNNEST(outer_ref(t1.c1))
///             Unnest: lists[__unnest_placeholder(outer_ref(t1.c1))|depth=1] structs[]
///               Projection: outer_ref(t1.c1) AS __unnest_placeholder(outer_ref(t1.c1))
///                 EmptyRelation
/// ```
/// The function will return the inner projection and the column alias `c1` if the column name
/// starts with `UNNEST(` (the `Display` result of [Expr::Unnest]) in the inner projection.
pub(super) fn find_unnest_column_alias(
    plan: &LogicalPlan,
) -> (&LogicalPlan, Option<String>) {
    if let LogicalPlan::Projection(projection) = plan {
        if projection.expr.len() != 1 {
            return (plan, None);
        }
        if let Some(Expr::Alias(alias)) = projection.expr.first()
            && alias
                .expr
                .schema_name()
                .to_string()
                .starts_with(&format!("{UNNEST_COLUMN_PREFIX}("))
        {
            return (projection.input.as_ref(), Some(alias.name.clone()));
        }
    }
    (plan, None)
}

/// Injects column aliases into a subquery's logical plan. The function searches for a `Projection`
/// within the given plan, which may be wrapped by other operators (e.g., LIMIT, SORT).
/// If the top-level plan is a `Projection`, it directly injects the column aliases.
/// Otherwise, it iterates through the plan's children to locate and transform the `Projection`.
///
/// Example:
/// - `SELECT col1, col2 FROM table LIMIT 10` plan with aliases `["alias_1", "some_alias_2"]` will be transformed to
/// - `SELECT col1 AS alias_1, col2 AS some_alias_2 FROM table LIMIT 10`
pub(super) fn inject_column_aliases_into_subquery(
    plan: LogicalPlan,
    aliases: Vec<Ident>,
) -> Result<LogicalPlan> {
    match &plan {
        LogicalPlan::Projection(inner_p) => Ok(inject_column_aliases(inner_p, aliases)),
        _ => {
            // projection is wrapped by other operator (LIMIT, SORT, etc), iterate through the plan to find it
            plan.map_children(|child| {
                if let LogicalPlan::Projection(p) = &child {
                    Ok(Transformed::yes(inject_column_aliases(p, aliases.clone())))
                } else {
                    Ok(Transformed::no(child))
                }
            })
            .map(|plan| plan.data)
        }
    }
}

/// Injects column aliases into the projection of a logical plan by wrapping expressions
/// with `Expr::Alias` using the provided list of aliases.
///
/// Example:
/// - `SELECT col1, col2 FROM table` with aliases `["alias_1", "some_alias_2"]` will be transformed to
/// - `SELECT col1 AS alias_1, col2 AS some_alias_2 FROM table`
pub(super) fn inject_column_aliases(
    projection: &Projection,
    aliases: impl IntoIterator<Item = Ident>,
) -> LogicalPlan {
    let mut updated_projection = projection.clone();

    let new_exprs = updated_projection
        .expr
        .into_iter()
        .zip(aliases)
        .map(|(expr, col_alias)| {
            let relation = match &expr {
                Expr::Column(col) => col.relation.clone(),
                _ => None,
            };

            Expr::Alias(Alias {
                expr: Box::new(expr.clone()),
                relation,
                name: col_alias.value,
                metadata: None,
            })
        })
        .collect::<Vec<_>>();

    updated_projection.expr = new_exprs;

    LogicalPlan::Projection(updated_projection)
}

fn find_projection(logical_plan: &LogicalPlan) -> Option<&Projection> {
    match logical_plan {
        LogicalPlan::Projection(p) => Some(p),
        LogicalPlan::Limit(p) => find_projection(p.input.as_ref()),
        LogicalPlan::Distinct(p) => find_projection(p.input().as_ref()),
        LogicalPlan::Sort(p) => find_projection(p.input.as_ref()),
        _ => None,
    }
}

/// A `TreeNodeRewriter` implementation that rewrites `Expr::Column` expressions by
/// replacing the column's qualifier with an alias if the column resolves to a
/// qualified field in the provided schema.
///
/// This is typically used to apply table aliases in query plans, ensuring that
/// the column references in the expressions use the correct table alias.
///
/// # Fields
///
/// * `table_schema`: The schema representing the table structure from which the
///   columns are referenced. This is used to look up columns by their names and qualifiers.
/// * `alias_name`: The alias (`TableReference`) that will replace the table name
///   in the column references when applicable.
/// * `rewrite_unqualified`: Whether columns that resolve to unqualified fields
///   in `table_schema` should also be rewritten to `alias_name`.
pub struct TableAliasRewriter<'a> {
    pub table_schema: &'a DFSchema,
    pub alias_name: TableReference,
    pub rewrite_unqualified: bool,
}

impl TreeNodeRewriter for TableAliasRewriter<'_> {
    type Node = Expr;

    fn f_down(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        match expr {
            Expr::Column(column) => {
                match self
                    .table_schema
                    .qualified_field_from_column(&column)
                    .or_else(|_| {
                        self.table_schema
                            .qualified_field_with_unqualified_name(&column.name)
                    }) {
                    Ok((qualifier, field))
                        if qualifier.is_some() || self.rewrite_unqualified =>
                    {
                        let new_column = Column::new(
                            Some(self.alias_name.clone()),
                            field.name().clone(),
                        );
                        Ok(Transformed::yes(Expr::Column(new_column)))
                    }
                    Ok(_) | Err(_) => Ok(Transformed::no(Expr::Column(column))),
                }
            }
            _ => Ok(Transformed::no(expr)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_expr::{LogicalPlanBuilder, col, table_scan};

    // this is a regression test: when the outer projection has fewer expressions than
    // the inner projection, `subquery_alias_inner_query_and_columns` must not panic
    // with an index oob error
    // note: this happens when optimizer passes (e.g. CommonSubexprEliminate)
    // insert an inner projection with extra columns that a subsequent projection narrows
    // back down
    #[test]
    fn test_stacked_projections_mismatched_lengths_no_panic() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]);

        // Inner projection has 2 expressions, outer has 0 (empty).
        let inner_plan = LogicalPlanBuilder::from(
            table_scan(Some("t"), &schema, Some(vec![0, 1]))
                .unwrap()
                .build()
                .unwrap(),
        )
        .project(vec![col("t.id"), col("t.name")])
        .unwrap()
        .build()
        .unwrap();

        // Build an empty outer projection over the inner.
        let outer_plan = LogicalPlanBuilder::from(inner_plan)
            .project(Vec::<Expr>::new())
            .unwrap()
            .alias("sub")
            .unwrap()
            .build()
            .unwrap();

        let LogicalPlan::SubqueryAlias(subquery_alias) = &outer_plan else {
            panic!("expected SubqueryAlias");
        };

        // should return early without panicking
        let (_plan, columns) = subquery_alias_inner_query_and_columns(subquery_alias);
        assert!(columns.is_empty());
    }
}
