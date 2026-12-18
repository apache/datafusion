// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{TreeNodeContainer, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, JoinType, NullEquality, Result, ScalarValue, TableReference,
    not_impl_err,
    tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRewriter},
};
use datafusion_expr::dependent_scalar::{DependentScalar, ScalarCapture};
use datafusion_expr::expr::{Alias, UNNEST_COLUMN_PREFIX};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{
    InvariantLevel, MaterializedCte, MaterializedCtePlan, Subquery,
};
use datafusion_expr::table_function_expansion::TableFunctionExpansion;
use datafusion_expr::utils::{
    conjunction, find_valid_equijoin_key_pair, split_conjunction_owned,
};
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
                    // SQL can keep the probe in the caller's guard. Hoisting it
                    // here could evaluate a skipped division or a volatile call.
                    let probe =
                        comparison_input(&call.args).and_then(|(probe, _)| probe.slot());
                    for (slot, binding) in call.args.iter().skip(1).enumerate() {
                        if Some(slot) == probe
                            || matches!(binding, Expr::OuterReferenceColumn(..))
                        {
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
            if !qualify {
                return Ok(expr.clone());
            }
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
                .transform_down(|expr| {
                    if qualify && matches!(expr, Expr::Column(_)) {
                        return bind(&expr).map(Transformed::yes);
                    }
                    if let Expr::ScalarFunction(call) = &expr
                        && let Some(demand) =
                            call.func.inner().downcast_ref::<DependentScalar>()
                    {
                        return restore_scalar_subquery(
                            demand, &call.args, &original, &schema, &bind,
                        )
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
            Expr::BinaryExpr(binary)
                if matches!(binary.op, Operator::Divide | Operator::Modulo) =>
            {
                let ty = binary.left.get_type(schema)?;
                let Some(divisor) = binary.right.as_literal() else {
                    return Ok(true);
                };
                // MIN / -1 overflows. Arrow wraps the corresponding remainder.
                !ty.is_integer()
                    || divisor.data_type() != ty
                    || divisor.is_null()
                    || divisor == &ScalarValue::new_zero(&ty)?
                    || (binary.op == Operator::Divide
                        && ty.is_signed_integer()
                        && divisor == &ScalarValue::new_negative_one(&ty)?)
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

// A bound comparison keeps its one-row probe on the retained side of
// each mark join. Following only that input keeps nested producers and
// their capture slots in their own scopes.
fn comparison_input(args: &[Expr]) -> Option<(&ScalarCapture, &MaterializedCte)> {
    let Expr::ScalarSubquery(body) = args.first()? else {
        return None;
    };
    let LogicalPlan::SubqueryAlias(alias) = body.subquery.as_ref() else {
        return None;
    };
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) =
        alias.input.as_ref()
    else {
        return None;
    };
    let mut retained = cte.continuation().as_ref();
    loop {
        retained = match retained {
            LogicalPlan::Projection(p) => &p.input,
            LogicalPlan::Join(join) if join.join_type == JoinType::LeftMark => &join.left,
            LogicalPlan::Extension(ext) if cte.body().schema().fields().len() == 1 => {
                let probe = ext.node.as_any().downcast_ref::<ScalarCapture>()?;
                return Some((probe, cte));
            }
            _ => return None,
        };
    }
}

fn restore_scalar_subquery(
    demand: &DependentScalar,
    args: &[Expr],
    original: &DFSchema,
    schema: &DFSchema,
    bind: &impl Fn(&Expr) -> Result<Expr>,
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
    let capture_argument = |expr: &Expr| {
        if let Expr::ScalarSubquery(query) = expr
            && let LogicalPlan::Extension(ext) = query.subquery.as_ref()
            && let Some(capture) = ext.node.as_any().downcast_ref::<ScalarCapture>()
            && let Some(slot) = capture.slot()
        {
            let Some(binding) = bindings.get(slot) else {
                return not_impl_err!(
                    "No input column for dependent scalar capture {slot}"
                );
            };
            return Ok(Some((slot, binding)));
        }
        Ok(None)
    };
    let capture_binding = |expr: &Expr| {
        if let Some((slot, binding)) = capture_argument(expr)?
            && let Expr::ScalarSubquery(query) = expr
        {
            let binding = bind(binding)?;
            let (field, column) = match &binding {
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
            let reference = Expr::OuterReferenceColumn(Arc::clone(field), column);
            return Ok(Some((binding, reference)));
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
        return Ok(binding);
    }
    let restore_capture = |expr| {
        Ok(match capture_binding(&expr)? {
            Some((_, reference)) => Transformed::yes(reference),
            None => Transformed::no(expr),
        })
    };
    let comparison = comparison_input(args);
    let input = comparison
        .map_or_else(|| alias.input.as_ref(), |(_, cte)| cte.body().as_ref())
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
    if let Some((probe, cte)) = comparison {
        let argument = if let Some(slot) = probe.slot() {
            let Some(argument) = bindings.get(slot) else {
                return not_impl_err!("No input for comparison probe {slot}");
            };
            argument.clone()
        } else {
            // The caller still has to qualify the probe's own columns.
            probe
                .deferred_probe(cte.id())?
                .transform_up(|expr| {
                    Ok(match capture_argument(&expr)? {
                        Some((_, binding)) => Transformed::yes(binding.clone()),
                        None => Transformed::no(expr),
                    })
                })
                .data()?
        };
        if argument.get_type(original)? != *probe.schema().field(0).data_type() {
            return not_impl_err!(
                "Comparison probe has a different type from its argument"
            );
        }
        return probe.restore_comparison(
            argument,
            Subquery {
                subquery: Arc::new(input),
                outer_ref_columns: captures,
                spans: body.spans.clone(),
            },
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
        LogicalPlan::Join(join) => {
            restore_membership_keys(join)?.transform_data(|plan| {
                plan.map_children(|input| {
                    if matches!(input, LogicalPlan::Window(_)) {
                        return Ok(Transformed::yes(project_window_columns(Arc::new(
                            input,
                        ))?));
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
                })
            })
        }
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
        LogicalPlan::Projection(_) | LogicalPlan::Window(_) => restore_set_keys(plan),
        LogicalPlan::Union(mut union) => {
            let schema = Arc::unwrap_or_clone(union.schema);
            let schema = schema.strip_qualifiers();

            union.schema = Arc::new(schema);
            Ok(Transformed::yes(LogicalPlan::Union(union)))
        }
        LogicalPlan::Sort(mut sort) => {
            match sort.input.as_ref() {
                LogicalPlan::Union(_) => {
                    sort.expr = rewrite_sort_expr_for_union(sort.expr)?;
                }
                LogicalPlan::Projection(p) if sort_uses_nested_alias(&sort, p) => {
                    // ORDER BY can use a SELECT alias only as a whole key.
                    // Keep the calculation in FROM so a volatile one runs once.
                    let schema = Arc::clone(&p.schema);
                    sort.input = Arc::new(LogicalPlan::Projection(
                        Projection::new_from_schema(sort.input, schema),
                    ));
                }
                _ => return Ok(Transformed::no(LogicalPlan::Sort(sort))),
            }
            Ok(Transformed::yes(LogicalPlan::Sort(sort)))
        }
        _ => Ok(Transformed::no(plan)),
    });
    // A derived SELECT is normalized again when it is rendered. Once a
    // projection belongs to ORDER BY, moving it past an earlier sort can
    // hide a column that the outer ORDER BY still needs.
    transformed_plan
        .data()?
        .transform_down(|plan| match &plan {
            LogicalPlan::Sort(_) => {
                Ok(Transformed::new(plan, false, TreeNodeRecursion::Jump))
            }
            LogicalPlan::Projection(p)
                if let Some(sorted) = project_sorted_columns(p) =>
            {
                Ok(Transformed::new(sorted, true, TreeNodeRecursion::Jump))
            }
            _ => Ok(Transformed::no(plan)),
        })
        .data()
}

// Before equijoin extraction, Join::null_aware_value_keys counts the leading
// equalities in the filter. Only those belong in IN. The remaining conjuncts
// restrict the subquery, including any equalities on correlation columns.
fn restore_membership_keys(mut join: Join) -> Result<Transformed<LogicalPlan>> {
    if !join.null_aware || !join.on.is_empty() || join.null_aware_value_keys == 0 {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }
    let mut predicates = join
        .filter
        .take()
        .into_iter()
        .flat_map(split_conjunction_owned);
    for _ in 0..join.null_aware_value_keys {
        if let Some(Expr::BinaryExpr(eq)) = predicates.next()
            && eq.op == Operator::Eq
            && let Some(keys) = find_valid_equijoin_key_pair(
                &eq.left,
                &eq.right,
                join.left.schema(),
                join.right.schema(),
            )?
        {
            join.on.push(keys);
        } else {
            return not_impl_err!("Cannot identify null-aware membership keys");
        }
    }
    join.filter = conjunction(predicates);
    Ok(Transformed::yes(LogicalPlan::Join(join)))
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

pub(super) fn sort_uses_nested_alias(sort: &Sort, projection: &Projection) -> bool {
    sort.expr.iter().any(|key| {
        !matches!(key.expr, Expr::Column(_))
            && key.expr.column_refs().iter().any(|column| {
                projection
                    .schema
                    .maybe_index_of_column(column)
                    .is_some_and(|slot| matches!(projection.expr[slot], Expr::Alias(_)))
            })
    })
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

// A projection that hides sort keys can separate ORDER BY from an outer
// OFFSET. The SELECT that orders the rows must also take the slice.
fn project_sorted_columns(p: &Projection) -> Option<LogicalPlan> {
    let mut input = p.input.as_ref();
    let mut limits = vec![];
    while let LogicalPlan::Limit(limit) = input {
        limits.push(limit);
        input = &limit.input;
    }
    let LogicalPlan::Sort(sort) = input else {
        return None;
    };
    let (output, expr) = if let Some(merged) = merge_sort_projections(p, sort) {
        merged
    } else if p.expr.iter().all(|expr| matches!(expr, Expr::Column(_))) {
        let mut output = p.clone();
        output.input = Arc::clone(&sort.input);
        (output, sort.expr.clone())
    } else {
        return None;
    };
    let mut plan = LogicalPlan::Sort(Sort {
        input: Arc::new(LogicalPlan::Projection(output)),
        expr,
        fetch: sort.fetch,
    });
    for limit in limits.into_iter().rev() {
        let mut limit = limit.clone();
        limit.input = Arc::new(plan);
        plan = LogicalPlan::Limit(limit);
    }
    Some(plan)
}

fn merge_sort_projections(
    outer: &Projection,
    sort: &Sort,
) -> Option<(Projection, Vec<SortExpr>)> {
    let LogicalPlan::Projection(inner) = sort.input.as_ref() else {
        return None;
    };
    let mut projected = vec![false; inner.expr.len()];
    let mut output = inner.clone();
    output.expr = outer
        .expr
        .iter()
        .map(|expr| {
            let Expr::Column(column) = expr else {
                return None;
            };
            let slot = inner.schema.index_of_column(column).ok()?;
            projected[slot] = true;
            Some(inner.expr[slot].clone())
        })
        .collect::<Option<Vec<_>>>()?;
    if projected.iter().all(|&read| read) {
        return None;
    }
    output.schema = Arc::clone(&outer.schema);

    // The planner can project an extra column for a term inside a sort
    // key. Both the sort and its limit must see that column in this SELECT.
    let mut used = projected.clone();
    let mut keys = sort.expr.clone();
    for key in &mut keys {
        let expr = key.expr.clone().unalias_nested().data;
        for column in expr.column_refs() {
            let slot = inner.schema.index_of_column(column).ok()?;
            used[slot] = true;
            if projected[slot] || matches!(inner.expr[slot], Expr::Column(_)) {
                continue;
            }
            if !matches!(expr, Expr::Column(_)) {
                return None;
            }
            key.expr = inner.expr[slot].clone().unalias_nested().data;
        }
    }
    // A wider input can have unused columns. Dropping a calculation,
    // however, can change whether the input raises an error.
    if used
        .iter()
        .zip(&inner.expr)
        .any(|(read, expr)| !read && !matches!(expr, Expr::Column(_)))
    {
        return None;
    }
    Some((output, keys))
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
