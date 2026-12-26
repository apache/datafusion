// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ScanExpressionPushdown`] pushes [`ExpressionPlacement::MoveTowardsLeafNodes`]
//! expressions directly to their originating [`LogicalPlan::TableScan`] in a single
//! index-based analysis + rewrite pass.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion_common::alias::AliasGenerator;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Column, DFSchema, DFSchemaRef, Result};
use datafusion_expr::logical_plan::{
    Aggregate, Filter, Join, JoinType, Limit, LogicalPlan, Projection, Repartition, Sort,
    SubqueryAlias, Union, Window, build_join_schema,
};
use datafusion_expr::{Expr, ExpressionPlacement};

use crate::optimizer::{ApplyOrder, OptimizerConfig, OptimizerPhase, OptimizerRule};
use crate::simplify_expressions::{ExprSimplifier, SimplifyContext};

const EXTRACTED_PREFIX: &str = "__datafusion_extracted";

/// Returns true if `exprs` are the expressions of a *pure extraction
/// projection*: every expression is either `Alias(__datafusion_extracted*, ...)`
/// or a bare `Column`, and there is at least one extraction alias.
///
/// [`PushDownFilter`](crate::push_down_filter::PushDownFilter) uses this
/// predicate to keep a filter above an extraction projection directly over a
/// `TableScan` when an already-optimized plan is re-optimized.
pub(crate) fn is_pure_extraction_projection(exprs: &[Expr]) -> bool {
    let mut has_extraction = false;
    for expr in exprs {
        match expr {
            Expr::Alias(alias) if alias.name.starts_with(EXTRACTED_PREFIX) => {
                has_extraction = true;
            }
            Expr::Column(_) => {}
            _ => return false,
        }
    }
    has_extraction
}

/// Pushes [`ExpressionPlacement::MoveTowardsLeafNodes`] expressions (such as
/// `get_field`, `variant_get`, or custom leaf UDFs) directly to their source
/// [`LogicalPlan::TableScan`] using schema-index lineage tracking.
///
/// Runs once in [`OptimizerPhase::Finalize`]:
/// 1. Bottom-up analysis computes per-column scan lineage (`Option<(ScanId, col_idx)>`)
///    and collects maximal `MoveTowardsLeafNodes` sub-expressions whose column
///    references all originate from the same `TableScan` (deduplicating identical
///    expressions per scan).
///    Every other node that produces a column is also a source: see [`Placement`].
/// 2. Bottom-up rewrite wraps each source with extracted expressions in one
///    `Projection`, threads needed extracted columns upward, rewrites consuming
///    expressions, and restores schemas at barriers and the plan root.
#[derive(Default, Debug)]
pub struct ScanExpressionPushdown {}

impl ScanExpressionPushdown {
    /// Creates a new [`ScanExpressionPushdown`] rule.
    pub fn new() -> Self {
        Self {}
    }
}

impl OptimizerRule for ScanExpressionPushdown {
    fn name(&self) -> &str {
        "scan_expression_pushdown"
    }

    fn phase(&self) -> OptimizerPhase {
        OptimizerPhase::Finalize
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !config.options().optimizer.enable_leaf_expression_pushdown {
            return Ok(Transformed::no(plan));
        }

        let mut generator_seeded = false;
        rewrite_plan_root(plan, config, &mut generator_seeded)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct SourceId(usize);

#[derive(Debug, Clone, Copy)]
struct ColOrigin {
    source_id: SourceId,
    col_idx: usize,
    /// True if a node that copies or buffers rows is between the source and here.
    crossed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct ExtractionKey {
    source_id: SourceId,
    expr_idx: usize,
}

#[derive(Debug, Clone)]
enum SourceKind {
    TableScan,
    Union {
        branch_lineages: Vec<NodeLineage>,
    },
    /// A projection that computes at least one column. Only the computed
    /// columns originate here. The other columns keep the origin that they have
    /// in the input.
    Projection {
        exprs: Vec<Expr>,
        input_schema: DFSchemaRef,
        input_lineage: NodeLineage,
        input_is_table_scan: bool,
    },
    /// Any other node that produces columns, such as an aggregate, a window, or
    /// an unnest.
    Opaque,
}

/// Where a source computes an extracted expression.
#[derive(Debug, Clone)]
enum Placement {
    /// In a projection directly above the source. The projection reads the
    /// columns that the source produces, so it does not evaluate them again.
    Above,
    /// In the source projection itself, with this simplified expression, which
    /// does not need the computed column.
    Inline(Expr),
    /// In every branch of a union.
    Branches(Vec<ExtractionKey>),
}

#[derive(Debug, Clone)]
struct Extraction {
    /// The expression over the output schema of the source.
    expr: Expr,
    placement: Placement,
    /// `None` until a consumer makes the extraction worthwhile. An extraction
    /// directly below its only consumer does not make any row narrower.
    alias: Option<String>,
}

#[derive(Debug)]
struct Source {
    schema: DFSchemaRef,
    kind: SourceKind,
    extractions: Vec<Extraction>,
    /// Maps `Extraction::expr` to its index.
    dedup: HashMap<Expr, usize>,
}

#[derive(Debug, Clone)]
struct NodeLineage {
    cols: Vec<Option<ColOrigin>>,
    /// The `TableScan` that produces every row of this subtree, or the `Union`
    /// if each branch has such a source. `None` above a join or a barrier. Used to route
    /// zero-argument `MoveTowardsLeafNodes` UDFs (e.g. `file_row_index()`,
    /// `input_file_name()`).
    unique_scan: Option<SourceId>,
}

impl NodeLineage {
    /// The lineage of a node that produces all of its columns.
    fn produced(source_id: SourceId, len: usize) -> Self {
        Self {
            cols: (0..len)
                .map(|col_idx| {
                    Some(ColOrigin {
                        source_id,
                        col_idx,
                        crossed: false,
                    })
                })
                .collect(),
            unique_scan: None,
        }
    }

    fn union(source_id: SourceId, len: usize, branches: &[NodeLineage]) -> Self {
        let every_branch_has_scan =
            !branches.is_empty() && branches.iter().all(|b| b.unique_scan.is_some());
        Self {
            unique_scan: every_branch_has_scan.then_some(source_id),
            ..Self::produced(source_id, len)
        }
    }

    fn crossed(mut self) -> Self {
        for origin in self.cols.iter_mut().flatten() {
            origin.crossed = true;
        }
        self
    }

    /// The lineage of a window, which appends columns to the columns of its input.
    fn append_produced(mut self, source_id: SourceId, len: usize) -> Self {
        self = self.crossed();
        let produced = Self::produced(source_id, len);
        self.cols
            .extend(produced.cols.into_iter().skip(self.cols.len()));
        self
    }
}

trait OriginLookup {
    fn resolve(&self, col: &Column) -> Option<ColOrigin>;
    fn unique_scan(&self) -> Option<SourceId>;
}

struct SingleInputLookup<'a> {
    schema: &'a DFSchema,
    lineage: &'a NodeLineage,
}

impl<'a> SingleInputLookup<'a> {
    fn new(schema: &'a DFSchema, lineage: &'a NodeLineage) -> Self {
        Self { schema, lineage }
    }
}

impl OriginLookup for SingleInputLookup<'_> {
    fn resolve(&self, col: &Column) -> Option<ColOrigin> {
        let idx = self.schema.index_of_column(col).ok()?;
        *self.lineage.cols.get(idx)?
    }

    fn unique_scan(&self) -> Option<SourceId> {
        self.lineage.unique_scan
    }
}

struct JoinInputLookup<'a> {
    left_schema: &'a DFSchema,
    left_lineage: &'a NodeLineage,
    right_schema: &'a DFSchema,
    right_lineage: &'a NodeLineage,
}

impl<'a> JoinInputLookup<'a> {
    fn new(
        left_schema: &'a DFSchema,
        left_lineage: &'a NodeLineage,
        right_schema: &'a DFSchema,
        right_lineage: &'a NodeLineage,
    ) -> Self {
        Self {
            left_schema,
            left_lineage,
            right_schema,
            right_lineage,
        }
    }
}

impl OriginLookup for JoinInputLookup<'_> {
    fn resolve(&self, col: &Column) -> Option<ColOrigin> {
        let left_idx = self.left_schema.index_of_column(col).ok();
        let right_idx = self.right_schema.index_of_column(col).ok();
        match (left_idx, right_idx) {
            (Some(idx), None) => *self.left_lineage.cols.get(idx)?,
            (None, Some(idx)) => *self.right_lineage.cols.get(idx)?,
            // Ambiguous or missing
            _ => None,
        }
    }

    fn unique_scan(&self) -> Option<SourceId> {
        None
    }
}

struct AnalysisState<'a> {
    config: &'a dyn OptimizerConfig,
    alias_generator: &'a Arc<AliasGenerator>,
    generator_seeded: &'a mut bool,
    sources: Vec<Source>,
    /// Total remaining consumer occurrences for each `ExtractionKey`.
    remaining_uses: HashMap<ExtractionKey, usize>,
    /// All generated extraction alias names (used for schema restoration).
    all_extracted_names: HashSet<String>,
    /// Cursor used during Pass C to assign matching `SourceId`s.
    rewrite_source_cursor: usize,
}

impl<'a> AnalysisState<'a> {
    fn new(config: &'a dyn OptimizerConfig, generator_seeded: &'a mut bool) -> Self {
        Self {
            config,
            alias_generator: config.alias_generator(),
            generator_seeded,
            sources: Vec::new(),
            remaining_uses: HashMap::new(),
            all_extracted_names: HashSet::new(),
            rewrite_source_cursor: 0,
        }
    }

    fn register_source(&mut self, schema: DFSchemaRef, kind: SourceKind) -> SourceId {
        self.sources.push(Source {
            schema,
            kind,
            extractions: Vec::new(),
            dedup: HashMap::new(),
        });
        SourceId(self.sources.len() - 1)
    }

    fn next_rewrite_source_id(&mut self) -> SourceId {
        let id = SourceId(self.rewrite_source_cursor);
        self.rewrite_source_cursor += 1;
        id
    }

    /// Translates a `canonical_expr` over a union to one `(source, expression)`
    /// pair per branch. Returns `None` if a branch has no single source for it.
    fn translate_union_expr(
        &self,
        union_schema: &DFSchema,
        branch_lineages: &[NodeLineage],
        canonical_expr: &Expr,
    ) -> Result<Option<Vec<(SourceId, Expr)>>> {
        branch_lineages
            .iter()
            .map(|lineage| {
                let lookup = SingleInputLookup::new(union_schema, lineage);
                Ok(
                    canonicalize_to_source(canonical_expr, &lookup, &self.sources)?
                        .map(|(source_id, expr, _)| (source_id, expr)),
                )
            })
            .collect()
    }

    /// Rewrites a `canonical_expr` over the computed columns of a `Projection`
    /// source to an expression over the input of the projection, for example
    /// `get_field(s, 'b')` over `named_struct('a', x, 'b', y) AS s` to `y`.
    ///
    /// Returns `None` if the result still needs the computed column. Then the
    /// extraction would compute the column a second time and save nothing.
    fn resolve_projection_expr(
        &self,
        output_schema: &DFSchema,
        exprs: &[Expr],
        input_schema: &DFSchemaRef,
        canonical_expr: &Expr,
    ) -> Result<Option<Expr>> {
        let mut computed = Vec::new();
        for column in canonical_expr.column_refs() {
            let expr = unalias(&exprs[output_schema.index_of_column(column)?]);
            if expr.is_volatile() || expr.exists(|e| Ok(is_subquery(e)))? {
                return Ok(None);
            }
            computed.push(expr);
        }

        let substituted = canonical_expr
            .clone()
            .transform_down(|e| match &e {
                Expr::Column(column) => {
                    let idx = output_schema.index_of_column(column)?;
                    Ok(Transformed::new(
                        unalias(&exprs[idx]).clone(),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                }
                _ => Ok(Transformed::no(e)),
            })
            .data()?;
        let simplifier = ExprSimplifier::new(
            SimplifyContext::builder()
                .with_schema(Arc::clone(input_schema))
                .with_config_options(self.config.options())
                .with_query_execution_start_time(self.config.query_execution_start_time())
                .build(),
        );
        let resolved = simplifier.simplify(substituted)?;
        let still_computed = resolved.exists(|e| Ok(computed.contains(&e)))?;
        Ok((!still_computed).then_some(resolved))
    }

    /// Records one consumer of `canonical_expr`. Returns the key, and whether the
    /// rewrite materializes the extraction as far as the analysis knows.
    ///
    /// `crossed` states that this consumer benefits from narrower rows.
    fn record_extraction(
        &mut self,
        root_plan: &LogicalPlan,
        source_id: SourceId,
        canonical_expr: Expr,
        crossed: bool,
        preferred_alias: Option<&str>,
    ) -> Result<(ExtractionKey, bool)> {
        let existing = self.sources[source_id.0].dedup.get(&canonical_expr);
        let expr_idx = match existing {
            Some(&expr_idx) => expr_idx,
            None => self.new_extraction(
                root_plan,
                source_id,
                canonical_expr,
                preferred_alias,
            )?,
        };
        if crossed {
            self.assign_alias(root_plan, source_id, expr_idx, preferred_alias)?;
        }
        let key = ExtractionKey {
            source_id,
            expr_idx,
        };
        *self.remaining_uses.entry(key).or_insert(0) += 1;
        let materialized = self.sources[source_id.0].extractions[expr_idx]
            .alias
            .is_some();
        Ok((key, materialized))
    }

    fn new_extraction(
        &mut self,
        root_plan: &LogicalPlan,
        source_id: SourceId,
        canonical_expr: Expr,
        preferred_alias: Option<&str>,
    ) -> Result<usize> {
        let source = &self.sources[source_id.0];
        let schema = Arc::clone(&source.schema);
        let mut always_worthwhile = true;
        let mut translated = None;
        let mut resolved = None;
        match &source.kind {
            SourceKind::TableScan => {}
            SourceKind::Union { branch_lineages } => {
                translated =
                    self.translate_union_expr(&schema, branch_lineages, &canonical_expr)?;
                always_worthwhile = translated.is_some();
            }
            SourceKind::Projection {
                exprs,
                input_schema,
                ..
            } => {
                resolved = self.resolve_projection_expr(
                    &schema,
                    exprs,
                    input_schema,
                    &canonical_expr,
                )?;
                always_worthwhile = resolved.is_some();
            }
            SourceKind::Opaque => always_worthwhile = false,
        }

        let expr_idx = source.extractions.len();
        let source = &mut self.sources[source_id.0];
        source.dedup.insert(canonical_expr.clone(), expr_idx);
        source.extractions.push(Extraction {
            expr: canonical_expr,
            placement: Placement::Above,
            alias: None,
        });
        if always_worthwhile {
            self.assign_alias(root_plan, source_id, expr_idx, preferred_alias)?;
        }

        if let Some(translated) = translated {
            let alias = self.sources[source_id.0].extractions[expr_idx]
                .alias
                .clone();
            let keys = translated
                .into_iter()
                .map(|(source_id, expr)| {
                    self.record_extraction(
                        root_plan,
                        source_id,
                        expr,
                        true,
                        alias.as_deref(),
                    )
                    .map(|(key, _)| key)
                })
                .collect::<Result<_>>()?;
            self.sources[source_id.0].extractions[expr_idx].placement =
                Placement::Branches(keys);
        }
        if let Some(resolved) = resolved {
            // The resolved expression can contain leaf expressions that move
            // further, for example `named_struct('b', t.s['x'])`.
            if let SourceKind::Projection {
                input_schema,
                input_lineage,
                input_is_table_scan: false,
                ..
            } = self.sources[source_id.0].kind.clone()
            {
                let lookup = SingleInputLookup::new(&input_schema, &input_lineage);
                self.analyze_expr(root_plan, &resolved, &lookup)?;
            }
            self.sources[source_id.0].extractions[expr_idx].placement =
                Placement::Inline(resolved);
        }
        Ok(expr_idx)
    }

    fn assign_alias(
        &mut self,
        root_plan: &LogicalPlan,
        source_id: SourceId,
        expr_idx: usize,
        preferred_alias: Option<&str>,
    ) -> Result<()> {
        let extractions = &self.sources[source_id.0].extractions;
        if extractions[expr_idx].alias.is_some() {
            return Ok(());
        }
        if !*self.generator_seeded {
            advance_generator_past_existing(root_plan, self.alias_generator)?;
            *self.generator_seeded = true;
        }
        let alias = match preferred_alias {
            Some(name)
                if !extractions
                    .iter()
                    .any(|other| other.alias.as_deref() == Some(name)) =>
            {
                name.to_string()
            }
            _ => self.alias_generator.next(EXTRACTED_PREFIX),
        };
        self.all_extracted_names.insert(alias.clone());
        self.sources[source_id.0].extractions[expr_idx].alias = Some(alias);
        Ok(())
    }

    fn lookup_extraction(
        &self,
        source_id: SourceId,
        canonical_expr: &Expr,
    ) -> Option<ExtractionKey> {
        let &expr_idx = self.sources[source_id.0].dedup.get(canonical_expr)?;
        Some(ExtractionKey {
            source_id,
            expr_idx,
        })
    }

    /// Restores `target_schema` over `plan`, the rewritten node of `source_id`,
    /// and computes the extractions of the source that go above it. The columns
    /// of `available` stay in the output if an ancestor still needs them.
    fn extract_above(
        &self,
        plan: LogicalPlan,
        source_id: Option<SourceId>,
        target_schema: &DFSchema,
        available: HashMap<ExtractionKey, Column>,
    ) -> Result<(LogicalPlan, HashMap<ExtractionKey, Column>)> {
        let above: Vec<_> = source_id
            .iter()
            .flat_map(|id| self.sources[id.0].extractions.iter().enumerate())
            .filter(|(_, e)| matches!(e.placement, Placement::Above))
            .filter_map(|(expr_idx, e)| Some((expr_idx, &e.expr, e.alias.as_ref()?)))
            .collect();
        let mut available = self.still_needed(available);

        let mut keep: Vec<_> = available.iter().map(|(k, c)| (*k, c.clone())).collect();
        keep.sort_by_key(|(k, _)| *k);
        let plan = restore_schema(
            plan,
            target_schema,
            &self.all_extracted_names,
            keep.into_iter().map(|(_, c)| c),
        )?;
        if above.is_empty() {
            return Ok((plan, available));
        }

        let mut exprs: Vec<_> = plan
            .schema()
            .iter()
            .map(|(q, f)| Expr::Column(Column::new(q.cloned(), f.name())))
            .collect();
        for (expr_idx, expr, alias) in above {
            exprs.push(expr.clone().alias(alias));
            available.insert(
                ExtractionKey {
                    source_id: source_id.expect("extractions have a source"),
                    expr_idx,
                },
                Column::new_unqualified(alias),
            );
        }
        let plan = Projection::try_new(exprs, Arc::new(plan))?;
        Ok((LogicalPlan::Projection(plan), available))
    }

    fn still_needed(
        &self,
        mut available: HashMap<ExtractionKey, Column>,
    ) -> HashMap<ExtractionKey, Column> {
        available.retain(|k, _| self.remaining_uses.get(k).is_some_and(|n| *n > 0));
        available
    }

    fn analyze_expr(
        &mut self,
        root_plan: &LogicalPlan,
        expr: &Expr,
        lookup: &dyn OriginLookup,
    ) -> Result<()> {
        expr.apply(|sub| {
            if is_candidate_leaf_expr(sub)
                && let Some((source_id, canonical, crossed)) =
                    canonicalize_to_source(sub, lookup, &self.sources)?
                && self
                    .record_extraction(root_plan, source_id, canonical, crossed, None)?
                    .1
            {
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }

    fn rewrite_expr(
        &mut self,
        expr: Expr,
        lookup: &dyn OriginLookup,
        available: &HashMap<ExtractionKey, Column>,
    ) -> Result<Transformed<Expr>> {
        expr.transform_down(|sub| {
            if is_candidate_leaf_expr(&sub)
                && let Some((source_id, canonical, _)) =
                    canonicalize_to_source(&sub, lookup, &self.sources)?
                && let Some(key) = self.lookup_extraction(source_id, &canonical)
                && let Some(col) = available.get(&key)
            {
                if let Some(cnt) = self.remaining_uses.get_mut(&key) {
                    *cnt = cnt.saturating_sub(1);
                }
                return Ok(Transformed::new(
                    Expr::Column(col.clone()),
                    true,
                    TreeNodeRecursion::Jump,
                ));
            }
            Ok(Transformed::no(sub))
        })
    }
}

fn is_candidate_leaf_expr(expr: &Expr) -> bool {
    if matches!(expr, Expr::Alias(_))
        || expr.placement() != ExpressionPlacement::MoveTowardsLeafNodes
    {
        return false;
    }
    if expr.is_volatile() {
        // Nullary scan-metadata UDFs (`file_row_index()`, `input_file_name()`)
        // declare `Volatility::Volatile` solely to prevent constant folding;
        // volatile expressions with arguments must not be pushed or deduplicated.
        matches!(expr, Expr::ScalarFunction(func) if func.args.is_empty())
    } else {
        true
    }
}

fn is_nullary_leaf(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(func) if func.args.is_empty())
        && expr.placement() == ExpressionPlacement::MoveTowardsLeafNodes
}

fn is_subquery(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
            | Expr::ScalarSubquery(_)
    )
}

fn computes_column(projection: &Projection) -> bool {
    projection
        .expr
        .iter()
        .any(|e| !matches!(unalias(e), Expr::Column(_)))
}

fn unalias(expr: &Expr) -> &Expr {
    if let Expr::Alias(alias) = expr {
        unalias(&alias.expr)
    } else {
        expr
    }
}

/// Rewrites all `Expr::Column` leaves inside `expr` to their canonical source
/// columns if every column reference resolves to the same `SourceId` and `expr`
/// contains no subqueries or lambdas. The `bool` is true if a column crossed a
/// node that copies or buffers rows.
fn canonicalize_to_source(
    expr: &Expr,
    lookup: &dyn OriginLookup,
    sources: &[Source],
) -> Result<Option<(SourceId, Expr, bool)>> {
    let mut target_source: Option<SourceId> = None;
    let mut abort = false;
    let mut crossed = false;

    let rewritten = expr.clone().transform_up(|node| {
        if abort {
            return Ok(Transformed::no(node));
        }
        match &node {
            Expr::OuterReferenceColumn(_, _)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
            | Expr::ScalarSubquery(_)
            | Expr::Lambda(_)
            | Expr::LambdaVariable(_) => {
                abort = true;
                Ok(Transformed::no(node))
            }
            Expr::Column(c) => {
                let Some(origin) = lookup.resolve(c) else {
                    abort = true;
                    return Ok(Transformed::no(node));
                };
                match target_source {
                    None => target_source = Some(origin.source_id),
                    Some(prev) if prev != origin.source_id => {
                        abort = true;
                        return Ok(Transformed::no(node));
                    }
                    Some(_) => {}
                }
                crossed |= origin.crossed;
                let source_schema = &sources[origin.source_id.0].schema;
                let (q, f) = source_schema.qualified_field(origin.col_idx);
                Ok(Transformed::yes(Expr::Column(Column::new(
                    q.cloned(),
                    f.name(),
                ))))
            }
            _ => Ok(Transformed::no(node)),
        }
    })?;

    if abort {
        return Ok(None);
    }
    let source_id = match target_source {
        // A nullary scan-metadata UDF has a value only at its scan.
        Some(id)
            if expr.exists(|e| Ok(is_nullary_leaf(e)))?
                && (lookup.unique_scan() != Some(id)
                    || !matches!(sources[id.0].kind, SourceKind::TableScan)) =>
        {
            return Ok(None);
        }
        Some(id) => id,
        None => {
            let Some(id) = lookup.unique_scan() else {
                return Ok(None);
            };
            id
        }
    };
    Ok(Some((source_id, rewritten.data, crossed)))
}

/// Scans the plan (including nested subqueries) for any pre-existing
/// `__datafusion_extracted_N` names and advances `alias_generator` past them.
fn advance_generator_past_existing(
    plan: &LogicalPlan,
    alias_generator: &Arc<AliasGenerator>,
) -> Result<()> {
    let mut max_id: usize = 0;
    let mut check_name = |name: &str| {
        if let Some(rest) = name.strip_prefix(EXTRACTED_PREFIX)
            && let Some(digits) = rest.strip_prefix('_')
            && let Ok(n) = digits.parse::<usize>()
        {
            max_id = max_id.max(n);
        }
    };

    plan.apply_with_subqueries(|node| {
        for field in node.schema().fields() {
            check_name(field.name());
        }
        node.apply_expressions(|expr| {
            expr.apply(|e| {
                match e {
                    Expr::Alias(alias) => check_name(&alias.name),
                    Expr::Column(col) => check_name(&col.name),
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(TreeNodeRecursion::Continue)
    })?;

    if max_id > 0 {
        loop {
            let next = alias_generator.next(EXTRACTED_PREFIX);
            if let Some(rest) = next.strip_prefix(EXTRACTED_PREFIX)
                && let Some(digits) = rest.strip_prefix('_')
                && let Ok(n) = digits.parse::<usize>()
                && n >= max_id
            {
                break;
            }
        }
    }
    Ok(())
}

/// Optimizes a standalone plan root (either the top-level plan or a subquery
/// plan), then recursively optimizes any nested subquery plans inside
/// expressions.
fn rewrite_plan_root(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    generator_seeded: &mut bool,
) -> Result<Transformed<LogicalPlan>> {
    // Fast path: bare TableScan or a simple column-only Projection over a
    // TableScan has no extractable expressions and no subqueries.
    match &plan {
        LogicalPlan::TableScan(_) => return Ok(Transformed::no(plan)),
        LogicalPlan::Projection(proj)
            if matches!(proj.input.as_ref(), LogicalPlan::TableScan(_))
                && proj
                    .expr
                    .iter()
                    .all(|e| matches!(unalias(e), Expr::Column(_))) =>
        {
            return Ok(Transformed::no(plan));
        }
        _ => {}
    }

    let mut state = AnalysisState::new(config, generator_seeded);
    let _ = analyze_node(&plan, &plan, &mut state)?;

    let mut transformed = false;
    let plan = if !state.all_extracted_names.is_empty() {
        let orig_schema = Arc::clone(plan.schema());
        let (rewritten, _, _) = rewrite_node(plan, &mut state)?;
        let restored = strip_extra_columns(
            rewritten,
            orig_schema.as_ref(),
            &state.all_extracted_names,
        )?;
        transformed = true;
        restored
    } else {
        plan
    };

    // Recursively process any subquery plans inside expressions.
    let sub_result = rewrite_subqueries_in_plan(plan, config, generator_seeded)?;
    Ok(Transformed::new_transformed(
        sub_result.data,
        transformed || sub_result.transformed,
    ))
}

fn rewrite_subqueries_in_plan(
    plan: LogicalPlan,
    config: &dyn OptimizerConfig,
    generator_seeded: &mut bool,
) -> Result<Transformed<LogicalPlan>> {
    plan.transform_up(|node| {
        let mut any_changed = false;
        let transformed_node = node.map_expressions(|expr| {
            expr.transform_up(|e| match e {
                Expr::Exists(mut exists) => {
                    let sub = Arc::unwrap_or_clone(exists.subquery.subquery);
                    let res = rewrite_plan_root(sub, config, generator_seeded)?;
                    if res.transformed {
                        any_changed = true;
                    }
                    exists.subquery.subquery = Arc::new(res.data);
                    Ok(Transformed::new_transformed(
                        Expr::Exists(exists),
                        res.transformed,
                    ))
                }
                Expr::InSubquery(mut in_sub) => {
                    let sub = Arc::unwrap_or_clone(in_sub.subquery.subquery);
                    let res = rewrite_plan_root(sub, config, generator_seeded)?;
                    if res.transformed {
                        any_changed = true;
                    }
                    in_sub.subquery.subquery = Arc::new(res.data);
                    Ok(Transformed::new_transformed(
                        Expr::InSubquery(in_sub),
                        res.transformed,
                    ))
                }
                Expr::SetComparison(mut set_cmp) => {
                    let sub = Arc::unwrap_or_clone(set_cmp.subquery.subquery);
                    let res = rewrite_plan_root(sub, config, generator_seeded)?;
                    if res.transformed {
                        any_changed = true;
                    }
                    set_cmp.subquery.subquery = Arc::new(res.data);
                    Ok(Transformed::new_transformed(
                        Expr::SetComparison(set_cmp),
                        res.transformed,
                    ))
                }
                Expr::ScalarSubquery(mut scalar_sub) => {
                    let sub = Arc::unwrap_or_clone(scalar_sub.subquery);
                    let res = rewrite_plan_root(sub, config, generator_seeded)?;
                    if res.transformed {
                        any_changed = true;
                    }
                    scalar_sub.subquery = Arc::new(res.data);
                    Ok(Transformed::new_transformed(
                        Expr::ScalarSubquery(scalar_sub),
                        res.transformed,
                    ))
                }
                other => Ok(Transformed::no(other)),
            })
        })?;
        Ok(Transformed::new_transformed(
            transformed_node.data,
            any_changed || transformed_node.transformed,
        ))
    })
}

/// Pass A + B: bottom-up lineage computation and maximal leaf expression
/// collection.
fn analyze_node(
    root_plan: &LogicalPlan,
    plan: &LogicalPlan,
    state: &mut AnalysisState<'_>,
) -> Result<NodeLineage> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let source_id = state.register_source(
                Arc::clone(&scan.projected_schema),
                SourceKind::TableScan,
            );
            Ok(NodeLineage {
                unique_scan: Some(source_id),
                ..NodeLineage::produced(source_id, scan.projected_schema.fields().len())
            })
        }
        LogicalPlan::Projection(proj) => {
            let input_lineage = analyze_node(root_plan, &proj.input, state)?;
            if !matches!(proj.input.as_ref(), LogicalPlan::TableScan(_)) {
                let lookup = SingleInputLookup::new(proj.input.schema(), &input_lineage);
                for expr in &proj.expr {
                    state.analyze_expr(root_plan, expr, &lookup)?;
                }
            }
            let source_id = computes_column(proj).then(|| {
                state.register_source(
                    Arc::clone(&proj.schema),
                    SourceKind::Projection {
                        exprs: proj.expr.clone(),
                        input_schema: Arc::clone(proj.input.schema()),
                        input_lineage: input_lineage.clone(),
                        input_is_table_scan: matches!(
                            proj.input.as_ref(),
                            LogicalPlan::TableScan(_)
                        ),
                    },
                )
            });
            Ok(projection_output_lineage(
                &proj.expr,
                proj.input.schema(),
                &input_lineage,
                source_id,
            ))
        }
        LogicalPlan::Filter(filter) => {
            let input_lineage = analyze_node(root_plan, &filter.input, state)?;
            let lookup = SingleInputLookup::new(filter.input.schema(), &input_lineage);
            state.analyze_expr(root_plan, &filter.predicate, &lookup)?;
            Ok(input_lineage.crossed())
        }
        LogicalPlan::Sort(sort) => {
            // A sort buffers its input, so its own keys benefit too.
            let input_lineage = analyze_node(root_plan, &sort.input, state)?.crossed();
            let lookup = SingleInputLookup::new(sort.input.schema(), &input_lineage);
            for sort_expr in &sort.expr {
                state.analyze_expr(root_plan, &sort_expr.expr, &lookup)?;
            }
            Ok(input_lineage)
        }
        LogicalPlan::Limit(limit) => analyze_node(root_plan, &limit.input, state),
        LogicalPlan::Repartition(repart) => {
            Ok(analyze_node(root_plan, &repart.input, state)?.crossed())
        }
        LogicalPlan::SubqueryAlias(alias) => analyze_node(root_plan, &alias.input, state),
        LogicalPlan::Join(join) => {
            let left_lineage = analyze_node(root_plan, &join.left, state)?.crossed();
            let right_lineage = analyze_node(root_plan, &join.right, state)?.crossed();
            let left_lookup = SingleInputLookup::new(join.left.schema(), &left_lineage);
            let right_lookup =
                SingleInputLookup::new(join.right.schema(), &right_lineage);
            for (l, r) in &join.on {
                state.analyze_expr(root_plan, l, &left_lookup)?;
                state.analyze_expr(root_plan, r, &right_lookup)?;
            }
            if let Some(filter) = &join.filter {
                let both_lookup = JoinInputLookup::new(
                    join.left.schema(),
                    &left_lineage,
                    join.right.schema(),
                    &right_lineage,
                );
                state.analyze_expr(root_plan, filter, &both_lookup)?;
            }
            Ok(join_output_lineage(
                join.join_type,
                left_lineage,
                right_lineage,
            ))
        }
        LogicalPlan::Aggregate(agg) => {
            let input_lineage = analyze_node(root_plan, &agg.input, state)?;
            let lookup = SingleInputLookup::new(agg.input.schema(), &input_lineage);
            for expr in &agg.group_expr {
                state.analyze_expr(root_plan, expr, &lookup)?;
            }
            for expr in &agg.aggr_expr {
                state.analyze_expr(root_plan, expr, &lookup)?;
            }
            Ok(analyze_opaque(plan, state))
        }
        LogicalPlan::Window(window) => {
            let input_lineage = analyze_node(root_plan, &window.input, state)?.crossed();
            let lookup = SingleInputLookup::new(window.input.schema(), &input_lineage);
            for expr in &window.window_expr {
                state.analyze_expr(root_plan, expr, &lookup)?;
            }
            let source_id =
                state.register_source(Arc::clone(&window.schema), SourceKind::Opaque);
            Ok(input_lineage.append_produced(source_id, window.schema.fields().len()))
        }
        LogicalPlan::Union(union) => {
            let mut branch_lineages = Vec::with_capacity(union.inputs.len());
            for input in &union.inputs {
                branch_lineages.push(analyze_node(root_plan, input, state)?);
            }
            let len = union.schema.fields().len();
            let union_id = SourceId(state.sources.len());
            let lineage = NodeLineage::union(union_id, len, &branch_lineages);
            state.register_source(
                Arc::clone(&union.schema),
                SourceKind::Union { branch_lineages },
            );
            Ok(lineage)
        }
        other => {
            for input in other.inputs() {
                let _ = analyze_node(root_plan, input, state)?;
            }
            Ok(analyze_opaque(other, state))
        }
    }
}

fn analyze_opaque(plan: &LogicalPlan, state: &mut AnalysisState<'_>) -> NodeLineage {
    let source_id = state.register_source(Arc::clone(plan.schema()), SourceKind::Opaque);
    NodeLineage::produced(source_id, plan.schema().fields().len())
}

fn projection_output_lineage(
    exprs: &[Expr],
    input_schema: &DFSchema,
    input_lineage: &NodeLineage,
    computed_source: Option<SourceId>,
) -> NodeLineage {
    let cols = exprs
        .iter()
        .enumerate()
        .map(|(col_idx, expr)| {
            if let Expr::Column(c) = unalias(expr) {
                let idx = input_schema.index_of_column(c).ok()?;
                input_lineage.cols.get(idx).copied().flatten()
            } else {
                computed_source.map(|source_id| ColOrigin {
                    source_id,
                    col_idx,
                    crossed: false,
                })
            }
        })
        .collect();
    NodeLineage {
        cols,
        unique_scan: input_lineage.unique_scan,
    }
}

fn join_output_lineage(
    join_type: JoinType,
    mut left: NodeLineage,
    mut right: NodeLineage,
) -> NodeLineage {
    let cols = match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
            left.cols.extend(right.cols);
            left.cols
        }
        JoinType::LeftSemi | JoinType::LeftAnti => left.cols,
        JoinType::RightSemi | JoinType::RightAnti => right.cols,
        JoinType::LeftMark => {
            left.cols.push(None);
            left.cols
        }
        JoinType::RightMark => {
            right.cols.push(None);
            right.cols
        }
    };
    NodeLineage {
        cols,
        unique_scan: None,
    }
}

type RewriteResult = (LogicalPlan, HashMap<ExtractionKey, Column>, NodeLineage);

/// Pass C: bottom-up rewrite that materializes extracted expressions once at
/// each `TableScan`, threads them through intermediate operators, and rewrites
/// consuming expressions.
fn rewrite_node(
    plan: LogicalPlan,
    state: &mut AnalysisState<'_>,
) -> Result<RewriteResult> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let source_id = state.next_rewrite_source_id();
            let lineage = NodeLineage {
                unique_scan: Some(source_id),
                ..NodeLineage::produced(source_id, scan.projected_schema.fields().len())
            };
            let schema = Arc::clone(&scan.projected_schema);
            let (plan, available) = state.extract_above(
                LogicalPlan::TableScan(scan),
                Some(source_id),
                &schema,
                HashMap::new(),
            )?;
            Ok((plan, available, lineage))
        }
        LogicalPlan::Projection(proj) => {
            let computes_column = computes_column(&proj);
            let orig_schema = Arc::clone(&proj.schema);
            let orig_input_schema = Arc::clone(proj.input.schema());
            let input_is_table_scan =
                matches!(proj.input.as_ref(), LogicalPlan::TableScan(_));
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(proj.input), state)?;

            let source_id = computes_column.then(|| state.next_rewrite_source_id());
            let output_lineage = projection_output_lineage(
                &proj.expr,
                &orig_input_schema,
                &input_lineage,
                source_id,
            );

            let lookup = SingleInputLookup::new(&orig_input_schema, &input_lineage);
            let mut new_exprs = Vec::with_capacity(proj.expr.len() + available.len());
            for (i, expr) in proj.expr.into_iter().enumerate() {
                if !input_is_table_scan {
                    let was_aliased = matches!(&expr, Expr::Alias(_));
                    let rewritten = state.rewrite_expr(expr, &lookup, &available)?;
                    if rewritten.transformed && !was_aliased {
                        let (q, f) = orig_schema.qualified_field(i);
                        new_exprs
                            .push(rewritten.data.alias_qualified(q.cloned(), f.name()));
                    } else {
                        new_exprs.push(rewritten.data);
                    }
                } else {
                    new_exprs.push(expr);
                }
            }

            let mut next_available = HashMap::new();
            for (expr_idx, extraction) in source_id
                .map(|id| state.sources[id.0].extractions.clone())
                .into_iter()
                .flatten()
                .enumerate()
            {
                let (Placement::Inline(mut expr), Some(alias)) =
                    (extraction.placement, extraction.alias)
                else {
                    continue;
                };
                if !input_is_table_scan {
                    expr = state.rewrite_expr(expr, &lookup, &available)?.data;
                }
                next_available.insert(
                    ExtractionKey {
                        source_id: source_id.expect("extractions have a source"),
                        expr_idx,
                    },
                    Column::new_unqualified(&alias),
                );
                new_exprs.push(expr.alias(alias));
            }

            // Thread only extracted columns still needed by ancestors above this Projection.
            let mut threaded: Vec<(ExtractionKey, Column)> =
                state.still_needed(available).into_iter().collect();
            threaded.sort_by_key(|(k, _)| *k);

            for (k, col) in threaded {
                new_exprs.push(Expr::Column(col.clone()));
                next_available.insert(k, col);
            }

            let new_proj = Projection::try_new(new_exprs, Arc::new(new_input))?;
            let (plan, available) = state.extract_above(
                LogicalPlan::Projection(new_proj),
                source_id,
                &orig_schema,
                next_available,
            )?;
            Ok((plan, available, output_lineage))
        }
        LogicalPlan::Filter(filter) => {
            let orig_input_schema = Arc::clone(filter.input.schema());
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(filter.input), state)?;
            let lookup = SingleInputLookup::new(&orig_input_schema, &input_lineage);
            let new_pred = state
                .rewrite_expr(filter.predicate, &lookup, &available)?
                .data;
            let new_filter = Filter::try_new(new_pred, Arc::new(new_input))?;
            Ok((LogicalPlan::Filter(new_filter), available, input_lineage))
        }
        LogicalPlan::Sort(sort) => {
            let orig_input_schema = Arc::clone(sort.input.schema());
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(sort.input), state)?;
            let lookup = SingleInputLookup::new(&orig_input_schema, &input_lineage);
            let new_exprs = sort
                .expr
                .into_iter()
                .map(|mut sort_expr| {
                    sort_expr.expr = state
                        .rewrite_expr(sort_expr.expr, &lookup, &available)?
                        .data;
                    Ok(sort_expr)
                })
                .collect::<Result<Vec<_>>>()?;
            let new_sort = Sort {
                expr: new_exprs,
                input: Arc::new(new_input),
                fetch: sort.fetch,
            };
            Ok((LogicalPlan::Sort(new_sort), available, input_lineage))
        }
        LogicalPlan::Limit(limit) => {
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(limit.input), state)?;
            let new_limit = Limit {
                skip: limit.skip,
                fetch: limit.fetch,
                input: Arc::new(new_input),
            };
            Ok((LogicalPlan::Limit(new_limit), available, input_lineage))
        }
        LogicalPlan::Repartition(repart) => {
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(repart.input), state)?;
            let new_repart = Repartition {
                input: Arc::new(new_input),
                partitioning_scheme: repart.partitioning_scheme,
            };
            Ok((
                LogicalPlan::Repartition(new_repart),
                available,
                input_lineage,
            ))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let (new_input, mut available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(alias.input), state)?;
            let new_alias = SubqueryAlias::try_new(Arc::new(new_input), alias.alias)?;
            for col in available.values_mut() {
                *col = Column::new(Some(new_alias.alias.clone()), col.name.clone());
            }
            Ok((
                LogicalPlan::SubqueryAlias(new_alias),
                available,
                input_lineage,
            ))
        }
        LogicalPlan::Join(join) => {
            let orig_left_schema = Arc::clone(join.left.schema());
            let orig_right_schema = Arc::clone(join.right.schema());
            let (new_left, left_avail, left_lineage) =
                rewrite_node(Arc::unwrap_or_clone(join.left), state)?;
            let (new_right, right_avail, right_lineage) =
                rewrite_node(Arc::unwrap_or_clone(join.right), state)?;

            let left_lookup = SingleInputLookup::new(&orig_left_schema, &left_lineage);
            let right_lookup = SingleInputLookup::new(&orig_right_schema, &right_lineage);
            let new_on = join
                .on
                .into_iter()
                .map(|(l, r)| {
                    let nl = state.rewrite_expr(l, &left_lookup, &left_avail)?.data;
                    let nr = state.rewrite_expr(r, &right_lookup, &right_avail)?.data;
                    Ok((nl, nr))
                })
                .collect::<Result<Vec<_>>>()?;

            let mut both_avail =
                HashMap::with_capacity(left_avail.len() + right_avail.len());
            both_avail.extend(left_avail.iter().map(|(k, v)| (*k, v.clone())));
            both_avail.extend(right_avail.iter().map(|(k, v)| (*k, v.clone())));

            let new_filter = join
                .filter
                .map(|f| {
                    let both_lookup = JoinInputLookup::new(
                        &orig_left_schema,
                        &left_lineage,
                        &orig_right_schema,
                        &right_lineage,
                    );
                    state.rewrite_expr(f, &both_lookup, &both_avail).data()
                })
                .transpose()?;

            let new_schema = Arc::new(build_join_schema(
                new_left.schema(),
                new_right.schema(),
                &join.join_type,
            )?);
            let out_avail = match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    both_avail
                }
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => {
                    left_avail
                }
                JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => {
                    right_avail
                }
            };
            let out_lineage =
                join_output_lineage(join.join_type, left_lineage, right_lineage);

            let new_join = Join {
                left: Arc::new(new_left),
                right: Arc::new(new_right),
                on: new_on,
                filter: new_filter,
                join_type: join.join_type,
                join_constraint: join.join_constraint,
                schema: new_schema,
                null_equality: join.null_equality,
                null_aware: join.null_aware,
                null_aware_value_keys: join.null_aware_value_keys,
            };
            Ok((LogicalPlan::Join(new_join), out_avail, out_lineage))
        }
        LogicalPlan::Aggregate(agg) => {
            let orig_schema = Arc::clone(&agg.schema);
            let orig_input_schema = Arc::clone(agg.input.schema());
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(agg.input), state)?;
            let lookup = SingleInputLookup::new(&orig_input_schema, &input_lineage);

            let new_group_expr = agg
                .group_expr
                .into_iter()
                .map(|e| state.rewrite_expr(e, &lookup, &available).data())
                .collect::<Result<Vec<_>>>()?;
            let new_aggr_expr = agg
                .aggr_expr
                .into_iter()
                .map(|e| state.rewrite_expr(e, &lookup, &available).data())
                .collect::<Result<Vec<_>>>()?;

            let new_agg = LogicalPlan::Aggregate(Aggregate::try_new(
                Arc::new(new_input),
                new_group_expr,
                new_aggr_expr,
            )?);
            rewrite_opaque(new_agg, &orig_schema, state)
        }
        LogicalPlan::Window(window) => {
            let orig_schema = Arc::clone(&window.schema);
            let orig_input_schema = Arc::clone(window.input.schema());
            let (new_input, available, input_lineage) =
                rewrite_node(Arc::unwrap_or_clone(window.input), state)?;
            let lookup = SingleInputLookup::new(&orig_input_schema, &input_lineage);

            let new_window_expr = window
                .window_expr
                .into_iter()
                .map(|e| state.rewrite_expr(e, &lookup, &available).data())
                .collect::<Result<Vec<_>>>()?;

            let new_window = LogicalPlan::Window(Window::try_new(
                new_window_expr,
                Arc::new(new_input),
            )?);
            let source_id = state.next_rewrite_source_id();
            let (plan, available) = state.extract_above(
                new_window,
                Some(source_id),
                &orig_schema,
                available,
            )?;
            let lineage =
                input_lineage.append_produced(source_id, orig_schema.fields().len());
            Ok((plan, available, lineage))
        }
        LogicalPlan::Union(Union { inputs, schema }) => {
            let mut rewritten_branches = Vec::with_capacity(inputs.len());
            let mut branch_lineages = Vec::with_capacity(inputs.len());
            for input in inputs {
                let orig_schema = Arc::clone(input.schema());
                let (rewritten, avail, lineage) =
                    rewrite_node(Arc::unwrap_or_clone(input), state)?;
                branch_lineages.push(lineage);
                rewritten_branches.push((orig_schema, rewritten, avail));
            }
            let union_id = state.next_rewrite_source_id();
            let union_lineage =
                NodeLineage::union(union_id, schema.fields().len(), &branch_lineages);
            let extractions: Vec<_> = state.sources[union_id.0]
                .extractions
                .iter()
                .enumerate()
                .filter_map(|(expr_idx, e)| match (&e.placement, &e.alias) {
                    (Placement::Branches(keys), Some(alias)) => {
                        Some((expr_idx, keys.clone(), alias.clone()))
                    }
                    _ => None,
                })
                .collect();
            if extractions.is_empty() {
                let new_inputs = rewritten_branches
                    .into_iter()
                    .map(|(orig_schema, rewritten, _)| {
                        Ok(Arc::new(strip_extra_columns(
                            rewritten,
                            orig_schema.as_ref(),
                            &state.all_extracted_names,
                        )?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                // A rewritten branch can have a column that is nullable now, so the
                // union needs a new schema.
                let union = LogicalPlan::Union(Union::try_new(new_inputs)?);
                let (plan, available) = state.extract_above(
                    union,
                    Some(union_id),
                    &schema,
                    HashMap::new(),
                )?;
                return Ok((plan, available, union_lineage));
            }

            let mut new_inputs = Vec::with_capacity(rewritten_branches.len());
            for (branch_idx, (orig_schema, rewritten, avail)) in
                rewritten_branches.into_iter().enumerate()
            {
                let mut exprs: Vec<Expr> = rewritten
                    .schema()
                    .iter()
                    .filter(|(_, f)| !state.all_extracted_names.contains(f.name()))
                    .zip(orig_schema.iter())
                    .map(|((cur_q, cur_f), (tgt_q, tgt_f))| {
                        let col_expr =
                            Expr::Column(Column::new(cur_q.cloned(), cur_f.name()));
                        if cur_q != tgt_q || cur_f.name() != tgt_f.name() {
                            col_expr.alias_qualified(tgt_q.cloned(), tgt_f.name())
                        } else {
                            col_expr
                        }
                    })
                    .collect();

                for (_, branch_keys, union_alias) in &extractions {
                    let branch_key = branch_keys[branch_idx];
                    if let Some(cnt) = state.remaining_uses.get_mut(&branch_key) {
                        *cnt = cnt.saturating_sub(1);
                    }
                    let branch_col = avail[&branch_key].clone();
                    let col_expr = Expr::Column(branch_col.clone());
                    if branch_col.relation.is_some() || branch_col.name != *union_alias {
                        exprs.push(col_expr.alias(union_alias));
                    } else {
                        exprs.push(col_expr);
                    }
                }

                let branch_proj = Projection::try_new(exprs, Arc::new(rewritten))?;
                new_inputs.push(Arc::new(LogicalPlan::Projection(branch_proj)));
            }

            let mut union_avail = HashMap::with_capacity(extractions.len());
            for (expr_idx, _, union_alias) in extractions {
                union_avail.insert(
                    ExtractionKey {
                        source_id: union_id,
                        expr_idx,
                    },
                    Column::new_unqualified(union_alias),
                );
            }

            let new_union = LogicalPlan::Union(Union::try_new(new_inputs)?);
            let (plan, available) =
                state.extract_above(new_union, Some(union_id), &schema, union_avail)?;
            Ok((plan, available, union_lineage))
        }
        other => rewrite_barrier_node(other, state),
    }
}

/// Rewrites children of a barrier node, restoring each child's exact original
/// schema so no extracted columns leak across the barrier.
fn rewrite_barrier_node(
    plan: LogicalPlan,
    state: &mut AnalysisState<'_>,
) -> Result<RewriteResult> {
    let orig_schema = Arc::clone(plan.schema());
    let new_plan = plan
        .map_children(|child| {
            let orig_schema = Arc::clone(child.schema());
            let (rewritten, _, _) = rewrite_node(child, state)?;
            let restored = strip_extra_columns(
                rewritten,
                orig_schema.as_ref(),
                &state.all_extracted_names,
            )?;
            Ok(Transformed::yes(restored))
        })?
        .data;

    rewrite_opaque(new_plan, &orig_schema, state)
}

/// Finishes the rewrite of a node that produces all of its columns.
fn rewrite_opaque(
    plan: LogicalPlan,
    orig_schema: &DFSchema,
    state: &mut AnalysisState<'_>,
) -> Result<RewriteResult> {
    let source_id = state.next_rewrite_source_id();
    let (plan, available) =
        state.extract_above(plan, Some(source_id), orig_schema, HashMap::new())?;
    let lineage = NodeLineage::produced(source_id, orig_schema.fields().len());
    Ok((plan, available, lineage))
}

/// Restores `target_schema` over `plan` by stripping any generated
/// `__datafusion_extracted_N` columns and re-aliasing any renamed columns back
/// to their original `(qualifier, name)`.
fn strip_extra_columns(
    plan: LogicalPlan,
    target_schema: &DFSchema,
    extracted_names: &HashSet<String>,
) -> Result<LogicalPlan> {
    restore_schema(plan, target_schema, extracted_names, std::iter::empty())
}

/// Like [`strip_extra_columns`], but the output also has the columns of `keep`.
fn restore_schema(
    plan: LogicalPlan,
    target_schema: &DFSchema,
    extracted_names: &HashSet<String>,
    keep: impl Iterator<Item = Column>,
) -> Result<LogicalPlan> {
    let keep: Vec<_> = keep.collect();
    if keep.is_empty() && plan.schema().as_ref() == target_schema {
        return Ok(plan);
    }

    let kept_fields: Vec<_> =
        if plan.schema().fields().len() == target_schema.fields().len() {
            plan.schema().iter().collect()
        } else {
            plan.schema()
                .iter()
                .filter(|(_, f)| !extracted_names.contains(f.name()))
                .collect()
        };

    if kept_fields.len() != target_schema.fields().len() {
        return Ok(plan);
    }

    let mut needs_projection =
        plan.schema().fields().len() != target_schema.fields().len() + keep.len();
    let mut exprs = Vec::with_capacity(target_schema.fields().len());
    for ((cur_q, cur_f), (tgt_q, tgt_f)) in
        kept_fields.into_iter().zip(target_schema.iter())
    {
        let col_expr = Expr::Column(Column::new(cur_q.cloned(), cur_f.name()));
        if cur_q != tgt_q || cur_f.name() != tgt_f.name() {
            needs_projection = true;
            exprs.push(col_expr.alias_qualified(tgt_q.cloned(), tgt_f.name()));
        } else {
            exprs.push(col_expr);
        }
    }

    if !needs_projection {
        return Ok(plan);
    }
    exprs.extend(keep.into_iter().map(Expr::Column));

    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OptimizerContext;
    use crate::optimize_projections::OptimizeProjections;
    use crate::optimizer::Optimizer;
    use crate::test::udfs::{get_field_like, leaf_udf_expr};
    use crate::test::{test_table_scan, test_table_scan_with_struct};
    use datafusion_expr::{LogicalPlanBuilder, col, lit};

    fn optimize(plan: LogicalPlan) -> Result<LogicalPlan> {
        let optimizer = Optimizer::with_rules(vec![
            Arc::new(ScanExpressionPushdown::new()),
            Arc::new(OptimizeProjections::new()),
        ]);
        optimizer.optimize(plan, &OptimizerContext::new(), |_, _| {})
    }

    #[test]
    fn deduplicates_identical_leaf_expr_across_filter_and_projection() -> Result<()> {
        // #25447 shape: same leaf expression in both Filter and Projection is
        // computed only once at the TableScan.
        let plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").eq(lit(1u32)))?
            .project(vec![col("id"), get_field_like(col("user"), "status")])?
            .build()?;

        let optimized = optimize(plan)?;
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r#"
        Projection: test.id, __datafusion_extracted_1 AS get_field_like(test.user,Utf8("status"))
          Filter: __datafusion_extracted_1 = UInt32(1)
            Projection: test.id, get_field_like(test.user, Utf8("status")) AS __datafusion_extracted_1
              TableScan: test projection=[id, user]
        "#
        );
        Ok(())
    }

    #[test]
    fn handles_swapped_column_aliases_without_ambiguity() -> Result<()> {
        // #25446 shape: b AS a, a AS b under a leaf expression.
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![col("b").alias("a"), col("a").alias("b"), col("c")])?
            .filter(leaf_udf_expr(col("a")).eq(lit(1u32)))?
            .project(vec![col("c")])?
            .build()?;

        let optimized = optimize(plan)?;
        // `a` in the filter refers to `test.b` at the TableScan.
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r"
        Projection: test.c
          Filter: __datafusion_extracted_1 = UInt32(1)
            Projection: test.c, leaf_udf(test.b) AS __datafusion_extracted_1
              TableScan: test projection=[b, c]
        "
        );
        Ok(())
    }

    #[test]
    fn handles_same_name_computed_alias_safely() -> Result<()> {
        // #25414 shape: computed column with same name as input (`a + 1 AS a`).
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![(col("a") + lit(1u32)).alias("a"), col("b")])?
            .filter(leaf_udf_expr(col("a")).eq(lit(1u32)))?
            .project(vec![col("b")])?
            .build()?;

        let optimized = optimize(plan)?;
        // `a` is computed (not a scan pass-through), so leaf_udf(a) must stay
        // above the projection and NOT push down to test.a.
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r"
        Projection: test.b
          Filter: leaf_udf(a) = UInt32(1)
            Projection: test.a + UInt32(1) AS a, test.b
              TableScan: test projection=[a, b]
        "
        );
        Ok(())
    }

    #[test]
    fn pushes_zero_arg_leaf_udf_to_unique_scan() -> Result<()> {
        use arrow::datatypes::DataType;
        use datafusion_expr::{
            ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
            TypeSignature, Volatility,
        };

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct ZeroArgLeafUDF {
            signature: Signature,
        }

        impl ScalarUDFImpl for ZeroArgLeafUDF {
            fn name(&self) -> &str {
                "file_row_index_like"
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Int64)
            }
            fn invoke_with_args(
                &self,
                _args: ScalarFunctionArgs,
            ) -> Result<ColumnarValue> {
                panic!("not intended for execution")
            }
            fn placement(&self, _args: &[ExpressionPlacement]) -> ExpressionPlacement {
                ExpressionPlacement::MoveTowardsLeafNodes
            }
        }

        let udf = ScalarUDF::new_from_impl(ZeroArgLeafUDF {
            signature: Signature::new(TypeSignature::Nullary, Volatility::Immutable),
        });
        let row_idx = udf.call(vec![]);

        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .filter(row_idx.clone().gt(lit(2i64)))?
            .project(vec![col("a"), row_idx])?
            .build()?;

        let optimized = optimize(plan)?;
        // Both occurrences of `file_row_index_like()` should be deduplicated
        // into a single extraction projection directly above `TableScan`.
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r"
        Projection: test.a, __datafusion_extracted_1 AS file_row_index_like()
          Filter: __datafusion_extracted_1 > Int64(2)
            Projection: test.a, file_row_index_like() AS __datafusion_extracted_1
              TableScan: test projection=[a]
        "
        );
        Ok(())
    }

    #[test]
    fn does_not_push_or_deduplicate_volatile_leaf_udf_with_args() -> Result<()> {
        use crate::test::udfs::PlacementTestUDF;
        use datafusion_expr::{ScalarUDF, Volatility};

        let volatile_udf = ScalarUDF::new_from_impl(
            PlacementTestUDF::new()
                .with_placement(ExpressionPlacement::MoveTowardsLeafNodes)
                .with_volatility(Volatility::Volatile),
        );
        let call = volatile_udf.call(vec![col("a")]);

        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .filter(col("b").gt(lit(5u32)))?
            .project(vec![call.clone().alias("v1"), call.alias("v2")])?
            .build()?;

        let optimized = optimize(plan)?;
        // Volatile UDF with arguments must NOT be pushed below Filter or
        // deduplicated into `__datafusion_extracted_*`.
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r"
        Projection: leaf_udf(test.a) AS v1, leaf_udf(test.a) AS v2
          Filter: test.b > UInt32(5)
            TableScan: test projection=[a, b]
        "
        );
        Ok(())
    }

    #[test]
    fn skips_existing_user_alias_with_extracted_prefix() -> Result<()> {
        // User alias literally named `__datafusion_extracted_1`: the generator
        // must advance past it so extracted columns do not collide.
        let plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").gt(lit(0u32)))?
            .project(vec![
                col("id").alias("__datafusion_extracted_1"),
                get_field_like(col("user"), "status"),
            ])?
            .build()?;

        let optimized = optimize(plan)?;
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r#"
        Projection: test.id AS __datafusion_extracted_1, __datafusion_extracted_2 AS get_field_like(test.user,Utf8("status"))
          Filter: __datafusion_extracted_2 > UInt32(0)
            Projection: test.id, get_field_like(test.user, Utf8("status")) AS __datafusion_extracted_2
              TableScan: test projection=[id, user]
        "#
        );
        Ok(())
    }

    #[test]
    fn respects_enable_leaf_expression_pushdown_flag() -> Result<()> {
        let plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").gt(lit(0u32)))?
            .project(vec![col("id")])?
            .build()?;

        let mut options = datafusion_common::config::ConfigOptions::default();
        options.optimizer.enable_leaf_expression_pushdown = false;
        let ctx = OptimizerContext::new_with_config_options(Arc::new(options));
        let res = ScanExpressionPushdown::new().rewrite(plan, &ctx)?;
        assert!(!res.transformed);
        Ok(())
    }

    #[test]
    fn noop_fast_paths_return_untransformed() -> Result<()> {
        let ctx = OptimizerContext::new();
        let rule = ScanExpressionPushdown::new();

        // Bare TableScan fast path
        let scan = test_table_scan()?;
        assert!(!rule.rewrite(scan, &ctx)?.transformed);

        // Column-only Projection over TableScan fast path
        let col_proj = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![col("a"), col("b").alias("b_alias")])?
            .build()?;
        assert!(!rule.rewrite(col_proj, &ctx)?.transformed);

        // Non-trivial plan with no extractable expressions
        let no_leaf = LogicalPlanBuilder::from(test_table_scan()?)
            .filter(col("a").gt(lit(1u32)))?
            .project(vec![col("a") + lit(1u32)])?
            .build()?;
        assert!(!rule.rewrite(no_leaf, &ctx)?.transformed);
        Ok(())
    }

    #[test]
    fn pushes_through_sort_limit_repartition_and_subquery_alias() -> Result<()> {
        use datafusion_expr::Partitioning;

        let plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .repartition(Partitioning::RoundRobinBatch(4))?
            .limit(1, Some(10))?
            .alias("aliased")?
            .sort(vec![
                get_field_like(col("aliased.user"), "status").sort(true, false),
            ])?
            .project(vec![col("aliased.id")])?
            .build()?;

        let optimized = optimize(plan)?;
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r#"
        Projection: aliased.id
          Sort: aliased.__datafusion_extracted_1 ASC NULLS LAST
            SubqueryAlias: aliased
              Limit: skip=1, fetch=10
                Repartition: RoundRobinBatch partition_count=4
                  Projection: test.id, get_field_like(test.user, Utf8("status")) AS __datafusion_extracted_1
                    TableScan: test projection=[id, user]
        "#
        );
        Ok(())
    }

    #[test]
    fn pushes_from_aggregate_and_window_and_stops_at_barrier() -> Result<()> {
        use datafusion_expr::expr::AggregateFunction;
        use datafusion_expr::{ExprFunctionExt, WindowFrame, WindowFunctionDefinition};
        use datafusion_functions_aggregate::count::count_udaf;
        use datafusion_functions_window::row_number::row_number_udwf;

        let agg_plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .aggregate(
                vec![get_field_like(col("user"), "status")],
                vec![Expr::AggregateFunction(AggregateFunction::new_udf(
                    count_udaf(),
                    vec![get_field_like(col("user"), "name")],
                    false,
                    None,
                    vec![],
                    None,
                ))],
            )?
            .build()?;
        let agg_opt = optimize(agg_plan)?;
        let agg_display = agg_opt.display_indent().to_string();
        assert!(
            agg_display.contains("groupBy=[[__datafusion_extracted_1]]"),
            "expected group expr extracted:\n{agg_display}"
        );
        assert!(
            agg_display.contains("count(__datafusion_extracted_2)"),
            "expected aggr expr extracted:\n{agg_display}"
        );

        let win_expr = Expr::from(datafusion_expr::expr::WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(row_number_udwf()),
            vec![],
        ))
        .partition_by(vec![get_field_like(col("user"), "status")])
        .order_by(vec![])
        .window_frame(WindowFrame::new(None))
        .build()?;
        let win_plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .window(vec![win_expr])?
            .build()?;
        let win_opt = optimize(win_plan)?;
        let win_display = win_opt.display_indent().to_string();
        assert!(
            win_display.contains("PARTITION BY [__datafusion_extracted_1]"),
            "expected window partition expr extracted:\n{win_display}"
        );
        Ok(())
    }

    #[test]
    fn handles_joins_self_join_and_non_equi_filters() -> Result<()> {
        let left = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .alias("l")?
            .build()?;
        let right = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .alias("r")?
            .build()?;

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::RightSemi,
            JoinType::LeftMark,
            JoinType::RightMark,
        ] {
            let filter = get_field_like(col("l.user"), "status")
                .gt(get_field_like(col("r.user"), "status"));
            let plan = LogicalPlanBuilder::from(left.clone())
                .join_on(
                    right.clone(),
                    join_type,
                    vec![
                        get_field_like(col("l.user"), "id")
                            .eq(get_field_like(col("r.user"), "id")),
                        filter,
                    ],
                )?
                .build()?;
            let optimized = optimize(plan)?;
            let display = optimized.display_indent().to_string();
            assert!(
                display.contains("__datafusion_extracted_1")
                    && display.contains("__datafusion_extracted_2"),
                "expected join extractions for {join_type:?}:\n{display}"
            );
        }
        Ok(())
    }

    #[test]
    fn handles_barrier_nodes_union_distinct_and_unnest() -> Result<()> {
        // Union with extractions inside each branch
        let b1 = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").eq(lit(1u32)))?
            .project(vec![col("id")])?
            .build()?;
        let b2 = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").eq(lit(2u32)))?
            .project(vec![col("id")])?
            .build()?;
        let union_plan = LogicalPlanBuilder::from(b1)
            .union(b2)?
            .distinct()?
            .build()?;
        let union_opt = optimize(union_plan)?;
        let union_display = union_opt.display_indent().to_string();
        assert_eq!(
            union_display.matches("AS __datafusion_extracted_").count(),
            2,
            "expected one extraction per union branch:\n{union_display}"
        );

        // DistinctOn barrier
        let dist_on = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").eq(lit(1u32)))?
            .distinct_on(vec![col("id")], vec![col("id")], None)?
            .build()?;
        let dist_on_opt = optimize(dist_on)?;
        assert!(
            dist_on_opt
                .display_indent()
                .to_string()
                .contains("__datafusion_extracted_1")
        );

        // Unnest barrier: extraction below unnest works, extraction above unnest stops
        let unnest_plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(get_field_like(col("user"), "status").eq(lit(1u32)))?
            .unnest_column("user")?
            .build()?;
        let unnest_opt = optimize(unnest_plan)?;
        assert!(
            unnest_opt
                .display_indent()
                .to_string()
                .contains("__datafusion_extracted_1")
        );
        Ok(())
    }

    #[test]
    fn rewrites_nested_exists_in_and_scalar_subqueries() -> Result<()> {
        use datafusion_expr::{Subquery, exists, in_subquery, scalar_subquery};

        let make_sub = || -> Result<Arc<LogicalPlan>> {
            Ok(Arc::new(
                LogicalPlanBuilder::from(test_table_scan_with_struct()?)
                    .filter(get_field_like(col("user"), "status").eq(lit(1u32)))?
                    .project(vec![col("id")])?
                    .build()?,
            ))
        };

        let plan = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(
                exists(make_sub()?)
                    .and(in_subquery(col("id"), make_sub()?))
                    .and(col("id").eq(scalar_subquery(make_sub()?))),
            )?
            .project(vec![col("id")])?
            .build()?;

        // Check inner subquery rewriting directly via ScanExpressionPushdown
        let res =
            ScanExpressionPushdown::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(res.transformed);
        // Verify all 3 nested subqueries were rewritten
        let mut extracted_subqueries = 0usize;
        res.data.apply_with_subqueries(|node| {
            if let LogicalPlan::Filter(f) = node
                && f.predicate.to_string().contains("__datafusion_extracted_")
            {
                extracted_subqueries += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(extracted_subqueries, 3);
        let _ = Subquery {
            subquery: make_sub()?,
            outer_ref_columns: vec![],
            spans: Default::default(),
        };
        Ok(())
    }

    #[test]
    fn pushes_leaf_expr_through_union_all() -> Result<()> {
        let b1 = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(col("id").lt_eq(lit(3u32)))?
            .project(vec![col("user")])?
            .build()?;
        let b2 = LogicalPlanBuilder::from(test_table_scan_with_struct()?)
            .filter(col("id").gt(lit(3u32)))?
            .project(vec![col("user")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(b1)
            .union(b2)?
            .alias("u")?
            .project(vec![get_field_like(col("u.user"), "status")])?
            .build()?;

        let optimized = optimize(plan)?;
        insta::assert_snapshot!(
            format!("{optimized}"),
            @r#"
        Projection: u.__datafusion_extracted_1 AS get_field_like(u.user,Utf8("status"))
          SubqueryAlias: u
            Union
              Projection: __datafusion_extracted_1
                Filter: test.id <= UInt32(3)
                  Projection: test.id, get_field_like(test.user, Utf8("status")) AS __datafusion_extracted_1
                    TableScan: test projection=[id, user]
              Projection: __datafusion_extracted_1
                Filter: test.id > UInt32(3)
                  Projection: test.id, get_field_like(test.user, Utf8("status")) AS __datafusion_extracted_1
                    TableScan: test projection=[id, user]
        "#
        );
        Ok(())
    }

    /// Optimizes `plan` with the default rules, two times. The second run must
    /// give the same plan, except for the numbers of the generated aliases.
    fn optimize_twice(plan: LogicalPlan) -> Result<LogicalPlan> {
        fn renumber(plan: &LogicalPlan) -> String {
            let text = plan.display_indent().to_string();
            let mut ids: Vec<String> = vec![];
            text.split(EXTRACTED_PREFIX)
                .enumerate()
                .map(|(i, part)| {
                    if i == 0 {
                        return part.to_string();
                    }
                    let end = part[1..]
                        .find(|c: char| !c.is_ascii_digit())
                        .map_or(part.len(), |n| n + 1);
                    let (id, rest) = part.split_at(end);
                    let n = ids.iter().position(|x| x == id).unwrap_or_else(|| {
                        ids.push(id.to_string());
                        ids.len() - 1
                    });
                    format!("e{n}{rest}")
                })
                .collect::<Vec<_>>()
                .concat()
        }
        let config = OptimizerContext::new();
        let once = Optimizer::new().optimize(plan, &config, |_, _| {})?;
        let twice = Optimizer::new().optimize(once.clone(), &config, |_, _| {})?;
        assert_eq!(renumber(&once), renumber(&twice));
        Ok(once)
    }

    fn computed_column() -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![(col("a") + lit(1u32)).alias("x"), col("b")])
    }

    #[test]
    fn extracts_above_computed_column() -> Result<()> {
        // Only the leaf value goes through the sort
        let plan = computed_column()?
            .sort(vec![col("b").sort(true, false)])?
            .project(vec![leaf_udf_expr(col("x"))])?
            .build()?;
        insta::assert_snapshot!(format!("{}", optimize_twice(plan)?), @"
        Projection: __datafusion_extracted_1 AS leaf_udf(x)
          Sort: test.b ASC NULLS LAST
            Projection: test.b, leaf_udf(test.a + UInt32(1)) AS __datafusion_extracted_1
              TableScan: test projection=[a, b]
        ");

        // Every other reader of `x` shares the column, so it is computed once
        let plan = computed_column()?
            .sort(vec![col("b").sort(true, false)])?
            .project(vec![leaf_udf_expr(col("x")), col("x")])?
            .build()?;
        insta::assert_snapshot!(format!("{}", optimize_twice(plan)?), @"
        Projection: __datafusion_extracted_1 AS leaf_udf(x), x
          Sort: test.b ASC NULLS LAST
            Projection: x, test.b, leaf_udf(x) AS __datafusion_extracted_1
              Projection: test.a + UInt32(1) AS x, test.b
                TableScan: test projection=[a, b]
        ");
        Ok(())
    }

    #[test]
    fn does_not_extract_directly_above_producer() -> Result<()> {
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .aggregate(vec![col("a")], Vec::<Expr>::new())?
            .filter(leaf_udf_expr(col("a")).eq(lit(1u32)))?
            .limit(0, Some(5))?
            .build()?;
        let res =
            ScanExpressionPushdown::new().rewrite(plan, &OptimizerContext::new())?;
        assert!(!res.transformed);
        Ok(())
    }

    #[test]
    fn reads_volatile_leaf_column_once() -> Result<()> {
        use crate::test::udfs::PlacementTestUDF;
        use datafusion_expr::{ScalarUDF, Volatility};

        let volatile = ScalarUDF::new_from_impl(
            PlacementTestUDF::new()
                .with_placement(ExpressionPlacement::MoveTowardsLeafNodes)
                .with_volatility(Volatility::Volatile),
        );
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![volatile.call(vec![col("a")]).alias("v"), col("b")])?
            .sort(vec![col("b").sort(true, false)])?
            .project(vec![leaf_udf_expr(col("v")), col("v")])?
            .build()?;
        insta::assert_snapshot!(format!("{}", optimize_twice(plan)?), @"
        Projection: __datafusion_extracted_1 AS leaf_udf(v), v
          Sort: test.b ASC NULLS LAST
            Projection: v, test.b, leaf_udf(v) AS __datafusion_extracted_1
              Projection: leaf_udf(test.a) AS v, test.b
                TableScan: test projection=[a, b]
        ");
        Ok(())
    }

    #[test]
    fn nullary_leaf_goes_only_to_scans() -> Result<()> {
        use crate::test::udfs::PlacementTestUDF;
        use datafusion_expr::{ScalarUDF, Signature, Volatility};

        #[derive(Debug, PartialEq, Eq, Hash)]
        struct Nullary(Signature);
        impl datafusion_expr::ScalarUDFImpl for Nullary {
            fn name(&self) -> &str {
                "nullary"
            }
            fn signature(&self) -> &Signature {
                &self.0
            }
            fn return_type(
                &self,
                _: &[arrow::datatypes::DataType],
            ) -> Result<arrow::datatypes::DataType> {
                Ok(arrow::datatypes::DataType::UInt32)
            }
            fn invoke_with_args(
                &self,
                _: datafusion_expr::ScalarFunctionArgs,
            ) -> Result<datafusion_expr::ColumnarValue> {
                unreachable!()
            }
            fn placement(&self, _: &[ExpressionPlacement]) -> ExpressionPlacement {
                ExpressionPlacement::MoveTowardsLeafNodes
            }
        }
        let nullary = || {
            ScalarUDF::new_from_impl(Nullary(Signature::nullary(Volatility::Volatile)))
                .call(vec![])
        };

        // Computed column and window: one scan
        let window = datafusion_functions_window::row_number::row_number();
        let plan = computed_column()?
            .window(vec![window])?
            .sort(vec![col("x").sort(true, false)])?
            .project(vec![nullary(), col("x"), col("row_number() ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING")])?
            .build()?;
        insta::assert_snapshot!(format!("{}", optimize_twice(plan)?), @"
        Projection: __datafusion_extracted_1 AS nullary(), x, row_number() ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
          Sort: x ASC NULLS LAST
            WindowAggr: windowExpr=[[row_number() ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
              Projection: test.a + UInt32(1) AS x, nullary() AS __datafusion_extracted_1
                TableScan: test projection=[a]
        ");

        // A union has one scan per branch
        let plan = computed_column()?
            .union(computed_column()?.build()?)?
            .project(vec![nullary()])?
            .build()?;
        insta::assert_snapshot!(format!("{}", optimize_twice(plan)?), @"
        Projection: __datafusion_extracted_1 AS nullary()
          Union
            Projection: nullary() AS __datafusion_extracted_1
              TableScan: test projection=[]
            Projection: nullary() AS __datafusion_extracted_1
              TableScan: test projection=[]
        ");

        // A branch without a scan, and a join: no extraction
        let agg = computed_column()?
            .aggregate(vec![col("x"), col("b")], Vec::<Expr>::new())?
            .build()?;
        let leaf = ScalarUDF::new_from_impl(
            PlacementTestUDF::new()
                .with_placement(ExpressionPlacement::MoveTowardsLeafNodes),
        );
        for input in [
            computed_column()?.union(agg.clone())?,
            LogicalPlanBuilder::from(agg).sort(vec![col("x").sort(true, false)])?,
            computed_column()?.cross_join(
                LogicalPlanBuilder::from(test_table_scan()?)
                    .alias("r")?
                    .build()?,
            )?,
        ] {
            let plan = input.project(vec![leaf.call(vec![nullary()])])?.build()?;
            let res =
                ScanExpressionPushdown::new().rewrite(plan, &OptimizerContext::new())?;
            assert!(!res.transformed, "{}", res.data);
        }
        Ok(())
    }

    #[test]
    fn extracts_in_every_branch_of_mixed_union_all() -> Result<()> {
        // Branch 1 passes through a scan column `a`; branch 2 computes `a + 1 AS a`.
        let b1 = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![col("a")])?
            .build()?;
        let b2 = LogicalPlanBuilder::from(test_table_scan()?)
            .project(vec![(col("a") + lit(1u32)).alias("a")])?
            .build()?;
        let plan = LogicalPlanBuilder::from(b1)
            .union(b2)?
            .alias("u")?
            .project(vec![leaf_udf_expr(col("u.a"))])?
            .build()?;

        let optimized = optimize(plan)?;
        insta::assert_snapshot!(
            format!("{optimized}"),
            @"
        Projection: u.__datafusion_extracted_1 AS leaf_udf(u.a)
          SubqueryAlias: u
            Union
              Projection: leaf_udf(test.a) AS __datafusion_extracted_1
                TableScan: test projection=[a]
              Projection: leaf_udf(test.a + UInt32(1)) AS __datafusion_extracted_1
                TableScan: test projection=[a]
        "
        );
        Ok(())
    }
}
