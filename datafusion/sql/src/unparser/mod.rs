// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`Unparser`] for converting `Expr` to SQL text

pub mod ast;
mod cte;
mod expr;
mod plan;
mod rewrite;
mod scope;
mod utils;

use self::dialect::{DefaultDialect, Dialect};
use crate::unparser::extension_unparser::UserDefinedLogicalNodeUnparser;
use datafusion_expr::MaterializedCteId;
use datafusion_expr::expr::SqlAggregateBinding;
pub use expr::expr_to_sql;
pub use plan::plan_to_sql;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
pub mod dialect;
pub mod extension_unparser;

/// Convert a DataFusion [`Expr`] to [`sqlparser::ast::Expr`]
///
/// See [`expr_to_sql`] for background. `Unparser` allows greater control of
/// the conversion, but with a more complicated API.
///
/// To get more human-readable output, see [`Self::with_pretty`]
///
/// # Example
/// ```
/// use datafusion_expr::{col, lit};
/// use datafusion_sql::unparser::Unparser;
/// let expr = col("a").gt(lit(4)); // form an expression `a > 4`
/// let unparser = Unparser::default();
/// let sql = unparser.expr_to_sql(&expr).unwrap();// convert to AST
/// // use the Display impl to convert to SQL text
/// assert_eq!(sql.to_string(), "(a > 4)");
/// // now convert to pretty sql
/// let unparser = unparser.with_pretty(true);
/// let sql = unparser.expr_to_sql(&expr).unwrap();
/// assert_eq!(sql.to_string(), "a > 4"); // note lack of parenthesis
/// ```
///
/// [`Expr`]: datafusion_expr::Expr
pub struct Unparser<'a> {
    dialect: &'a dyn Dialect,
    pretty: bool,
    explicit_joins: bool,
    extension_unparsers: Vec<Arc<dyn UserDefinedLogicalNodeUnparser>>,
    names: Option<Arc<scope::PlanNames>>,
    ctes: HashSet<MaterializedCteId>,
    work_table: Option<Arc<cte::WorkTableBinding>>,
    inputs: scope::SelectInputs,
    outer_inputs: Vec<scope::SelectInputs>,
    next_alias: usize,
    positional_output: bool,
    outer_aggregates: Option<Arc<HashMap<usize, SqlAggregateBinding>>>,
}

impl<'a> Unparser<'a> {
    pub fn new(dialect: &'a dyn Dialect) -> Self {
        Self {
            dialect,
            pretty: false,
            explicit_joins: false,
            extension_unparsers: vec![],
            outer_aggregates: None,
            names: None,
            ctes: HashSet::new(),
            work_table: None,
            inputs: scope::SelectInputs::default(),
            outer_inputs: vec![],
            next_alias: 0,
            positional_output: false,
        }
    }

    fn correlated_query(&self) -> Self {
        let mut nested = self.same_query();
        nested.outer_inputs.push(std::mem::take(&mut nested.inputs));
        nested
    }

    fn same_query(&self) -> Self {
        Self {
            dialect: self.dialect,
            pretty: self.pretty,
            explicit_joins: self.explicit_joins,
            extension_unparsers: self.extension_unparsers.clone(),
            outer_aggregates: self.outer_aggregates.clone(),
            names: self.names.clone(),
            ctes: self.ctes.clone(),
            work_table: self.work_table.clone(),
            inputs: self.inputs.clone(),
            outer_inputs: self.outer_inputs.clone(),
            next_alias: self.next_alias,
            positional_output: self.positional_output,
        }
    }

    /// Create pretty SQL output, better suited for human consumption
    ///
    /// See example on the struct level documentation
    ///
    /// # Pretty Output
    ///
    /// By default, `Unparser` generates SQL text that will parse back to the
    /// same parsed [`Expr`], which is useful for creating machine readable
    /// expressions to send to other systems. However, the resulting expressions are
    /// not always nice to read for humans.
    ///
    /// For example
    ///
    /// ```sql
    /// ((a + 4) > 5)
    /// ```
    ///
    /// This method removes parenthesis using to the precedence rules of
    /// DataFusion. If the output is reparsed, the resulting [`Expr`] produces
    /// same value as the original in DataFusion, but with a potentially
    /// different order of operations.
    ///
    /// Note that this setting may create invalid SQL for other SQL query
    /// engines with different precedence rules
    ///
    /// # Example
    /// ```
    /// use datafusion_expr::{col, lit};
    /// use datafusion_sql::unparser::Unparser;
    /// let expr = col("a").gt(lit(4)).and(col("b").lt(lit(5))); // form an expression `a > 4 AND b < 5`
    /// let unparser = Unparser::default().with_pretty(true);
    /// let sql = unparser.expr_to_sql(&expr).unwrap();
    /// assert_eq!(sql.to_string(), "a > 4 AND b < 5"); // note lack of parenthesis
    /// ```
    ///
    /// [`Expr`]: datafusion_expr::Expr
    pub fn with_pretty(mut self, pretty: bool) -> Self {
        self.pretty = pretty;
        self
    }

    /// Write ordinary semi and anti joins as explicit SQL joins.
    ///
    /// The default uses subqueries such as `EXISTS` for portability. Enable
    /// this option to inspect a decorrelated [logical plan](datafusion_expr::LogicalPlan)
    /// or to target an engine that supports explicit `SEMI JOIN` and
    /// `ANTI JOIN` on either side. A subquery in the plan stays a subquery.
    /// Mark joins and null-aware joins still use predicates because a plain
    /// semi or anti join would lose the mark column or SQL's unknown result.
    ///
    /// ```
    /// use datafusion_expr::{JoinType, LogicalPlanBuilder, col, lit};
    /// use datafusion_sql::unparser::Unparser;
    /// # fn main() -> datafusion_common::Result<()> {
    /// let students = LogicalPlanBuilder::values(vec![vec![lit(1)]])?.alias("s")?;
    /// let exams = LogicalPlanBuilder::values(vec![vec![lit(1)]])?.alias("e")?;
    /// let plan = students
    ///     .join_on(exams.build()?, JoinType::LeftSemi, [col("s.column1").eq(col("e.column1"))])?
    ///     .build()?;
    /// let sql = Unparser::default().with_explicit_joins(true).plan_to_sql(&plan)?;
    /// assert!(sql.to_string().contains("LEFT SEMI JOIN"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_explicit_joins(mut self, explicit: bool) -> Self {
        self.explicit_joins = explicit;
        self
    }

    /// Add a custom unparser for user defined logical nodes
    ///
    /// DataFusion allows user to define custom logical nodes. This method allows to add custom child unparsers for these nodes.
    /// Implementation of [`UserDefinedLogicalNodeUnparser`] can be added to the root unparser to handle custom logical nodes.
    ///
    /// The child unparsers are called iteratively.
    /// There are two methods in [`Unparser`] will be called:
    /// - `extension_to_statement`: This method is called when the custom logical node is a custom statement.
    ///   If multiple child unparsers return a non-None value, the last unparsing result will be returned.
    /// - `extension_to_sql`: This method is called when the custom logical node is part of a statement.
    ///   If multiple child unparsers are registered for the same custom logical node, all of them will be called in order.
    pub fn with_extension_unparsers(
        mut self,
        extension_unparsers: Vec<Arc<dyn UserDefinedLogicalNodeUnparser>>,
    ) -> Self {
        self.extension_unparsers = extension_unparsers;
        self
    }
}

impl Default for Unparser<'_> {
    fn default() -> Self {
        Self::new(&DefaultDialect {})
    }
}
