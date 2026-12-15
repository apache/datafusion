// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`ApplyFunctionRewrites`] to replace `Expr`s with function calls (e.g `||` to array_concat`)

use super::AnalyzerRule;
use datafusion_common::Result;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode};

use crate::utils::{NamePreserver, expression_input_schema, map_expressions_with_scope};
use datafusion_expr::LogicalPlan;
use datafusion_expr::expr_rewriter::FunctionRewrite;
use std::sync::Arc;

/// Analyzer rule that invokes [`FunctionRewrite`]s on expressions
#[derive(Default, Debug)]
pub struct ApplyFunctionRewrites {
    /// Expr --> Function writes to apply
    function_rewrites: Vec<Arc<dyn FunctionRewrite + Send + Sync>>,
}

impl ApplyFunctionRewrites {
    pub fn new(function_rewrites: Vec<Arc<dyn FunctionRewrite + Send + Sync>>) -> Self {
        Self { function_rewrites }
    }

    /// Rewrite a single plan, and all its expressions using the provided rewriters
    fn rewrite_plan(
        &self,
        plan: LogicalPlan,
        options: &ConfigOptions,
    ) -> Result<Transformed<LogicalPlan>> {
        let schema = expression_input_schema(&plan)?;
        let name_preserver = NamePreserver::new(&plan);

        map_expressions_with_scope(plan, &schema, Arc::clone, |expr, schema| {
            let original_name = name_preserver.save(&expr);

            // recursively transform the expression, applying the rewrites at each step
            let transformed_expr = expr.transform_up(|expr| {
                let mut result = Transformed::no(expr);
                for rewriter in self.function_rewrites.iter() {
                    result = result
                        .transform_data(|expr| rewriter.rewrite(expr, schema, options))?;
                }
                Ok(result)
            })?;

            Ok(transformed_expr.update_data(|expr| original_name.restore(expr)))
        })
    }
}

impl AnalyzerRule for ApplyFunctionRewrites {
    fn name(&self) -> &str {
        "apply_function_rewrites"
    }

    fn analyze(&self, plan: LogicalPlan, options: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| self.rewrite_plan(plan, options))
            .map(|res| res.data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{DFSchema, TableReference};
    use datafusion_expr::logical_plan::{InvariantLevel, table_scan};
    use datafusion_expr::table_function_expansion::{
        TableFunctionExpansion, TableFunctionKind,
    };
    use datafusion_expr::{Expr, col};
    use std::sync::Mutex;

    #[derive(Debug, Default)]
    struct ReadColumns(Mutex<Vec<(String, Vec<bool>)>>);

    impl FunctionRewrite for ReadColumns {
        fn name(&self) -> &str {
            "read_columns"
        }

        fn rewrite(
            &self,
            expr: Expr,
            schema: &DFSchema,
            _: &ConfigOptions,
        ) -> Result<Transformed<Expr>> {
            if let Expr::Column(column) = &expr {
                schema.index_of_column(column)?;
                let nullable = schema
                    .fields()
                    .iter()
                    .map(|field| field.is_nullable())
                    .collect();
                self.0.lock().unwrap().push((column.to_string(), nullable));
            }
            Ok(Transformed::no(expr))
        }
    }

    #[test]
    fn expansion_scopes_survive_rebuild() -> Result<()> {
        let source = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let input = table_scan(Some("o"), &source, None)?.build()?;
        let fields = [("o", "n"), ("g", "v"), ("g", "pos")]
            .into_iter()
            .map(|(q, name)| {
                (
                    Some(TableReference::bare(q)),
                    Arc::new(Field::new(name, DataType::Int64, true)),
                )
            })
            .collect();
        let schema = Arc::new(DFSchema::new_with_metadata(
            fields,
            source.metadata().clone(),
        )?);
        let expansion = TableFunctionExpansion::try_from_encoded(
            TableFunctionKind::Range,
            Arc::new(input.clone()),
            vec![col("o.n")],
            (true, true),
            Some(col("g.v").lt(col("g.pos"))),
            schema,
        )?;
        let mut exprs = expansion.expressions();
        let rebuilt = expansion.with_new_exprs(exprs.clone(), vec![input.clone()])?;
        let columns = Arc::new(ReadColumns::default());
        let rules = ApplyFunctionRewrites::new(vec![Arc::<ReadColumns>::clone(&columns)]);
        assert_eq!(
            rules.analyze(rebuilt, &ConfigOptions::default())?,
            expansion
        );
        assert_eq!(
            *columns.0.lock().unwrap(),
            vec![
                ("o.n".to_owned(), vec![true]),
                ("g.v".to_owned(), vec![true, false, false]),
                ("g.pos".to_owned(), vec![true, false, false]),
            ]
        );
        exprs[0] = col("g.v").is_null();
        let invalid = expansion.with_new_exprs(exprs, vec![input])?;
        let err = invalid
            .check_invariants(InvariantLevel::Executable)
            .unwrap_err();
        assert!(err.to_string().contains("g.v"), "{err}");
        Ok(())
    }
}
