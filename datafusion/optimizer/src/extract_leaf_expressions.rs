// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Deprecated compatibility wrappers for legacy leaf-expression pushdown rules.
//!
//! Use [`ScanExpressionPushdown`] instead.

use datafusion_common::Result;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::LogicalPlan;

use crate::optimizer::{ApplyOrder, OptimizerConfig, OptimizerPhase, OptimizerRule};
use crate::scan_expression_pushdown::ScanExpressionPushdown;

/// Deprecated compatibility wrapper around [`ScanExpressionPushdown`].
#[deprecated(since = "57.0.0", note = "Use ScanExpressionPushdown instead")]
#[derive(Default, Debug)]
pub struct ExtractLeafExpressions {}

#[expect(deprecated)]
impl ExtractLeafExpressions {
    /// Create a new [`ExtractLeafExpressions`].
    pub fn new() -> Self {
        Self {}
    }
}

#[expect(deprecated)]
impl OptimizerRule for ExtractLeafExpressions {
    fn name(&self) -> &str {
        "scan_expression_pushdown"
    }

    fn phase(&self) -> OptimizerPhase {
        ScanExpressionPushdown::new().phase()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        ScanExpressionPushdown::new().apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        ScanExpressionPushdown::new().rewrite(plan, config)
    }
}

/// Deprecated no-op compatibility rule.
///
/// [`ScanExpressionPushdown`] performs extraction and scan placement in a
/// single pass, so this rule is a no-op.
#[deprecated(since = "57.0.0", note = "Use ScanExpressionPushdown instead")]
#[derive(Default, Debug)]
pub struct PushDownLeafProjections {}

#[expect(deprecated)]
impl PushDownLeafProjections {
    /// Create a new [`PushDownLeafProjections`].
    pub fn new() -> Self {
        Self {}
    }
}

#[expect(deprecated)]
impl OptimizerRule for PushDownLeafProjections {
    fn name(&self) -> &str {
        "push_down_leaf_projections"
    }

    fn phase(&self) -> OptimizerPhase {
        OptimizerPhase::Finalize
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        Ok(Transformed::no(plan))
    }
}

#[cfg(test)]
#[expect(deprecated)]
mod tests {
    use super::*;
    use crate::OptimizerContext;
    use crate::test::test_table_scan;
    use crate::test::udfs::get_field_like;
    use datafusion_expr::{LogicalPlanBuilder, col};

    #[test]
    fn deprecated_wrappers_delegate_and_noop() -> Result<()> {
        let plan = LogicalPlanBuilder::from(test_table_scan()?)
            .filter(col("b").gt(datafusion_expr::lit(1u32)))?
            .project(vec![get_field_like(col("a"), "x")])?
            .build()?;

        let config = OptimizerContext::new();
        let extract = ExtractLeafExpressions::new();
        assert_eq!(extract.name(), "scan_expression_pushdown");
        assert_eq!(extract.phase(), OptimizerPhase::Finalize);
        assert_eq!(extract.apply_order(), None);

        let extracted = extract.rewrite(plan, &config)?;
        assert!(extracted.transformed);

        let pushdown = PushDownLeafProjections::new();
        assert_eq!(pushdown.name(), "push_down_leaf_projections");
        assert_eq!(pushdown.phase(), OptimizerPhase::Finalize);
        assert_eq!(pushdown.apply_order(), None);
        let noop = pushdown.rewrite(extracted.data, &config)?;
        assert!(!noop.transformed);
        Ok(())
    }
}
