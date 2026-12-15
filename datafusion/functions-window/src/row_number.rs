// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `row_number` window function implementation

#[doc(inline)]
pub use datafusion_expr::row_number::{RowNumber, row_number_udwf};

create_udwf_expr!(
    RowNumber,
    row_number,
    row_number_udwf,
    "Returns a unique row number for each row in window partition beginning at 1."
);

#[cfg(test)]
mod tests {

    use datafusion_common::Result;
    use datafusion_common::arrow::array::{Array, ArrayRef, BooleanArray};
    use datafusion_common::cast::as_uint64_array;
    use datafusion_expr::WindowUDFImpl;
    use datafusion_functions_window_common::partition::PartitionEvaluatorArgs;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn row_number_all_null() -> Result<()> {
        let values: ArrayRef = Arc::new(BooleanArray::from(vec![
            None, None, None, None, None, None, None, None,
        ]));
        let num_rows = values.len();

        let actual = RowNumber::default()
            .partition_evaluator(PartitionEvaluatorArgs::default())?
            .evaluate_all(&[values], num_rows)?;
        let actual = as_uint64_array(&actual)?;

        assert_eq!(vec![1, 2, 3, 4, 5, 6, 7, 8], *actual.values());
        Ok(())
    }

    #[test]
    fn row_number_all_values() -> Result<()> {
        let values: ArrayRef = Arc::new(BooleanArray::from(vec![
            true, false, true, false, false, true, false, true,
        ]));
        let num_rows = values.len();

        let actual = RowNumber::default()
            .partition_evaluator(PartitionEvaluatorArgs::default())?
            .evaluate_all(&[values], num_rows)?;
        let actual = as_uint64_array(&actual)?;

        assert_eq!(vec![1, 2, 3, 4, 5, 6, 7, 8], *actual.values());
        Ok(())
    }
}
