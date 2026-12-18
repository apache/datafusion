// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! SQL Unparser Roundtrip Integration Tests
//!
//! This module tests the [`Unparser`] by running queries through a complete roundtrip:
//! the original SQL is parsed into a logical plan, unparsed back to SQL, then that
//! generated SQL is parsed and executed. The results are compared to verify semantic
//! equivalence.
//!
//! ## Test Strategy
//!
//! Uses real-world benchmark queries (TPC-H and Clickbench) to validate that:
//! 1. The unparser produces syntactically valid SQL
//! 2. The unparsed SQL is semantically equivalent (produces identical results)
//!
//! ## Query Suites
//!
//! - **TPC-H**: Standard decision-support benchmark with 22 complex analytical queries
//! - **Clickbench**: Web analytics benchmark with 43 queries against a denormalized schema
//!
//! [`Unparser`]: datafusion_sql::unparser::Unparser

use std::fs::ReadDir;
use std::future::Future;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Result;
use datafusion::dataframe::DataFrame;
use datafusion::datasource::empty::EmptyTable;
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::optimizer::{
    OptimizerRule, single_distinct_to_groupby::SingleDistinctToGroupBy,
};
use datafusion::prelude::{ParquetReadOptions, SessionContext, lit};
use datafusion_catalog::memory::MemorySchemaProvider;
use datafusion_catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider};
use datafusion_common::Column;
use datafusion_expr::Expr;
use datafusion_sql::unparser::dialect::{
    BigQueryDialect, DefaultDialect, DuckDBDialect, MySqlDialect, PostgreSqlDialect,
};
use datafusion_sql::unparser::{Unparser, plan_to_sql};
use itertools::Itertools;
use recursive::{set_minimum_stack_size, set_stack_allocation_size};

/// Paths to benchmark query files (supports running from repo root or different working directories).
const BENCHMARK_PATHS: &[&str] = &["../../benchmarks/", "./benchmarks/"];

/// Reads all `.sql` files from a directory and converts them to test queries.
///
/// Skips files that:
/// - Are not regular files
/// - Don't have a `.sql` extension
/// - Contain multiple SQL statements (indicated by `;\n`)
///
/// Multi-statement files are skipped because the unparser doesn't support
/// DML statements like `CREATE VIEW` that appear in multi-statement Clickbench queries.
fn iterate_queries(dir: ReadDir) -> Vec<TestQuery> {
    let mut queries = vec![];
    for entry in dir.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let path = entry.path();
        let Some(ext) = path.extension() else {
            continue;
        };
        if ext != "sql" {
            continue;
        }
        let name = path.file_stem().unwrap().to_string_lossy().to_string();
        if let Ok(mut contents) = std::fs::read_to_string(entry.path()) {
            // If the query contains ;\n it has DML statements like CREATE VIEW which the unparser doesn't support; skip it
            contents = contents.trim().to_string();
            if contents.contains(";\n") {
                println!("Skipping query with multiple statements: {name}");
                continue;
            }
            queries.push(TestQuery {
                sql: contents,
                name,
            });
        }
    }
    queries
}

/// A SQL query loaded from a benchmark file for roundtrip testing.
///
/// Each query is identified by its filename (without extension) and contains
/// the full SQL text to be tested.
struct TestQuery {
    /// The SQL query text to test.
    sql: String,
    /// The query identifier (typically the filename without .sql extension).
    name: String,
}

/// Collect SQL for Clickbench queries.
fn clickbench_queries() -> Vec<TestQuery> {
    let mut queries = vec![];
    for path in BENCHMARK_PATHS {
        let dir = format!("{path}queries/clickbench/queries/");
        println!("Reading Clickbench queries from {dir}");
        if let Ok(dir) = std::fs::read_dir(dir) {
            let read = iterate_queries(dir);
            println!("Found {} Clickbench queries", read.len());
            queries.extend(read);
        }
    }
    queries.sort_unstable_by_key(|q| {
        q.name
            .split('q')
            .next_back()
            .and_then(|num| num.parse::<u32>().ok())
    });
    queries
}

/// Collect SQL for TPC-H queries.
fn tpch_queries() -> Vec<TestQuery> {
    let mut queries = vec![];
    for path in BENCHMARK_PATHS {
        let dir = format!("{path}queries/");
        println!("Reading TPC-H queries from {dir}");
        if let Ok(dir) = std::fs::read_dir(dir) {
            let read = iterate_queries(dir);
            queries.extend(read);
        }
    }
    println!("Total TPC-H queries found: {}", queries.len());
    queries.sort_unstable_by_key(|q| q.name.clone());
    queries
}

/// Create a new SessionContext for testing that has all Clickbench tables registered.
///
/// Registers the raw Parquet as `hits_raw`, then creates a `hits` view that
/// casts `EventDate` from UInt16 (day-offset) to DATE. This mirrors the
/// approach used by the benchmark runner in `benchmarks/src/clickbench.rs`.
async fn clickbench_test_context() -> Result<SessionContext> {
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "hits_raw",
        "tests/data/clickbench_hits_10.parquet",
        ParquetReadOptions::default(),
    )
    .await?;
    ctx.sql(
        r#"CREATE VIEW hits AS
           SELECT * EXCEPT ("EventDate"),
                  CAST(CAST("EventDate" AS INTEGER) AS DATE) AS "EventDate"
           FROM hits_raw"#,
    )
    .await?;
    // Sanity check we found the table by querying its schema
    let df = ctx.sql("SELECT * FROM hits LIMIT 1").await?;
    assert!(
        !df.schema().fields().is_empty(),
        "Clickbench 'hits' table not registered correctly"
    );
    Ok(ctx)
}

/// Create a new SessionContext for testing that has all TPC-H tables registered.
async fn tpch_test_context() -> Result<SessionContext> {
    let ctx = SessionContext::new();
    let data_dir = "tests/data/";
    // All tables have the pattern "tpch_<table_name>_small.parquet"
    for table in [
        "customer", "lineitem", "nation", "orders", "part", "partsupp", "region",
        "supplier",
    ] {
        let path = format!("{data_dir}tpch_{table}_small.parquet");
        ctx.register_parquet(table, &path, ParquetReadOptions::default())
            .await?;
        // Sanity check we found the table by querying it's schema, it should not be empty
        // Otherwise if the path is wrong the tests will all fail in confusing ways
        let df = ctx.sql(&format!("SELECT * FROM {table} LIMIT 1")).await?;
        assert!(
            !df.schema().fields().is_empty(),
            "TPC-H '{table}' table not registered correctly"
        );
    }
    Ok(ctx)
}

/// Sorts record batches by all columns for deterministic comparison.
///
/// When comparing query results, we need a canonical ordering so that
/// semantically equivalent results compare as equal. This function sorts
/// by all columns in the schema to achieve that.
async fn sort_batches(
    ctx: &SessionContext,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>> {
    let mut df = ctx.read_batches(batches)?;
    let schema = df.schema().as_arrow().clone();
    let sort_exprs = schema
        .fields()
        .iter()
        // Use Column directly, col() causes the column names to be normalized to lowercase
        .map(|f| {
            Expr::Column(Column::new_unqualified(f.name().to_string())).sort(true, false)
        })
        .collect_vec();
    if !sort_exprs.is_empty() {
        df = df.sort(sort_exprs)?;
    }
    df.collect().await
}

const ISSUE_22961_QUERY: &str = r#"
SELECT * FROM
(
SELECT
        item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        quantity * unit_price AS line_total
    FROM
        "warehouse"."main"."order_items"
) oi
JOIN (
    SELECT
        order_id,
        customer_id,
        order_date,
        lower(STATUS) AS STATUS,
        lower(channel) AS channel,
        coalesce(discount_pct, 0) AS discount_pct,
        coalesce(shipping_cost, 0) AS shipping_cost,
        STATUS IN ('completed', 'shipped') AS is_fulfilled
    FROM
        "warehouse"."main"."orders"
) o USING (order_id)
JOIN (
    SELECT
        p.product_id,
        p.category_id,
        p.sku,
        p.name AS product_name,
        p.price,
        p.cost,
        p.weight_kg,
        p.is_active,
        p.stock_qty,
        round(p.price - p.cost, 2) AS gross_margin,
        round((p.price - p.cost) / nullif(p.price, 0), 4) AS margin_pct,
        c.name AS category_name
    FROM
        "warehouse"."main"."products" p
        LEFT JOIN "warehouse"."main"."categories" c USING (category_id)
) p USING (product_id)
"#;

fn issue_22961_context() -> Result<SessionContext> {
    let ctx = SessionContext::new();

    let schema_provider = Arc::new(MemorySchemaProvider::new());
    schema_provider.register_table(
        "order_items".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("item_id", DataType::Int32, false),
            Field::new("order_id", DataType::Int32, true),
            Field::new("product_id", DataType::Int32, true),
            Field::new("quantity", DataType::Int32, true),
            Field::new("unit_price", DataType::Decimal128(10, 2), true),
        ])))),
    )?;
    schema_provider.register_table(
        "orders".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int32, false),
            Field::new("customer_id", DataType::Int32, true),
            Field::new("order_date", DataType::Date32, true),
            Field::new("status", DataType::Utf8, true),
            Field::new("channel", DataType::Utf8, true),
            Field::new("discount_pct", DataType::Decimal128(5, 2), true),
            Field::new("shipping_cost", DataType::Decimal128(8, 2), true),
        ])))),
    )?;
    schema_provider.register_table(
        "products".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("product_id", DataType::Int32, false),
            Field::new("category_id", DataType::Int32, true),
            Field::new("sku", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
            Field::new("price", DataType::Decimal128(10, 2), true),
            Field::new("cost", DataType::Decimal128(10, 2), true),
            Field::new("weight_kg", DataType::Decimal128(6, 3), true),
            Field::new("is_active", DataType::Boolean, true),
            Field::new("stock_qty", DataType::Int32, true),
        ])))),
    )?;
    schema_provider.register_table(
        "categories".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("category_id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("parent_id", DataType::Int32, true),
            Field::new("display_rank", DataType::Int32, true),
        ])))),
    )?;

    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog.register_schema("main", schema_provider)?;
    ctx.register_catalog("warehouse", catalog);

    Ok(ctx)
}

#[tokio::test]
async fn optimized_duckdb_unparse_preserves_derived_table_scope() -> Result<()> {
    let ctx = issue_22961_context()?;
    let plan = ctx.sql(ISSUE_22961_QUERY).await?.into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert!(!sql.contains(r#""o"."__common_expr_1""#));
    assert!(!sql.contains(r#""o"."__common_expr_2""#));
    assert!(
        sql.contains(
            r#"ON "oi"."order_id" = "o"."order_id" INNER JOIN (SELECT "p"."product_id""#
        ),
        "{sql}\n{}",
        plan.display_indent()
    );

    Ok(())
}

// https://github.com/apache/datafusion/issues/23138
//
// CSE on `coalesce(discount_pct, 0)` factors a shared CAST into an extra inner
// projection, so `SubqueryAlias: o` ends up over two stacked projections. When
// the unparser renders that as nested derived tables it must qualify the
// pass-through `order_id` with a name in scope at each level -- it must not
// rebase it to the outer subquery alias `o`, which is not visible inside the
// inner derived table.
const ISSUE_23138_QUERY: &str = r#"
SELECT * FROM
(
    SELECT order_id FROM "warehouse"."main"."order_items"
) oi
JOIN (
    SELECT order_id, coalesce(discount_pct, 0) AS discount_pct_2
    FROM "warehouse"."main"."orders"
) o USING (order_id)
"#;

#[tokio::test]
async fn optimized_duckdb_unparse_qualifies_nested_passthrough_column() -> Result<()> {
    let ctx = issue_22961_context()?;
    let plan = ctx.sql(ISSUE_23138_QUERY).await?.into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    // The intermediate derived table has no `o` in scope, so the pass-through
    // `order_id` must be unqualified there, not rebased to the subquery alias
    // `o` (which is only the base-table alias one level deeper). The bug emitted
    // `"o"."order_id"` inside that derived table; the fix emits a bare column.
    let expected = concat!(
        r#"SELECT "o"."order_id", "o"."discount_pct_2" "#,
        r#"FROM "warehouse"."main"."order_items" AS "oi" "#,
        r#"INNER JOIN (SELECT "order_id", "#,
        r#"CASE WHEN "__common_expr_1" IS NOT NULL "#,
        r#"THEN "__common_expr_1" ELSE 0.00 END AS "discount_pct_2" "#,
        r#"FROM (SELECT CAST("o"."discount_pct" AS DECIMAL(22,2)) "#,
        r#"AS "__common_expr_1", "o"."order_id" "#,
        r#"FROM "warehouse"."main"."orders" AS "o")) AS "o" "#,
        r#"ON "oi"."order_id" = "o"."order_id""#,
    );
    assert_eq!(sql, expected);

    assert!(
        sql.contains(r#"(SELECT "order_id", CASE WHEN"#),
        "pass-through order_id should be unqualified in derived table: {sql}"
    );
    assert!(
        !sql.contains(r#"(SELECT "o"."order_id", CASE WHEN"#),
        "derived table must not reference out-of-scope alias o: {sql}"
    );

    Ok(())
}

// https://github.com/apache/datafusion/issues/23317
//
// `SingleDistinctToGroupBy` rewrites single DISTINCT aggregates into a
// two-phase aggregate plan. The inner Aggregate defines intermediate fields
// such as `group_alias_0`, `alias1`, and `alias2`. The unparser must preserve
// that inner Aggregate as a derived table before the outer Aggregate
// references those fields.
//
// Without `SingleDistinctToGroupBy`, the Aggregate still sits over an unnamed
// derived Projection. In that SQL scope, base table aliases `cs` and `c` are no
// longer visible, so aggregate expressions must refer to the derived table's
// output columns unqualified.
const ISSUE_23317_QUERY: &str = r#"
WITH cohort AS (
    SELECT
        signup_year,
        sum(customers) AS customers,
        sum(revenue) AS revenue
    FROM
        (
            SELECT
                date_part('year', c.signup_date) AS signup_year,
                count(DISTINCT cs.customer_id) AS customers,
                round(sum(cs.total_revenue), 2) AS revenue
            FROM
                "warehouse"."main"."sales" cs
                JOIN "warehouse"."main"."customers" c USING (customer_id)
            GROUP BY
                1
        )
    GROUP BY
        signup_year
)
SELECT
    *
FROM
    cohort
"#;

const ISSUE_23317_HAVING_QUERY: &str = r#"
SELECT
    date_part('year', c.signup_date) AS signup_year,
    count(DISTINCT cs.customer_id) AS customers
FROM
    "warehouse"."main"."sales" cs
    JOIN "warehouse"."main"."customers" c USING (customer_id)
GROUP BY
    1
HAVING
    count(DISTINCT cs.customer_id) > 0
"#;

const ISSUE_23317_QUALIFY_QUERY: &str = r#"
SELECT
    date_part('year', c.signup_date) AS signup_year,
    count(DISTINCT cs.customer_id) AS customers,
    row_number() OVER (ORDER BY date_part('year', c.signup_date)) AS rn
FROM
    "warehouse"."main"."sales" cs
    JOIN "warehouse"."main"."customers" c USING (customer_id)
GROUP BY
    1
QUALIFY
    rn = 1 AND count(DISTINCT cs.customer_id) > 0
"#;

// https://github.com/apache/datafusion/issues/23668
//
// Extends the #23317 aggregate-scope fix to the window and ORDER BY clauses.
// Reuses issue_23317_context() (same derived-projection shape).

// Window sorting by an aggregate, over a derived-projection input. Already
// correct today; this locks the OVER clause against keeping the out-of-scope
// `cs` qualifier across the refactor.
const ISSUE_23668_WINDOW_QUERY: &str = r#"
SELECT
    date_part('year', c.signup_date) AS signup_year,
    count(DISTINCT cs.customer_id) AS customers,
    row_number() OVER (ORDER BY count(DISTINCT cs.customer_id) DESC) AS rn
FROM
    "warehouse"."main"."sales" cs
    JOIN "warehouse"."main"."customers" c USING (customer_id)
GROUP BY
    1
"#;

// ORDER BY an aggregate that is NOT selected, so it can't use a select alias
// and is unprojected through the Aggregate. It must be normalized like the
// SELECT list, not keep the out-of-scope `cs` qualifier.
const ISSUE_23668_ORDER_BY_QUERY: &str = r#"
SELECT
    date_part('year', c.signup_date) AS signup_year,
    count(DISTINCT cs.customer_id) AS customers
FROM
    "warehouse"."main"."sales" cs
    JOIN "warehouse"."main"."customers" c USING (customer_id)
GROUP BY
    1
ORDER BY
    round(sum(cs.total_revenue), 2) DESC
"#;

// ORDER BY a selected aggregate keeps a top-level Sort (the direct `Sort` arm,
// vs the projection-absorbed one above). It resolves to the select alias, so
// this covers routing only -- the normalization in that arm isn't reachable
// from SQL (an unselected aggregate takes the absorbed path above instead).
const ISSUE_23668_TOP_LEVEL_SORT_QUERY: &str = r#"
SELECT
    date_part('year', c.signup_date) AS signup_year,
    count(DISTINCT cs.customer_id) AS customers
FROM
    "warehouse"."main"."sales" cs
    JOIN "warehouse"."main"."customers" c USING (customer_id)
GROUP BY
    1
ORDER BY
    customers DESC
"#;

fn issue_23317_context() -> Result<SessionContext> {
    let ctx = SessionContext::new();

    let schema_provider = Arc::new(MemorySchemaProvider::new());
    schema_provider.register_table(
        "customers".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Int32, false),
            Field::new("signup_date", DataType::Date32, true),
        ])))),
    )?;
    schema_provider.register_table(
        "sales".to_string(),
        Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Int32, false),
            Field::new("total_revenue", DataType::Decimal128(12, 2), true),
        ])))),
    )?;

    let catalog = Arc::new(MemoryCatalogProvider::new());
    catalog.register_schema("main", schema_provider)?;
    ctx.register_catalog("warehouse", catalog);

    Ok(ctx)
}

async fn assert_issue_23317_unparsed_sql_plans(
    ctx: &SessionContext,
    sql: &str,
) -> Result<()> {
    ctx.sql(sql).await?.into_optimized_plan()?;
    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_preserves_nested_aggregate_scope() -> Result<()> {
    let ctx = issue_23317_context()?;
    let plan = ctx.sql(ISSUE_23317_QUERY).await?.into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(concat!(
            r#"FROM (SELECT date_part('year', "signup_date") AS "group_alias_0", "#,
            r#""customer_id" AS "alias1", "#,
            r#"sum("total_revenue") AS "alias2" "#
        )),
        "inner aggregate should define the aliases before the outer aggregate uses them: {sql}",
    );
    assert!(
        !sql.contains(r#"date_part('year', "c"."signup_date") AS "group_alias_0""#),
        "inner aggregate must not reference out-of-scope alias c: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_unqualifies_aggregate_input_projection() -> Result<()> {
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx.sql(ISSUE_23317_QUERY).await?.into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(
            r#"SELECT date_part('year', "signup_date") AS "signup_year", count(DISTINCT "customer_id") AS "customers", round(sum("total_revenue"), 2) AS "revenue" FROM ("#
        ),
        "aggregate expressions should resolve against the derived projection output: {sql}",
    );
    assert!(
        !sql.contains(r#"date_part('year', "c"."signup_date") AS "signup_year""#),
        "derived aggregate must not reference out-of-scope alias c: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_having_unqualifies_agg_input() -> Result<()> {
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx
        .sql(ISSUE_23317_HAVING_QUERY)
        .await?
        .into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(r#"HAVING (count(DISTINCT "customer_id") > 0)"#),
        "HAVING aggregate should resolve against the derived projection output: {sql}",
    );
    assert!(
        !sql.contains(r#"count(DISTINCT "cs"."customer_id")"#),
        "HAVING must not reference out-of-scope alias cs: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_qualify_unqualifies_agg_input() -> Result<()> {
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx
        .sql(ISSUE_23317_QUALIFY_QUERY)
        .await?
        .into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains("QUALIFY"),
        "expected QUALIFY clause in unparsed SQL: {sql}",
    );
    assert!(
        sql.contains(r#"count(DISTINCT "customer_id") > 0"#),
        "QUALIFY aggregate should resolve against the derived projection output: {sql}",
    );
    assert!(
        !sql.contains(r#"count(DISTINCT "cs"."customer_id")"#),
        "QUALIFY must not reference out-of-scope alias cs: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_window_over_agg_unqualifies_input() -> Result<()> {
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx
        .sql(ISSUE_23668_WINDOW_QUERY)
        .await?
        .into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(r#"OVER (ORDER BY count(DISTINCT "customer_id")"#),
        "window ORDER BY aggregate should resolve against the derived projection output: {sql}",
    );
    assert!(
        !sql.contains(r#"count(DISTINCT "cs"."customer_id")"#),
        "window OVER clause must not reference out-of-scope alias cs: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_order_by_unqualifies_agg_input() -> Result<()> {
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx
        .sql(ISSUE_23668_ORDER_BY_QUERY)
        .await?
        .into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(r#"ORDER BY round(sum("total_revenue"), 2)"#),
        "ORDER BY aggregate should resolve against the derived projection output: {sql}",
    );
    assert!(
        !sql.contains(r#"sum("cs"."total_revenue")"#),
        "ORDER BY must not reference out-of-scope alias cs: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_duckdb_unparse_top_level_sort_over_agg_uses_select_alias() -> Result<()>
{
    let ctx = issue_23317_context()?;
    assert!(ctx.remove_optimizer_rule(SingleDistinctToGroupBy::new().name()));

    let plan = ctx
        .sql(ISSUE_23668_TOP_LEVEL_SORT_QUERY)
        .await?
        .into_optimized_plan()?;
    let dialect = DuckDBDialect::new();
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();

    assert_issue_23317_unparsed_sql_plans(&ctx, &sql).await?;

    assert!(
        sql.contains(r#"ORDER BY "customers""#),
        "top-level ORDER BY should resolve to the select alias: {sql}",
    );
    assert!(
        !sql.contains(r#""cs"."customer_id") AS "customers""#),
        "aggregate output must not reference out-of-scope alias cs: {sql}",
    );

    Ok(())
}

#[tokio::test]
async fn optimized_filter_with_subquery_alias() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("create table t (a int)").await?.collect().await?;
    let df = ctx
        .sql(
            "
            select *
            from (
                select a
                from t
            ) t2
            where a = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT t.a FROM t WHERE (t.a = 1)) AS t2"
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_scalar_joins_without_from() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql(
        "SET datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery = false",
    )
    .await?;
    let query = "SELECT (SELECT count(*) FROM generate_series(1, 2)) AS deux,
                        (SELECT count(*) FROM generate_series(1, 4)) AS quatre";
    let expected = [
        "+------+--------+",
        "| deux | quatre |",
        "+------+--------+",
        "| 2    | 4      |",
        "+------+--------+",
    ];
    for limit in ["", " LIMIT 1"] {
        let plan = ctx
            .sql(&format!("{query}{limit}"))
            .await?
            .into_optimized_plan()?;
        for unparser in [Unparser::default(), Unparser::new(&PostgreSqlDialect {})] {
            let sql = unparser.plan_to_sql(&plan)?.to_string();
            let frame = ctx.sql(&sql).await?;
            assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
            datafusion::assert_batches_eq!(expected, &frame.collect().await?);
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_scalar_join_field_names() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql(
        "SET datafusion.optimizer.enable_physical_uncorrelated_scalar_subquery = false",
    )
    .await?;
    let plan = ctx
        .sql("SELECT (SELECT sum(1) FROM (VALUES (2), (3), (3)) x(k) WHERE k > 2) AS a,
                     (SELECT count(*) FROM generate_series(1, 4) AS v(k) WHERE k > 0) AS b")
        .await?
        .into_optimized_plan()?;
    for unparser in [
        Unparser::new(&DuckDBDialect::new()),
        Unparser::new(&PostgreSqlDialect {}),
    ] {
        let sql = unparser.plan_to_sql(&plan)?.to_string();
        // DataFusion would accept its implicit names even if another engine
        // inferred different names for the same SQL.
        for columns in [r#"("sum(Int64(1))")"#, r#"("column1")"#, r#"("value")"#] {
            assert!(sql.contains(columns), "missing {columns} in {sql}");
        }
        datafusion::assert_batches_eq!(
            [
                "+---+---+",
                "| a | b |",
                "+---+---+",
                "| 2 | 4 |",
                "+---+---+"
            ],
            &ctx.sql(&sql).await?.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn table_function_column_under_a_table_alias() -> Result<()> {
    let ctx = SessionContext::new();
    let plan = ctx
        .sql("SELECT t.value FROM generate_series(1, 2) AS t")
        .await?
        .into_optimized_plan()?;
    let sql = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&plan)?
        .to_string();
    datafusion_common::assert_contains!(sql, r#"AS "t" ("value")"#);
    Ok(())
}

#[tokio::test]
async fn optimized_count_over_filter_empty_projection() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("create table t (id int)").await?.collect().await?;
    let plan = ctx
        .sql("select count(*) from t where id > 10")
        .await?
        .into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        r#"SELECT count(1) AS "count(*)" FROM (SELECT 1 FROM t WHERE (t.id > 10))"#
    );

    let dialect = BigQueryDialect {};
    let unparser = Unparser::new(&dialect);
    let sql = unparser.plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT count(1) AS `count_40_42_41` FROM (SELECT 1 FROM `t` WHERE (`t`.`id` > 10))"
    );
    Ok(())
}

#[tokio::test]
async fn unparse_projection_without_columns_over_global_aggregate() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("create table t (id int) as values (1), (5), (11)")
        .await?
        .collect()
        .await?;
    ctx.sql("create table empty (id int)")
        .await?
        .collect()
        .await?;

    for table in ["t", "empty"] {
        for projection in [vec![], vec![lit(1)]] {
            let plan = ctx
                .table(table)
                .await?
                .aggregate(vec![], vec![count(lit(1))])?
                .select(projection)?
                .into_unoptimized_plan();
            let sql = plan_to_sql(&plan)?.to_string();
            assert_eq!(ctx.sql(&sql).await?.count().await?, 1, "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn optimized_filter_after_projection() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("create table t (a bigint)")
        .await?
        .collect()
        .await?;

    // x=1 cannot be pushed to the inner subquery since it depends on the projection
    let df = ctx
        .sql(
            "
            select *
            from (
                select random() as x
                from t
            )
            where x = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT random() AS x FROM t) WHERE (x = 1.0)"
    );

    // a=1 can be pushed since it does not depend on the projection
    let df = ctx
        .sql(
            "
            select *
            from (
                select a
                from t
            )
            where a = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(sql, "SELECT t.a FROM t WHERE (t.a = 1)");

    // a=1 is pushed but x=1 is not
    let df = ctx
        .sql(
            "
            select *
            from (
                select a, random() as x
                from t
            )
            where a = 1 and x = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT t.a, random() AS x FROM t WHERE (t.a = 1)) WHERE (x = 1.0)"
    );

    // b=1 is optimized into a+1=1 and pushed down
    let df = ctx
        .sql(
            "
            select *
            from (
                select a + 1 as b
                from t
            )
            where b = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(sql, "SELECT (t.a + 1) AS b FROM t WHERE ((t.a + 1) = 1)");

    // a+1=1 is also optimized and pushed down
    let df = ctx
        .sql(
            "
            select *
            from (
                select a + 1 as a
                from t
            )
            where a + 1 = 1
        ",
        )
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT (t.a + 1) AS a FROM t WHERE (((t.a + 1) + 1) = 1)"
    );

    // x>a adds a subquery but converts "t.a" to "a"
    let df = ctx
        .sql("SELECT * FROM (SELECT a, random() AS x FROM t) WHERE x > a")
        .await?;
    let plan = df.into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT t.a, random() AS x FROM t) WHERE (x > CAST(a AS DOUBLE))"
    );
    // dialects like MySQL require aliasing subqueries
    let unparser = Unparser::new(&MySqlDialect {});
    let sql = unparser.plan_to_sql(&plan)?.to_string();
    assert_eq!(
        sql,
        "SELECT * FROM (SELECT `t`.`a`, rand() AS `x` FROM `t`) AS `derived_projection` WHERE (`x` > CAST(`derived_projection`.`a` AS DOUBLE))"
    );

    Ok(())
}

/// The outcome of running a single roundtrip test.
///
/// A successful test produces [`TestCaseResult::Success`].
/// All other variants capture different failure modes with enough context to diagnose the issue.
enum TestCaseResult {
    /// The unparsed SQL produced identical results to the original.
    Success,

    /// Both queries executed but produced different results.
    ///
    /// This indicates a semantic bug in the unparser where the generated SQL
    /// has different meaning than the original.
    ResultsMismatch { original: String, unparsed: String },

    /// The unparser failed to convert the logical plan to SQL.
    ///
    /// This may indicate an unsupported SQL feature or a bug in the unparser.
    UnparseError { original: String, error: String },

    /// The original SQL failed to execute.
    ///
    /// This indicates a problem with the test setup (missing tables,
    /// invalid test data) rather than an unparser issue.
    ExecutionError { original: String, error: String },

    /// The unparsed SQL failed to execute, even though the original succeeded.
    ///
    /// This indicates the unparser generated syntactically invalid SQL or SQL
    /// that references non-existent columns/tables.
    UnparsedExecutionError {
        original: String,
        unparsed: String,
        error: String,
    },
}

impl TestCaseResult {
    /// Returns true if the test case represents a failure
    /// (anything other than [`TestCaseResult::Success`]).
    fn is_failure(&self) -> bool {
        !matches!(self, TestCaseResult::Success)
    }

    /// Formats a detailed error message for the test case into a string.
    fn format_error(&self, name: &str) -> String {
        match self {
            TestCaseResult::Success => String::new(),
            TestCaseResult::ResultsMismatch { original, unparsed } => {
                format!(
                    "Results mismatch for {name}.\nOriginal SQL:\n{original}\n\nUnparsed SQL:\n{unparsed}"
                )
            }
            TestCaseResult::UnparseError { original, error } => {
                format!("Unparse error for {name}: {error}\nOriginal SQL:\n{original}")
            }
            TestCaseResult::ExecutionError { original, error } => {
                format!("Execution error for {name}: {error}\nOriginal SQL:\n{original}")
            }
            TestCaseResult::UnparsedExecutionError {
                original,
                unparsed,
                error,
            } => {
                format!(
                    "Unparsed execution error for {name}: {error}\nOriginal SQL:\n{original}\n\nUnparsed SQL:\n{unparsed}"
                )
            }
        }
    }
}

/// Executes a roundtrip test for a single SQL query.
///
/// This is the core test logic that:
/// 1. Parses the original SQL and creates a logical plan
/// 2. Unparses the logical plan back to SQL
/// 3. Executes both the original and unparsed queries
/// 4. Compares the results (sorting if the query has no ORDER BY)
///
/// This always uses [`DefaultDialect`] for unparsing.
///
/// # Arguments
///
/// * `ctx` - Session context with tables registered
/// * `original` - The original SQL query to test
///
/// # Returns
///
/// A [`TestCaseResult`] indicating success or the specific failure mode.
async fn collect_results(ctx: &SessionContext, original: &str) -> TestCaseResult {
    let unparser = Unparser::new(&DefaultDialect {});

    // Parse and create logical plan from original SQL
    let df = match ctx.sql(original).await {
        Ok(df) => df,
        Err(e) => {
            return TestCaseResult::ExecutionError {
                original: original.to_string(),
                error: e.to_string(),
            };
        }
    };

    // Unparse the logical plan back to SQL
    let unparsed = match unparser.plan_to_sql(df.logical_plan()) {
        Ok(sql) => format!("{sql:#}"),
        Err(e) => {
            return TestCaseResult::UnparseError {
                original: original.to_string(),
                error: e.to_string(),
            };
        }
    };

    // Collect results from original query
    let mut expected = match df.collect().await {
        Ok(batches) => batches,
        Err(e) => {
            return TestCaseResult::ExecutionError {
                original: original.to_string(),
                error: e.to_string(),
            };
        }
    };

    // Parse and execute the unparsed SQL
    let actual_df = match ctx.sql(&unparsed).await {
        Ok(df) => df,
        Err(e) => {
            return TestCaseResult::UnparsedExecutionError {
                original: original.to_string(),
                unparsed,
                error: e.to_string(),
            };
        }
    };

    // Collect results from unparsed query
    let mut actual = match actual_df.collect().await {
        Ok(batches) => batches,
        Err(e) => {
            return TestCaseResult::UnparsedExecutionError {
                original: original.to_string(),
                unparsed,
                error: e.to_string(),
            };
        }
    };

    // Always sort for deterministic comparison — even "sorted" results can have
    // tied rows in different order between original and unparsed SQL.
    {
        expected = match sort_batches(ctx, expected).await {
            Ok(batches) => batches,
            Err(e) => {
                return TestCaseResult::ExecutionError {
                    original: original.to_string(),
                    error: format!("Failed to sort expected results: {e}"),
                };
            }
        };
        actual = match sort_batches(ctx, actual).await {
            Ok(batches) => batches,
            Err(e) => {
                return TestCaseResult::UnparsedExecutionError {
                    original: original.to_string(),
                    unparsed,
                    error: format!("Failed to sort actual results: {e}"),
                };
            }
        };
    }

    if expected != actual {
        TestCaseResult::ResultsMismatch {
            original: original.to_string(),
            unparsed,
        }
    } else {
        TestCaseResult::Success
    }
}

/// Runs roundtrip tests for a collection of queries and reports results.
///
/// Iterates through all queries, running each through [`collect_results`].
/// Prints colored status (green checkmark for success, red X for failure)
/// and panics at the end if any tests failed, with detailed error messages.
///
/// # Type Parameters
///
/// * `F` - Factory function that creates fresh session contexts
/// * `Fut` - Future type returned by the context factory
///
/// # Panics
///
/// Panics if any query fails the roundtrip test, displaying all failures.
async fn run_roundtrip_tests<F, Fut>(
    suite_name: &str,
    queries: Vec<TestQuery>,
    create_context: F,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<SessionContext>>,
{
    let mut errors: Vec<String> = vec![];
    for sql in queries {
        let ctx = match create_context().await {
            Ok(ctx) => ctx,
            Err(e) => {
                println!("\x1b[31m✗\x1b[0m {} query: {}", suite_name, sql.name);
                errors.push(format!("Failed to create context for {}: {}", sql.name, e));
                continue;
            }
        };
        let result = collect_results(&ctx, &sql.sql).await;
        if result.is_failure() {
            println!("\x1b[31m✗\x1b[0m {} query: {}", suite_name, sql.name);
            errors.push(result.format_error(&sql.name));
        } else {
            println!("\x1b[32m✓\x1b[0m {} query: {}", suite_name, sql.name);
        }
    }
    assert!(
        errors.is_empty(),
        "{} {} test(s) failed:\n\n{}",
        errors.len(),
        suite_name,
        errors.join("\n\n---\n\n")
    )
}

#[tokio::test]
async fn test_clickbench_unparser_roundtrip() {
    run_roundtrip_tests("Clickbench", clickbench_queries(), clickbench_test_context)
        .await;
}

#[tokio::test]
async fn test_tpch_unparser_roundtrip() {
    // Grow stacker segments earlier to avoid deep unparser recursion overflow in q20.
    set_minimum_stack_size(512 * 1024);
    set_stack_allocation_size(8 * 1024 * 1024);
    run_roundtrip_tests("TPC-H", tpch_queries(), tpch_test_context).await;
}

#[tokio::test]
async fn rejects_repeated_scalar_occurrence() -> Result<()> {
    use datafusion_expr::{LogicalPlan, LogicalPlanBuilder};

    let ctx = join_context().await?;
    let independent = ctx
        .sql("SELECT (SELECT random()) AS sample")
        .await?
        .into_unoptimized_plan();
    let dependent = ctx
        .sql(
            "SELECT CASE WHEN o.k > 0 THEN (SELECT random() WHERE o.k = 1) END AS sample
              FROM (VALUES (1), (2)) o(k)",
        )
        .await?
        .into_optimized_plan()?;
    datafusion_common::assert_contains!(
        dependent.display_indent().to_string(),
        "__datafusion_dependent_scalar"
    );
    for plan in [independent, dependent] {
        let LogicalPlan::Projection(projection) = &plan else {
            panic!("expected projection: {plan}");
        };
        let sample = projection.expr[0].clone().unalias();
        let shared = LogicalPlanBuilder::from(Arc::clone(&projection.input))
            .project([sample.clone().alias("a"), sample.alias("b")])?
            .build()?;
        for unparser in [
            Unparser::new(&DefaultDialect {}),
            Unparser::new(&MySqlDialect {}),
        ] {
            let error = unparser.plan_to_sql(&shared).unwrap_err();
            datafusion_common::assert_contains!(
                error.to_string(),
                "reused scalar occurrence"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_scalar_demand() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT o.id, CASE WHEN o.active THEN
                   (SELECT CAST(i.v AS BIGINT) + o.delta + o.delta
                    FROM (VALUES (1, '3'), (2, 'bad'), (3, '4'), (3, '4')) i(k, v)
                    WHERE i.k = o.k)
               ELSE 7 END AS v
               FROM (VALUES (1, TRUE, 1, 10), (1, TRUE, 1, 10),
                            (2, FALSE, 2, 20), (3, NULL, 3, 30), (4, TRUE, 4, 40))
                    o(id, active, k, delta) ORDER BY o.id";
    let optimized = ctx.sql(sql).await?.into_optimized_plan()?;
    datafusion_common::assert_contains!(
        optimized.display_indent().to_string(),
        "__datafusion_dependent_scalar"
    );
    assert_join_roundtrip_in(
        &ctx,
        sql,
        &[
            "+----+----+",
            "| id | v  |",
            "+----+----+",
            "| 1  | 23 |",
            "| 1  | 23 |",
            "| 2  | 7  |",
            "| 3  | 7  |",
            "| 4  |    |",
            "+----+----+",
        ],
    )
    .await?;
    join_roundtrip_rows(&ctx, &format!("{sql} LIMIT 0")).await?;
    for (guard, expected) in [
        ("FALSE", "bad"),
        ("NULL", "Scalar subquery returned more than one row"),
    ] {
        let requested = sql.replace(guard, "TRUE");
        for (mode, frame) in
            join_roundtrips(&ctx, &requested, OutputNullability::Unchanged).await?
        {
            let error = frame.collect().await.unwrap_err().to_string();
            assert!(error.contains(expected), "{mode}: {error}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_scalar_demand_after_filter_pushdown() -> Result<()> {
    for (rows, names) in [
        (
            "(1, 10, TRUE), (1, 10, TRUE), (2, 20, FALSE)",
            "k, delta, active",
        ),
        (
            "(10, 1, TRUE), (10, 1, TRUE), (20, 2, FALSE)",
            "delta, k, active",
        ),
    ] {
        let sql = format!(
            "SELECT o.k FROM (VALUES {rows}) o({names})
             WHERE CASE WHEN o.active THEN (
                 SELECT CAST(__scalar_1.v AS BIGINT) + o.delta
                 FROM (VALUES (1, '3'), (2, 'bad')) __scalar_1(k, v)
                 WHERE __scalar_1.k = o.k
             ) ELSE 0 END = 13"
        );
        assert_join_roundtrip(
            &sql,
            &["+---+", "| k |", "+---+", "| 1 |", "| 1 |", "+---+"],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_mixed_scalar_inputs() -> Result<()> {
    let ctx = join_context().await?;
    for from in [
        "(VALUES (1, TRUE), (2, FALSE)) req(id, active) CROSS JOIN (VALUES (7), (8))",
        "(VALUES (7), (8)) CROSS JOIN (VALUES (1, TRUE), (2, FALSE)) req(id, active)",
    ] {
        let value = "CASE WHEN req.active THEN (
            SELECT i.v FROM (VALUES (7, 70), (8, 80)) i(k, v)
            WHERE i.k = column1 AND req.id > 0
        ) ELSE -1 END";
        assert_join_roundtrip_in(
            &ctx,
            &format!("SELECT req.id, {value} AS v FROM {from} ORDER BY req.id, v"),
            &[
                "+----+----+",
                "| id | v  |",
                "+----+----+",
                "| 1  | 70 |",
                "| 1  | 80 |",
                "| 2  | -1 |",
                "| 2  | -1 |",
                "+----+----+",
            ],
        )
        .await?;
        assert_join_roundtrip_in(
            &ctx,
            &format!(
                "SELECT req.id, alt.id AS other, column1
                FROM {from} CROSS JOIN (VALUES (3), (4)) alt(id)
                WHERE {value} = 70 ORDER BY req.id, other"
            ),
            &[
                "+----+-------+---------+",
                "| id | other | column1 |",
                "+----+-------+---------+",
                "| 1  | 3     | 7       |",
                "| 1  | 4     | 7       |",
                "+----+-------+---------+",
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_computed_scalar_binding() -> Result<()> {
    let ctx = join_context().await?;
    for (source, expected) in [
        (
            "SELECT x.k, k + 1 AS lookup FROM (VALUES (1), (1), (2)) x(k)",
            "| 1 |\n| 1 |",
        ),
        (
            "SELECT x.k, COUNT(*) AS lookup FROM (VALUES (1), (1), (2)) x(k) GROUP BY k",
            "| 1 |",
        ),
        (
            "SELECT x.k, ROW_NUMBER() OVER (ORDER BY k) AS lookup FROM (VALUES (1), (2)) x(k)",
            "| 2 |",
        ),
    ] {
        let sql = format!(
            "SELECT q.k FROM ({source}) q
             WHERE CASE WHEN q.k > 0 THEN (
                 SELECT i.v FROM (VALUES (1, 10), (2, 20), (3, 30)) i(k, v)
                 WHERE i.k = q.lookup
             ) ELSE 0 END = 20 ORDER BY q.k"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &["+---+", "| k |", "+---+", expected, "+---+"],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn rejects_hoisting_a_fallible_scalar_binding() -> Result<()> {
    let ctx = join_context().await?;
    for active in [false, true] {
        let sql = format!(
            "SELECT q.id FROM (
                 SELECT x.id, x.active, CAST(x.token AS BIGINT) AS wanted
                 FROM (VALUES (1, TRUE, '1'), (2, {active}, 'bad')) x(id, active, token)
             ) q WHERE CASE WHEN q.active THEN (
                 SELECT i.v FROM (VALUES (1), (2)) i(v) WHERE i.v = q.wanted
             ) ELSE -1 END > 0"
        );
        let frame = ctx.sql(&sql).await?;
        let optimized = ctx.state().optimize(frame.logical_plan())?;
        if active {
            datafusion_common::assert_contains!(
                frame.collect().await.unwrap_err().to_string(),
                "Failed to cast"
            );
        } else {
            assert_eq!(frame.count().await?, 1);
        }
        let error = plan_to_sql(&optimized).unwrap_err();
        datafusion_common::assert_contains!(error.to_string(), "out of its guard");
    }
    Ok(())
}

#[tokio::test]
async fn rejects_invalid_scalar_bindings() -> Result<()> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::{col, dependent_scalar::DependentScalar};

    let ctx = join_context().await?;
    let plan = ctx
        .sql(
            "SELECT CASE WHEN o.active THEN (SELECT o.k + 1) END AS v
         FROM (VALUES (1, TRUE), (2, FALSE)) o(k, active)",
        )
        .await?
        .into_optimized_plan()?;
    for (binding, expected) in [
        (None, "No input column for dependent scalar capture 0"),
        (Some(col("o.active")), "has a different type"),
        (Some(col("o.k") / lit(0_i64)), "out of its guard"),
    ] {
        let broken = plan
            .clone()
            .map_expressions(|expr| {
                expr.transform_up(|mut expr| {
                    if let Expr::ScalarFunction(call) = &mut expr
                        && call.func.inner().is::<DependentScalar>()
                    {
                        call.args.truncate(1);
                        call.args.extend(binding.clone());
                        return Ok(Transformed::yes(expr));
                    }
                    Ok(Transformed::no(expr))
                })
            })?
            .data;
        let error = plan_to_sql(&broken).unwrap_err();
        datafusion_common::assert_contains!(error.to_string(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_scalar_demand_integer_width() -> Result<()> {
    assert_join_roundtrip(
        "SELECT t.v FROM (VALUES (7::INT), (NULL::INT)) t(v) ORDER BY t.v",
        &["+---+", "| v |", "+---+", "| 7 |", "|   |", "+---+"],
    )
    .await?;
    // The Int32 addition wraps before SUM widens its input.
    assert_join_roundtrip(
        "SELECT t.v, (SELECT SUM(j.x + t.v) FROM (VALUES (4::INT)) j(x)) AS n
         FROM (VALUES (2147483647::INT), (NULL::INT)) t(v) ORDER BY t.v",
        &[
            "+------------+-------------+",
            "| v          | n           |",
            "+------------+-------------+",
            "| 2147483647 | -2147483645 |",
            "|            |             |",
            "+------------+-------------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_scalar_demand_empty_groups() -> Result<()> {
    let ctx = join_context().await?;
    for (groups, expected) in [
        ("ROLLUP(i.v)", [3, 1, 1]),
        ("GROUPING SETS ((i.v), (), ())", [4, 2, 2]),
    ] {
        let sql = format!(
            "SELECT o.k, (SELECT COUNT(*) FROM (
                 SELECT COUNT(*) AS n FROM (VALUES (1, 3), (1, 4), (1, 4)) i(k, v)
                 WHERE i.k = o.k GROUP BY {groups}
             ) s) AS n FROM (VALUES (1), (2), (NULL)) o(k) ORDER BY o.k"
        );
        let mut frames =
            join_roundtrips(&ctx, &sql, OutputNullability::LeftJoinedCount(1)).await?;
        let optimized = ctx.sql(&sql).await?.into_optimized_plan()?;
        let rendered = Unparser::new(&PostgreSqlDialect {})
            .plan_to_sql(&optimized)?
            .to_string();
        let restored = ctx.sql(&rendered).await?;
        assert_eq!(
            restored.schema().as_arrow(),
            optimized.schema().as_arrow(),
            "{rendered}"
        );
        frames.push(("PostgreSQL", restored));
        for (_, frame) in frames {
            let batches = frame.collect().await?;
            datafusion::assert_batches_eq!(
                [
                    "+---+---+",
                    "| k | n |",
                    "+---+---+",
                    &format!("| 1 | {} |", expected[0]),
                    &format!("| 2 | {} |", expected[1]),
                    &format!("|   | {} |", expected[2]),
                    "+---+---+",
                ],
                &batches
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn postgres_empty_relation_keeps_zero_columns() -> Result<()> {
    use datafusion_expr::LogicalPlanBuilder;

    let ctx = join_context().await?;
    let empty = LogicalPlanBuilder::empty(false).build()?;
    let sql = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&empty)?
        .to_string();
    let frame = ctx.sql(&sql).await?;
    assert_eq!(
        frame.schema().as_arrow(),
        empty.schema().as_arrow(),
        "{sql}"
    );
    assert_eq!(frame.count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn join_reads_aggregate_inputs_in_schema_order() -> Result<()> {
    use datafusion_expr::{JoinType, col};

    let ctx = join_context().await?;
    let left = ctx
        .sql("SELECT * FROM (VALUES (7), (7), (9)) l(k)")
        .await?
        .aggregate(vec![col("l.k")], vec![count(lit(1)).alias("n")])?;
    let right = ctx
        .sql("SELECT * FROM (VALUES (7), (8)) r(v)")
        .await?
        .aggregate(vec![col("r.v")], vec![count(lit(1)).alias("m")])?;
    let plan = left
        .join_on(right, JoinType::Left, [col("l.k").eq(col("r.v"))])?
        .into_unoptimized_plan();
    let sql = plan_to_sql(&plan)?.to_string();
    let frame = ctx.sql(&sql).await?;
    assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+---+---+",
            "| k | n | v | m |",
            "+---+---+---+---+",
            "| 7 | 2 | 7 | 1 |",
            "| 9 | 1 |   |   |",
            "+---+---+---+---+"
        ],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_folded_decimal_asof_bound() -> Result<()> {
    assert_join_roundtrip(
        "SELECT l.id, r.ts
         FROM (VALUES (1, 10, '184467440737095516.16'::DECIMAL(38,2)),
                      (2, 10, '184467440737095516.17'::DECIMAL(38,2))) l(id, ts, budget)
         ASOF JOIN LATERAL (
             SELECT ts FROM (VALUES (7, '184467440737095516.15'::DECIMAL(38,2)),
                                    (9, '184467440737095516.16'::DECIMAL(38,2))) i(ts, price)
             WHERE i.price < l.budget
         ) r MATCH_CONDITION (l.ts >= r.ts)
         ORDER BY l.id",
        &[
            "+----+----+",
            "| id | ts |",
            "+----+----+",
            "| 1  | 7  |",
            "| 2  | 9  |",
            "+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_scalar_demand_over_aggregate() -> Result<()> {
    assert_join_roundtrip(
        "SELECT (SELECT COUNT(o.k + (SELECT i.k FROM (VALUES (5)) i(k)))) AS n
         FROM (VALUES (1), (NULL), (2)) o(k)",
        &["+---+", "| n |", "+---+", "| 2 |", "+---+"],
    )
    .await
}

#[tokio::test]
async fn roundtrip_scalar_demand_before_mark() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.id, CASE
             WHEN EXISTS (SELECT 1 FROM (VALUES (1), (3)) j(k) WHERE j.k = o.k) THEN 2
             WHEN o.k IN (SELECT i.v FROM (VALUES (1,1), (2,NULL), (3,7)) i(k,v)
                          WHERE i.k = o.k) THEN 1
             ELSE 0 END AS weight
         FROM (VALUES (1, 1), (2, 2), (3, 3), (4, 2), (5, NULL)) o(id, k)
         ORDER BY o.id",
        &[
            "+----+--------+",
            "| id | weight |",
            "+----+--------+",
            "| 1  | 2      |",
            "| 2  | 0      |",
            "| 3  | 2      |",
            "| 4  | 0      |",
            "| 5  | 0      |",
            "+----+--------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_scalar_demand_in_series() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT o.id, CASE WHEN o.requested THEN
             (SELECT count(*) FROM generate_series(0, o.stop, o.stride))
         END AS n
         FROM (VALUES (1,TRUE,2,1), (2,FALSE,2,0), (3,TRUE,2,-1))
              o(id,requested,stop,stride) ORDER BY o.id";
    assert_join_roundtrip_in(
        &ctx,
        sql,
        &[
            "+----+---+",
            "| id | n |",
            "+----+---+",
            "| 1  | 3 |",
            "| 2  |   |",
            "| 3  | 0 |",
            "+----+---+",
        ],
    )
    .await?;
    let active = sql.replace("FALSE", "TRUE");
    for (mode, frame) in
        join_roundtrips(&ctx, &active, OutputNullability::Unchanged).await?
    {
        let error = frame.collect().await.unwrap_err().to_string();
        assert!(error.contains("Step cannot be zero"), "{mode}: {error}");
    }
    let empty = active.replace("ORDER BY", "WHERE FALSE ORDER BY");
    for (mode, frame) in
        join_roundtrips(&ctx, &empty, OutputNullability::Unchanged).await?
    {
        assert_eq!(frame.count().await?, 0, "{mode}");
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_set_operation_multiplicities_in_each_dialect() -> Result<()> {
    use datafusion::prelude::SessionConfig;
    for (unparser, dialect) in [
        (Unparser::new(&DefaultDialect {}), "generic"),
        (Unparser::new(&MySqlDialect {}), "MySQL"),
    ] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().set_str("datafusion.sql_parser.dialect", dialect),
        );
        ctx.sql("CREATE TABLE left_values AS SELECT * FROM (VALUES (1), (1), (NULL), (2)) t(k)").await?;
        ctx.sql("CREATE TABLE right_values AS SELECT * FROM (VALUES (1), (NULL), (NULL), (7)) t(k)").await?;
        let plan = ctx
            .sql("SELECT k FROM left_values EXCEPT ALL SELECT k FROM right_values")
            .await?
            .into_unoptimized_plan();
        let sql = unparser.plan_to_sql(&plan)?.to_string();
        let actual = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(actual[0].schema().as_ref(), plan.schema().as_arrow());
        datafusion::assert_batches_sorted_eq!(
            ["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
            &actual
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_nested_outer_scope_in_each_sql_dialect() -> Result<()> {
    use datafusion::prelude::SessionConfig;
    for (unparser, dialect) in [
        (Unparser::new(&DefaultDialect {}), "generic"),
        (Unparser::new(&MySqlDialect {}), "MySQL"),
    ] {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .set_str("datafusion.sql_parser.dialect", dialect)
                .set_bool("datafusion.optimizer.enable_top_down_decorrelation", true),
        );
        ctx.sql("CREATE TABLE payloads AS SELECT * FROM (VALUES (1,10), (2,20), (3,30)) t(id,k)").await?;
        let plan = ctx
            .sql(
                "SELECT o.id, EXISTS (
                SELECT 1 FROM payloads m
                WHERE m.id < 3 AND EXISTS (
                    SELECT 1 FROM payloads n
                    WHERE n.k = m.k AND n.id = o.id
                )
             ) AS found FROM (SELECT k,id FROM payloads) o ORDER BY o.id",
            )
            .await?
            .into_unoptimized_plan();
        let rendered = unparser.plan_to_sql(&plan)?.to_string();
        let parsed = ctx.sql(&rendered).await?;
        assert_eq!(
            parsed.logical_plan().schema().as_arrow(),
            plan.schema().as_arrow()
        );
        let actual = parsed.collect().await?;
        datafusion::assert_batches_eq!(
            [
                "+----+-------+",
                "| id | found |",
                "+----+-------+",
                "| 1  | true  |",
                "| 2  | true  |",
                "| 3  | false |",
                "+----+-------+"
            ],
            &actual
        );
    }
    Ok(())
}

#[tokio::test]
async fn materialized_cte_preserves_optimized_asof_bindings() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    let query = "SELECT l.id, r.ts FROM (VALUES (1,5,1,3), (2,5,2,5), (3,5,1,3), (4,5,NULL,5)) l(id,t,lo,hi)
        ASOF JOIN LATERAL (
            SELECT s.t AS ts FROM (
                SELECT i.ts AS t, i.v AS reading FROM (VALUES (4,2,2), (2,3,3), (5,5,4)) i(ts,v,other)
                WHERE l.lo < i.other
            ) s WHERE s.reading <= l.hi
        ) r MATCH_CONDITION (l.t >= r.ts) ORDER BY l.id";
    let state = ctx.state();
    let plan = state.optimize(&state.create_logical_plan(query).await?)?;
    let rendered = plan_to_sql(&plan)?.to_string();
    assert_eq!(rendered.matches("AS MATERIALIZED").count(), 2, "{rendered}");
    let rebuilt = ctx.sql(&rendered).await?;
    let explain = rebuilt.logical_plan().display_indent().to_string();
    assert_eq!(explain.matches("MaterializedCte:").count(), 2, "{explain}");
    assert_eq!(
        explain.matches("MaterializedCteScan:").count(),
        3,
        "{explain}"
    );
    datafusion::assert_batches_eq!(
        [
            "+----+----+",
            "| id | ts |",
            "+----+----+",
            "| 1  | 4  |",
            "| 2  | 5  |",
            "| 3  | 4  |",
            "| 4  |    |",
            "+----+----+"
        ],
        &rebuilt.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn unparse_reserved_projection_field() -> Result<()> {
    use datafusion::logical_expr::col;
    let ctx = SessionContext::new();
    let input = ctx.sql("SELECT 42 AS __column_1, 41 AS n").await?;
    let plan = input
        .select(vec![
            col("__column_1"),
            (col("n") + lit(2i64)).alias("__common_expr_1"),
        ])?
        .select(vec![
            col("__common_expr_1").alias("answer"),
            col("__column_1"),
        ])?
        .into_unoptimized_plan();
    let sql = plan_to_sql(&plan)?.to_string();
    datafusion::assert_batches_eq!(
        [
            "+--------+------------+",
            "| answer | __column_1 |",
            "+--------+------------+",
            "| 43     | 42         |",
            "+--------+------------+"
        ],
        &ctx.sql(&sql).await?.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn materialized_cte_counts_rows_with_no_projected_fields() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    let plan = ctx
        .sql(
            "WITH x AS MATERIALIZED (SELECT * FROM (VALUES (2,3),(5,6)) i(x,y))
        SELECT COUNT(*) AS n, SUM(l.x) AS total FROM x l CROSS JOIN x r",
        )
        .await?
        .into_optimized_plan()?;
    let explain = plan.display_indent().to_string();
    assert!(
        explain.contains("MaterializedCteScan: name=x projection=[]"),
        "{explain}"
    );
    let sql = plan_to_sql(&plan)?.to_string();
    let batches = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+---+-------+",
            "| n | total |",
            "+---+-------+",
            "| 4 | 14    |",
            "+---+-------+"
        ],
        &batches
    );
    Ok(())
}

#[tokio::test]
async fn materialized_cte_preserves_both_sides_of_a_pair() -> Result<()> {
    use datafusion_expr::{LogicalPlanBuilder, MaterializedCteBuilder, col};
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = false")
        .await?;
    let pairs = ctx
        .sql(
            "SELECT l.v, l.k, r.v FROM (VALUES (1, 7), (1, 7), (2, 8)) l(k, v)
         JOIN (VALUES (1, 9), (2, 0)) r(k, v) ON l.k = r.k",
        )
        .await?
        .into_unoptimized_plan();
    let cte = MaterializedCteBuilder::new("pairs", pairs);
    let scan = cte.scan().with_projection(&[2, 0])?;
    let projected = LogicalPlanBuilder::from(datafusion_expr::LogicalPlan::from(scan))
        .project([col("l.v").alias("lv"), col("r.v").alias("rv")])?
        .build()?;
    let sql = plan_to_sql(&cte.build(projected)?.into())?.to_string();
    assert!(!sql.contains("LATERAL"), "{sql}");
    let df = ctx.sql(&sql).await?;
    let explain = df.logical_plan().display_indent().to_string();
    assert_eq!(
        explain.matches("MaterializedCteScan:").count(),
        1,
        "{explain}"
    );
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+",
            "| lv | rv |",
            "+----+----+",
            "| 7  | 9  |",
            "| 7  | 9  |",
            "| 8  | 0  |",
            "+----+----+"
        ],
        &df.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn materialized_cte_distinguishes_projected_readers() -> Result<()> {
    use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, MaterializedCteBuilder, col};
    let ctx = join_context().await?;
    let pairs = ctx
        .sql(
            "SELECT l.v, l.k, r.v, r.k FROM (VALUES (1, 7), (2, 8)) l(k, v)
         JOIN (VALUES (1, 9), (2, 0)) r(k, v) ON l.k = r.k",
        )
        .await?
        .into_unoptimized_plan();
    let cte = MaterializedCteBuilder::new("pairs", pairs);
    let values = LogicalPlan::from(cte.scan().with_projection(&[2, 0])?);
    let keys = LogicalPlan::from(cte.scan().with_projection(&[1, 3])?);
    let output = LogicalPlanBuilder::from(values)
        .cross_join(keys)?
        .project([col("l.v").alias("lv"), col("r.v").alias("rv"), col("r.k")])?
        .build()?;
    let plan = LogicalPlan::from(cte.build(output)?);
    let sql = plan_to_sql(&plan)?.to_string();
    let df = ctx.sql(&sql).await?;
    assert_eq!(df.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+---+",
            "| lv | rv | k |",
            "+----+----+---+",
            "| 7  | 9  | 1 |",
            "| 7  | 9  | 2 |",
            "| 8  | 0  | 1 |",
            "| 8  | 0  | 2 |",
            "+----+----+---+"
        ],
        &df.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn materialized_cte_keeps_group_keys_before_aggregates() -> Result<()> {
    use datafusion_expr::{MaterializedCteBuilder, col};
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    let groups = ctx
        .sql("SELECT * FROM (VALUES (7), (7), (9)) t(k)")
        .await?
        .aggregate(vec![col("t.k")], vec![count(col("t.k")).alias("n")])?
        .into_unoptimized_plan();
    let cte = MaterializedCteBuilder::new("groups", groups);
    let scan = cte.scan();
    let sql = plan_to_sql(&cte.build(scan.into())?.into())?.to_string();
    datafusion::assert_batches_sorted_eq!(
        [
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 7 | 2 |",
            "| 9 | 1 |",
            "+---+---+"
        ],
        &ctx.sql(&sql).await?.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn optimized_correlated_join_distinguishes_equal_field_names() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    let plan = ctx
        .sql(
            "SELECT l.v AS c0, r.v AS c2 FROM (VALUES (1,3), (1,3), (2,5)) l(k,v)
         FULL JOIN (VALUES (1,3), (2,NULL)) r(k,v)
           ON l.k = r.k AND r.v IN (
             SELECT p.v FROM (VALUES (3), (4)) p(v) WHERE p.v = l.v
           )",
        )
        .await?
        .into_optimized_plan()?;
    let sql = plan_to_sql(&plan)?.to_string();
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+",
            "| c0 | c2 |",
            "+----+----+",
            "|    |    |",
            "| 3  | 3  |",
            "| 3  | 3  |",
            "| 5  |    |",
            "+----+----+"
        ],
        &ctx.sql(&sql).await?.collect().await?
    );
    Ok(())
}

async fn join_context() -> Result<SessionContext> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.sql_parser.dialect = 'PostgreSQL'")
        .await?;
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    Ok(ctx)
}

#[tokio::test]
async fn flattened_join_keeps_outermost_alias() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE students AS VALUES (1), (2)").await?;
    ctx.sql("CREATE TABLE exams AS VALUES (1, 60), (2, 80)")
        .await?;
    assert_join_roundtrip_in(
        &ctx,
        "SELECT s.column1 AS student, x.column1 AS exam
         FROM students s
         CROSS JOIN LATERAL (
             SELECT e.column1, e.column2 FROM exams e
             WHERE e.column1 = s.column1 OR e.column2 > 70
         ) x
         ORDER BY student, exam",
        &[
            "+---------+------+",
            "| student | exam |",
            "+---------+------+",
            "| 1       | 1    |",
            "| 1       | 2    |",
            "| 2       | 2    |",
            "+---------+------+",
        ],
    )
    .await
}

#[tokio::test]
async fn explicit_joins_follow_the_current_plan() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE students AS VALUES (1), (1), (2), (NULL)")
        .await?;
    ctx.sql("CREATE TABLE exams AS VALUES (1), (1), (NULL)")
        .await?;
    let frame = ctx
        .sql(
            "SELECT s.column1 FROM students s
             WHERE EXISTS (SELECT 1 FROM exams e WHERE e.column1 = s.column1)",
        )
        .await?;
    let writer = Unparser::default().with_explicit_joins(true);
    let raw = writer.plan_to_sql(frame.logical_plan())?.to_string();
    assert!(raw.contains("EXISTS"), "{raw}");
    let optimized = frame.into_optimized_plan()?;
    let portable = plan_to_sql(&optimized)?.to_string();
    assert!(portable.contains("EXISTS"), "{portable}");
    let sql = writer.plan_to_sql(&optimized)?.to_string();
    assert!(
        sql.contains("LEFT SEMI JOIN") && !sql.contains("EXISTS"),
        "{sql}"
    );
    let restored = ctx.sql(&sql).await?;
    assert_output_schema(
        "explicit join",
        &sql,
        optimized.schema().as_arrow(),
        restored.schema().as_arrow(),
    );
    datafusion::assert_batches_eq!(
        [
            "+---------+",
            "| column1 |",
            "+---------+",
            "| 1       |",
            "| 1       |",
            "+---------+"
        ],
        &restored.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn explicit_joins_keep_filters_on_their_inputs() -> Result<()> {
    let ctx = join_context().await?;
    let writer = Unparser::default().with_explicit_joins(true);
    for (kind, retained, expected) in [
        ("LEFT SEMI", "l", "2"),
        ("LEFT ANTI", "l", "3"),
        ("RIGHT SEMI", "r", "2"),
        ("RIGHT ANTI", "r", "4"),
    ] {
        let query = format!(
            "SELECT {retained}.k FROM
             (SELECT k FROM (VALUES (1), (2), (3)) t(k) WHERE k > 1) l
             {kind} JOIN
             (SELECT k FROM (VALUES (1), (2), (4)) t(k) WHERE k > 1) r
             ON l.k = r.k"
        );
        let plan = ctx.sql(&query).await?.into_optimized_plan()?;
        let sql = writer.plan_to_sql(&plan)?.to_string();
        assert!(sql.contains(&format!("{kind} JOIN")), "{sql}");
        let rows = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(
            arrow::util::pretty::pretty_format_batches(&rows)?.to_string(),
            format!("+---+\n| k |\n+---+\n| {expected} |\n+---+"),
            "{sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn explicit_anti_join_with_pushed_filters() -> Result<()> {
    use datafusion::datasource::provider_as_source;
    use datafusion_expr::{JoinType, LogicalPlanBuilder, TableScanBuilder, col};

    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE students AS VALUES (1), (2), (3)")
        .await?;
    ctx.sql("CREATE TABLE exams AS VALUES (2, 60), (3, 80)")
        .await?;
    let students = TableScanBuilder::new(
        "students",
        provider_as_source(ctx.table_provider("students").await?),
    )
    .with_filters(vec![col("students.column1").gt(lit(1_i64))])
    .build()?;
    let exams = TableScanBuilder::new(
        "exams",
        provider_as_source(ctx.table_provider("exams").await?),
    )
    .with_projection(Some(vec![0]))
    .with_filters(vec![col("exams.column2").gt(lit(70_i64))])
    .build()?;
    let plan = LogicalPlanBuilder::table_scan(students)?
        .alias("s")?
        .join(
            LogicalPlanBuilder::table_scan(exams)?.alias("e")?.build()?,
            JoinType::LeftAnti,
            (vec!["s.column1"], vec!["e.column1"]),
            None,
        )?
        .build()?;
    let sql = Unparser::default()
        .with_explicit_joins(true)
        .plan_to_sql(&plan)?
        .to_string();
    let rows = ctx
        .sql(&sql)
        .await
        .map_err(|e| e.context(sql))?
        .collect()
        .await?;
    datafusion::assert_batches_eq!(
        [
            "+---------+",
            "| column1 |",
            "+---------+",
            "| 2       |",
            "+---------+",
        ],
        &rows
    );
    Ok(())
}

#[tokio::test]
async fn explicit_joins_keep_mark_and_null_aware_predicates() -> Result<()> {
    let ctx = join_context().await?;
    let writer = Unparser::default().with_explicit_joins(true);
    let plan = ctx
        .sql(
            "SELECT o.k FROM (VALUES (1), (2), (NULL)) o(k)
             WHERE o.k NOT IN (SELECT i.k FROM (VALUES (1), (NULL)) i(k))",
        )
        .await?
        .into_optimized_plan()?;
    let sql = writer.plan_to_sql(&plan)?.to_string();
    assert!(
        sql.contains("NOT IN") && !sql.contains("ANTI JOIN"),
        "{sql}"
    );
    assert_eq!(ctx.sql(&sql).await?.count().await?, 0);
    let plan = ctx
        .sql(
            "SELECT EXISTS (SELECT 1 FROM (VALUES (2)) i(k) WHERE i.k = o.k) AS found
             FROM (VALUES (1), (2)) o(k)",
        )
        .await?
        .into_optimized_plan()?;
    let sql = writer.plan_to_sql(&plan)?.to_string();
    assert!(sql.contains("EXISTS"), "{sql}");
    datafusion::assert_batches_sorted_eq!(
        [
            "+-------+",
            "| found |",
            "+-------+",
            "| false |",
            "| true  |",
            "+-------+"
        ],
        &ctx.sql(&sql).await?.collect().await?
    );
    Ok(())
}

// For each correlated operator, use different values in same-named columns
// and include a LIMIT 0 case. All SQL modes must preserve the public schema
// even when there are no batches. Use join_roundtrips and compare sorted
// results when the query leaves row order unspecified.
async fn assert_join_roundtrip(sql: &str, expected: &[&str]) -> Result<()> {
    let ctx = join_context().await?;
    assert_join_roundtrip_in(&ctx, sql, expected).await
}

async fn assert_join_roundtrip_in(
    ctx: &SessionContext,
    sql: &str,
    expected: &[&str],
) -> Result<()> {
    let batches = join_roundtrip_rows(ctx, sql).await?;
    let rows = arrow::util::pretty::pretty_format_batches(&batches)?.to_string();
    assert_eq!(rows, expected.join("\n"), "{sql}");
    Ok(())
}

// These queries either specify the row order or have at most one distinct row.
async fn join_roundtrip_rows(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Vec<RecordBatch>> {
    let mut native = None;
    let mut batches = vec![];
    for (mode, frame) in join_roundtrips(ctx, sql, OutputNullability::Unchanged).await? {
        let schema = frame.schema().inner().clone();
        let result = frame.collect().await?;
        let batch = arrow::compute::concat_batches(&schema, &result)?;
        if let Some(expected) = &native {
            assert_output_values(mode, sql, expected, &batch);
        } else {
            batches = result;
            native = Some(batch);
        }
    }
    Ok(batches)
}

fn assert_output_values(
    mode: &str,
    sql: &str,
    expected: &RecordBatch,
    actual: &RecordBatch,
) {
    assert_output_schema(mode, sql, expected.schema_ref(), actual.schema_ref());
    assert_eq!(actual.num_rows(), expected.num_rows(), "{mode}: {sql}");
    for index in 0..expected.num_columns() {
        assert_eq!(
            actual.column(index),
            expected.column(index),
            "{mode} values at position {}: {sql}",
            index + 1
        );
    }
}

fn assert_output_schema(mode: &str, sql: &str, expected: &Schema, actual: &Schema) {
    for index in 0..expected.fields().len().max(actual.fields().len()) {
        assert_eq!(
            actual.fields().get(index),
            expected.fields().get(index),
            "{mode} field at position {}: {sql}",
            index + 1
        );
    }
    assert_eq!(actual.metadata(), expected.metadata(), "{mode}: {sql}");
}

enum OutputNullability {
    Unchanged,
    // Optimizing a scalar COUNT to a left join loses the non-null guarantee
    // before rendering. Replanning that join retains its nullable field.
    LeftJoinedCount(usize),
}

async fn join_roundtrips(
    ctx: &SessionContext,
    sql: &str,
    nullability: OutputNullability,
) -> Result<Vec<(&'static str, DataFrame)>> {
    let frame = ctx.sql(sql).await?;
    let original = frame.logical_plan();
    let optimized = ctx.state().optimize(original)?;
    let public = original.schema().as_arrow();
    let mut fields = public.fields().to_vec();
    if let OutputNullability::LeftJoinedCount(index) = nullability {
        assert!(!public.field(index).is_nullable());
        fields[index] = Arc::new(public.field(index).clone().with_nullable(true));
    }
    let expected_plan = Schema::new_with_metadata(fields, public.metadata().clone());
    assert_output_schema(
        "optimized plan",
        sql,
        &expected_plan,
        optimized.schema().as_arrow(),
    );
    let mut frames = vec![];
    for (mode, source, expected, explicit) in [
        ("original SQL", original, public, false),
        ("optimized SQL", &optimized, &expected_plan, false),
        ("explicit joins", &optimized, &expected_plan, true),
    ] {
        let query = Unparser::default()
            .with_explicit_joins(explicit)
            .plan_to_sql(source)
            .map_err(|e| e.context(format!("{mode}: {sql}")))?
            .to_string();
        let restored = ctx
            .sql(&query)
            .await
            .map_err(|e| e.context(format!("{mode}: {query}")))?;
        assert_output_schema(mode, &query, expected, restored.schema().as_arrow());
        frames.push((mode, restored));
    }
    frames.insert(0, ("native", frame));
    Ok(frames)
}

#[tokio::test]
async fn roundtrip_inherited_references() -> Result<()> {
    let sql = "SELECT o.k, (SELECT l.n FROM (VALUES (1)) i(k)
        CROSS JOIN LATERAL (SELECT (SELECT o.k) AS n) l LIMIT 1) AS n
        FROM (VALUES (5), (6), (NULL)) o(k) ORDER BY o.k";
    assert_join_roundtrip(
        sql,
        &[
            "+---+---+",
            "| k | n |",
            "+---+---+",
            "| 5 | 5 |",
            "| 6 | 6 |",
            "|   |   |",
            "+---+---+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_sorted_correlated_multisets() -> Result<()> {
    for (op, value) in [("INTERSECT", 20), ("EXCEPT", 10)] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (2)) o(k) WHERE {value} IN (
                SELECT l.v FROM (VALUES (1, 10), (1, 10), (1, 20)) l(k, v)
                WHERE l.k = o.k
                {op} ALL SELECT r.v FROM (VALUES (10), (20)) r(v)
                ORDER BY v LIMIT 2
            )"
        );
        assert_join_roundtrip(&sql, &["+---+", "| k |", "+---+", "| 1 |", "+---+"])
            .await?;
        assert_join_roundtrip(&format!("{sql} LIMIT 0"), &["++", "++"]).await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_correlated_grouping_sets() -> Result<()> {
    let sql = "SELECT o.k, g.k AS grouped_key, g.is_total, g.n
        FROM (VALUES (1), (2)) AS o(k)
        CROSS JOIN LATERAL (
          SELECT i.k, GROUPING(i.k) AS is_total, count(*) AS n
          FROM (VALUES (1), (1)) AS i(k)
          WHERE i.k = o.k
          GROUP BY ROLLUP(i.k)
        ) AS g
        ORDER BY o.k, g.is_total";
    let ctx = join_context().await?;
    let schema = |mask_nullable, count_nullable| {
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("grouped_key", DataType::Int64, true),
            Field::new("is_total", DataType::Int32, mask_nullable),
            Field::new("n", DataType::Int64, count_nullable),
        ])
    };
    let expected = [
        "+---+-------------+----------+---+",
        "| k | grouped_key | is_total | n |",
        "+---+-------------+----------+---+",
        "| 1 | 1           | 0        | 2 |",
        "| 1 |             | 1        | 2 |",
        "| 2 |             | 1        | 0 |",
        "+---+-------------+----------+---+",
    ]
    .join("\n");
    for (query, empty) in [(sql.to_owned(), false), (format!("{sql} LIMIT 0"), true)] {
        let frame = ctx.sql(&query).await?;
        let original = frame.logical_plan();
        let optimized = ctx.state().optimize(original)?;
        // The mask uses a non-null grouping ID. Replanning the left join
        // that fills missing groups makes COUNT nullable. LIMIT 0 drops it.
        assert_output_schema(
            "native",
            &query,
            &schema(true, false),
            original.schema().as_arrow(),
        );
        assert_output_schema(
            "optimized plan",
            &query,
            &schema(false, false),
            optimized.schema().as_arrow(),
        );
        for (mode, source, fields) in [
            ("original SQL", original, schema(true, false)),
            ("optimized SQL", &optimized, schema(false, !empty)),
        ] {
            let rendered = plan_to_sql(source)?.to_string();
            let restored = ctx.sql(&rendered).await?;
            assert_output_schema(mode, &rendered, &fields, restored.schema().as_arrow());
            let rows = restored.collect().await?;
            let rows = arrow::util::pretty::pretty_format_batches(&rows)?.to_string();
            assert_eq!(
                rows,
                if empty { "++\n++" } else { &expected },
                "{mode}: {rendered}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_reordered_grouping_sets() -> Result<()> {
    let ctx = join_context().await?;
    let frame = ctx
        .sql(
            "SELECT s.mask FROM (VALUES (1), (2)) o(k)
             CROSS JOIN LATERAL (
                 SELECT GROUPING(a,h) AS mask
                 FROM (VALUES (CAST(NULL AS BIGINT),2,3,4,5,6,7,8)) i(a,b,c,d,e,f,g,h)
                 WHERE i.b = o.k
                 GROUP BY GROUPING SETS ((a,b,c,d,e,f,g,h), (a,b), (b,a))
             ) s",
        )
        .await?;
    let original = frame.logical_plan();
    let optimized = ctx.state().optimize(original)?;
    for plan in [original, &optimized] {
        let sql = plan_to_sql(plan)?.to_string();
        let restored = ctx.sql(&sql).await?;
        assert_output_schema(
            "round trip",
            &sql,
            plan.schema().as_arrow(),
            restored.schema().as_arrow(),
        );
        let rows = restored.collect().await?;
        datafusion::assert_batches_sorted_eq!(
            [
                "+------+", "| mask |", "+------+", "| 0    |", "| 1    |", "| 1    |",
                "+------+"
            ],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_nearest_using_key() -> Result<()> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;

    let ctx = join_context().await?;
    for (join, expected) in [
        ("LEFT JOIN", [true, false, false]),
        ("RIGHT JOIN", [false, true, false]),
        ("FULL JOIN", [true, true, false]),
    ] {
        for (name, nested) in [("k", false), ("id", false), ("k", true)] {
            let mut predicate = format!("k = o.{name}");
            if nested {
                predicate = format!("EXISTS (SELECT 1 WHERE {predicate})");
            }
            let sql = format!(
                "SELECT o.{name}, EXISTS (
                     SELECT 1 FROM (VALUES (1)) l(k) {join} (VALUES (2)) r(k)
                     USING (k) WHERE {predicate}
                 ) AS hit FROM (VALUES (1), (2), (3)) o({name}) ORDER BY o.{name}"
            );
            for (mode, frame) in
                join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?
            {
                let schema = frame.schema().inner().clone();
                let batch =
                    arrow::compute::concat_batches(&schema, &frame.collect().await?)?;
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let hits = batch.column(1).as_boolean();
                assert_eq!(
                    keys.iter().collect_vec(),
                    [Some(1), Some(2), Some(3)],
                    "{mode}: {sql}"
                );
                assert_eq!(
                    hits.iter().collect_vec(),
                    expected.map(Some),
                    "{mode}: {sql}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_chained_using_key() -> Result<()> {
    let ctx = join_context().await?;
    for relation in [
        "(VALUES (1)) l(k) FULL JOIN (VALUES (2)) r(k) USING (k) JOIN (VALUES (2)) t(k) USING (k)",
        "(VALUES (1)) l(k) NATURAL RIGHT JOIN (VALUES (2)) r(k) JOIN (VALUES (2)) t(k) USING (k)",
        "((VALUES (1)) l(k) FULL JOIN (VALUES (2)) r(k) USING (k)) j",
        "(SELECT v AS k FROM (VALUES (1)) l(k) FULL JOIN (VALUES (2)) r(k) USING (k)
          CROSS JOIN LATERAL (SELECT k AS v) s) j",
        "(SELECT * FROM (VALUES (2, 4)) x(k, ts) ASOF JOIN (VALUES (2, 5)) a(k, tm)
          MATCH_CONDITION (x.ts >= a.tm) USING (k)) j",
    ] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (2), (2), (3), (NULL)) o(k)
             WHERE EXISTS (SELECT 1 FROM {relation} WHERE k = o.k) ORDER BY o.k"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &["+---+", "| k |", "+---+", "| 2 |", "| 2 |", "+---+"],
        )
        .await?;
        assert!(
            join_roundtrip_rows(&ctx, &format!("{sql} LIMIT 0"))
                .await?
                .iter()
                .all(|b| b.num_rows() == 0)
        );
    }
    assert_join_roundtrip_in(
        &ctx,
        "SELECT k, l.k AS lv, r.k AS rv
         FROM (VALUES (1)) l(k) FULL JOIN (VALUES (2)) r(k) USING (k) ORDER BY k",
        &[
            "+---+----+----+",
            "| k | lv | rv |",
            "+---+----+----+",
            "| 1 | 1  |    |",
            "| 2 |    | 2  |",
            "+---+----+----+",
        ],
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn wildcard_over_chained_using() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("SET datafusion.sql_parser.dialect = 'Generic'")
        .await?;
    for (projection, key, expected) in [
        ("* REPLACE (k + 1 AS k)", "k", "3"),
        ("* EXCLUDE (k)", "v", "4"),
        ("r.*", "k", "2"),
    ] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (1), (2), (3), (4)) o(k)
             WHERE EXISTS (
                 SELECT 1 FROM (
                     SELECT {projection} FROM (VALUES (1)) l(k)
                     FULL JOIN (VALUES (2, 4)) r(k, v) USING (k)
                     JOIN (VALUES (2)) t(k) USING (k)
                 ) j WHERE j.{key} = o.k
             )"
        );
        let result = ctx.sql(&sql).await?.collect().await?;
        datafusion::assert_batches_eq!(
            [
                "+---+",
                "| k |",
                "+---+",
                &format!("| {expected} |"),
                "+---+"
            ],
            &result
        );
    }
    Ok(())
}

#[tokio::test]
async fn wildcard_ignores_inner_using() -> Result<()> {
    let ctx = join_context().await?;
    for (first, second) in [("l", "r"), ("r", "l")] {
        for join in ["", " JOIN (VALUES (7)) s(v) USING (v)"] {
            let sql = format!(
                "SELECT * FROM (VALUES (1, 7)) {first}(k, v)
                 CROSS JOIN (VALUES (2)) {second}(k){join}
                 WHERE EXISTS (SELECT 1 FROM (VALUES (1)) l(k)
                         JOIN (VALUES (1)) r(k) USING (k) WHERE k + 6 = v)"
            );
            let frame = ctx.sql(&sql).await?;
            let rendered = plan_to_sql(frame.logical_plan())?.to_string();
            for result in [frame, ctx.sql(&rendered).await?] {
                datafusion::assert_batches_eq!(
                    [
                        "+---+---+---+",
                        "| k | v | k |",
                        "+---+---+---+",
                        "| 1 | 7 | 2 |",
                        "+---+---+---+",
                    ],
                    &result.collect().await?
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn distinct_on_input_or_output() -> Result<()> {
    let ctx = join_context().await?;
    for (key, expected) in [
        ("k", vec!["| 3 |    |", "| 4 |    |", "|   | 1  |"]),
        (
            "k + 0",
            vec!["|   | 1  |", "|   | 2  |", "| 3 |    |", "| 4 |    |"],
        ),
    ] {
        let sql = format!(
            "SELECT DISTINCT ON ({key}) r.k, l.k AS lv
             FROM (VALUES (1), (2)) l(k) FULL JOIN (VALUES (3), (4)) r(k) USING(k)
             WHERE EXISTS (SELECT 1 WHERE k > 0) ORDER BY {key}, lv"
        );
        let mut rows = vec!["+---+----+", "| k | lv |", "+---+----+"];
        rows.extend(expected);
        rows.push("+---+----+");
        let result = ctx.sql(&sql).await?.collect().await?;
        datafusion::assert_batches_eq!(rows, &result);
    }
    Ok(())
}

#[tokio::test]
async fn order_by_prefers_the_projected_key() -> Result<()> {
    let ctx = join_context().await?;
    for key in ["k", "k + 0"] {
        let sql = format!(
            "SELECT o.k FROM (VALUES (2), (1), (3)) o(k)
             WHERE EXISTS (
                 SELECT a.k FROM (VALUES (2), (1)) a(k) CROSS JOIN (VALUES (1)) b(k)
                 WHERE a.k = o.k ORDER BY {key}
             ) ORDER BY o.k"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &["+---+", "| k |", "+---+", "| 1 |", "| 2 |", "+---+"],
        )
        .await?;
        let sql = format!(
            "SELECT r.k FROM (VALUES (1), (3)) l(k)
             FULL JOIN (VALUES (2), (3)) r(k) USING (k) ORDER BY {key} NULLS LAST"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &[
                "+---+", "| k |", "+---+", "| 2 |", "| 3 |", "|   |", "+---+",
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn ambiguous_join_key_shadows_outer_name() -> Result<()> {
    let ctx = join_context().await?;
    for predicate in ["k = o.k", "EXISTS (SELECT 1 WHERE k = o.k)"] {
        let sql = format!(
            "SELECT EXISTS (
                 SELECT 1 FROM (VALUES (1)) l(k) JOIN (VALUES (1)) r(k)
                 ON l.k = r.k WHERE {predicate}
             ) FROM (VALUES (1)) o(k)"
        );
        let error = ctx.sql(&sql).await.unwrap_err().strip_backtrace();
        assert_eq!(
            error,
            "Schema error: Ambiguous reference to unqualified field k"
        );
    }
    let sql = "SELECT a.k FROM (VALUES (1)) a(k) CROSS JOIN (VALUES (2)) b(k)
               ORDER BY (SELECT k)";
    let error = ctx.sql(sql).await.unwrap_err().strip_backtrace();
    assert_eq!(
        error,
        "Schema error: Ambiguous reference to unqualified field k"
    );
    let sql = "SELECT EXISTS (
                   SELECT 1 FROM (SELECT named_struct('k', 1) AS o) l
                   JOIN (SELECT named_struct('k', 2) AS o) r ON TRUE WHERE o.k = 1
               ) FROM (VALUES (1), (2)) o(k)";
    let error = ctx.sql(sql).await.unwrap_err().strip_backtrace();
    assert_eq!(
        error,
        "Schema error: Ambiguous reference to unqualified field o"
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_lateral_series() -> Result<()> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;

    let ctx = join_context().await?;
    for (function, inclusive) in [("generate_series", true), ("range", false)] {
        for (owner, fields, args) in [
            ("o", "lo, hi, step", "o.lo, o.hi, o.step"),
            (
                "__input_1",
                "hi, lo, step",
                "__input_1.hi, __input_1.lo, __input_1.step",
            ),
        ] {
            for (join, condition) in [
                ("CROSS JOIN", ""),
                ("LEFT JOIN", "ON g.pos > 1 AND g.mark <> 4"),
            ] {
                let sql = format!(
                    "SELECT g.pos, {owner}.mark, g.mark
                     FROM (VALUES (12, 6, 0, -2), (12, 6, 0, -2), (21, 0, 4, 2),
                                  (25, 5, 5, 1), (30, 4, 6, -2), (40, NULL, 8, 1))
                          AS {owner}(mark, {fields})
                     {join} LATERAL {function}({args}) WITH ORDINALITY g(mark, pos) {condition}"
                );
                let mut expected = vec![];
                for (mark, series) in [
                    (12, vec![6, 4, 2, 0]),
                    (12, vec![6, 4, 2, 0]),
                    (21, vec![0, 2, 4]),
                    (25, vec![5]),
                    (30, vec![]),
                    (40, vec![]),
                ] {
                    let width = series.len().saturating_sub(usize::from(!inclusive));
                    let before = expected.len();
                    for (i, v) in series.into_iter().take(width).enumerate() {
                        if condition.is_empty() || (i > 0 && v != 4) {
                            expected.push((Some(i as i64 + 1), mark, Some(v)));
                        }
                    }
                    if before == expected.len() && !condition.is_empty() {
                        expected.push((None, mark, None));
                    }
                }
                expected.sort_unstable();
                for (mode, frame) in
                    join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?
                {
                    let mut actual = vec![];
                    for batch in frame.collect().await? {
                        let [pos, outer, value] = [0, 1, 2]
                            .map(|i| batch.column(i).as_primitive::<Int64Type>());
                        actual.extend(
                            itertools::izip!(pos, outer, value)
                                .map(|(p, m, v)| (p, m.unwrap(), v)),
                        );
                    }
                    actual.sort_unstable();
                    assert_eq!(actual, expected, "{mode}: {sql}");
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_lateral_lists() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT u.pos, o.id, u.b, u.a
               FROM (VALUES (1, ARRAY[NULL::BIGINT], ARRAY[9]),
                            (2, ARRAY[]::BIGINT[], NULL::BIGINT[]),
                            (3, ARRAY[8, NULL, 8], ARRAY[7]),
                            (4, NULL::BIGINT[], ARRAY[]::BIGINT[])) o(id, a, b)
               LEFT JOIN LATERAL UNNEST(o.a, o.b) WITH ORDINALITY u(a, b, pos)
                 ON u.pos <> o.id OR u.b IS NOT NULL
               ORDER BY o.id, u.pos";
    assert_join_roundtrip_in(
        &ctx,
        sql,
        &[
            "+-----+----+---+---+",
            "| pos | id | b | a |",
            "+-----+----+---+---+",
            "| 1   | 1  | 9 |   |",
            "|     | 2  |   |   |",
            "| 1   | 3  | 7 | 8 |",
            "| 2   | 3  |   |   |",
            "|     | 4  |   |   |",
            "+-----+----+---+---+",
        ],
    )
    .await?;
    assert_join_roundtrip_in(&ctx, &format!("{sql} LIMIT 0"), &["++", "++"]).await
}

#[tokio::test]
async fn roundtrip_lateral_list_validity() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.id, o.items IS NULL AS absent, u.v, u.pos
         FROM (VALUES (1, ARRAY[NULL::INT]), (2, ARRAY[]::INT[]), (3, NULL::INT[])) o(id, items)
         LEFT JOIN LATERAL UNNEST(o.items) WITH ORDINALITY u(v, pos) ON true
         ORDER BY o.id",
        &[
            "+----+--------+---+-----+",
            "| id | absent | v | pos |",
            "+----+--------+---+-----+",
            "| 1  | false  |   | 1   |",
            "| 2  | false  |   |     |",
            "| 3  | true   |   |     |",
            "+----+--------+---+-----+",
        ],
    ).await
}

#[tokio::test]
async fn roundtrip_lateral_predicate_before_padding() -> Result<()> {
    let ctx = join_context().await?;
    for (predicate, ordinal) in [("u.v IS NULL", "1"), ("u.pos IS NULL", " ")] {
        let sql = format!(
            "SELECT o.id, u.pos, u.v FROM (VALUES (1, ARRAY[NULL::BIGINT,7]), (2, ARRAY[4])) o(id,a)
             LEFT JOIN LATERAL UNNEST(o.a) WITH ORDINALITY u(v,pos) ON {predicate}
             ORDER BY o.id"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &[
                "+----+-----+---+",
                "| id | pos | v |",
                "+----+-----+---+",
                &format!("| 1  | {ordinal}   |   |"),
                "| 2  |     |   |",
                "+----+-----+---+",
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_lateral_mark() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.id, g.mark, o.id IN (
             SELECT t.id FROM (VALUES(1),(NULL)) t(id) WHERE t.id <= o.id OR t.id IS NULL
         ) AS included
         FROM (VALUES (1,2),(2,3)) o(id,n) CROSS JOIN LATERAL range(o.n) g(mark)
         ORDER BY o.id, g.mark",
        &[
            "+----+------+----------+",
            "| id | mark | included |",
            "+----+------+----------+",
            "| 1  | 0    | true     |",
            "| 1  | 1    | true     |",
            "| 2  | 0    |          |",
            "| 2  | 1    |          |",
            "| 2  | 2    |          |",
            "+----+------+----------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_lateral_stride_demand() -> Result<()> {
    let ctx = join_context().await?;
    for active in [true, false] {
        let sql = format!(
            "SELECT g.v FROM (SELECT step FROM (VALUES (0)) t(step) WHERE {active}) o
             CROSS JOIN LATERAL generate_series(1, 5, o.step) g(v)"
        );
        for (mode, frame) in
            join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?
        {
            let result = frame.collect().await;
            if active {
                let err = result.unwrap_err().to_string();
                assert!(err.contains("Step cannot be zero"), "{mode}: {err}");
            } else {
                assert!(result?.iter().all(|batch| batch.num_rows() == 0), "{mode}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_recursive_bindings() -> Result<()> {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::Int64Type;

    let ctx = join_context().await?;
    for (owner, walk, fields, seed, step) in [
        (
            "o",
            "walk",
            "n, mark",
            "seed.n, o.mark + 1",
            "w.n + 1, w.mark + 2",
        ),
        (
            "__cte_1",
            "mark",
            "mark, n",
            "__cte_1.mark + 1, seed.n",
            "w.mark + 2, w.n + 1",
        ),
    ] {
        for (union, copies) in [("UNION ALL", 2), ("UNION", 1)] {
            for active in [true, false] {
                let sql = format!(
                    "SELECT {owner}.mark, s.mark, s.n
                     FROM (VALUES (10,1),(10,1),(30,3),(20,-1),(40,NULL)) {owner}(mark,depth)
                     CROSS JOIN LATERAL (
                         WITH RECURSIVE {walk}({fields}) AS (
                             SELECT {seed} FROM (VALUES (0),(0)) seed(n)
                             WHERE {owner}.depth >= 0 AND {active}
                             {union}
                             SELECT {step} FROM {walk} w WHERE w.n < {owner}.depth
                         )
                         SELECT mark, n FROM {walk}
                     ) s"
                );
                let mut expected = Vec::new();
                if active {
                    for (mark, depth) in [(10, 1), (10, 1), (30, 3)] {
                        for n in 0..=depth {
                            expected.extend(std::iter::repeat_n(
                                (mark, mark + 1 + 2 * n, n),
                                copies,
                            ));
                        }
                    }
                }
                expected.sort_unstable();
                for (mode, frame) in
                    join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?
                {
                    let mut actual = Vec::new();
                    let batches = tokio::time::timeout(
                        std::time::Duration::from_secs(30),
                        frame.collect(),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        panic!("{mode} recursion did not terminate: {sql}")
                    })?;
                    for batch in batches {
                        let [outer, inner, levels] = [0, 1, 2]
                            .map(|i| batch.column(i).as_primitive::<Int64Type>());
                        assert_eq!(
                            outer.null_count() + inner.null_count() + levels.null_count(),
                            0
                        );
                        actual.extend(
                            (0..batch.num_rows()).map(|i| {
                                (outer.value(i), inner.value(i), levels.value(i))
                            }),
                        );
                    }
                    actual.sort_unstable();
                    assert_eq!(actual, expected, "{mode}: {sql}");
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_recursive_siblings() -> Result<()> {
    let sql = "SELECT r.id, s.a, s.b
               FROM (VALUES (1,1),(2,-1)) r(id,depth)
               CROSS JOIN LATERAL (
                   WITH limits(d) AS MATERIALIZED (SELECT r.depth WHERE r.depth >= 0)
                   SELECT a.n AS a, b.n AS b
                   FROM (
                       WITH RECURSIVE walk(n) AS (
                           SELECT 0 FROM limits UNION ALL
                           SELECT n+1 FROM walk CROSS JOIN limits WHERE n < d
                       )
                       SELECT n FROM walk
                   ) a CROSS JOIN (
                       WITH RECURSIVE walk(n) AS (
                           SELECT 10 FROM limits UNION ALL
                           SELECT n+2 FROM walk CROSS JOIN limits WHERE n < d+10
                       )
                       SELECT n FROM walk
                   ) b
               ) s ORDER BY r.id, s.a, s.b";
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        assert_join_roundtrip(
            sql,
            &[
                "+----+---+----+",
                "| id | a | b  |",
                "+----+---+----+",
                "| 1  | 0 | 10 |",
                "| 1  | 0 | 12 |",
                "| 1  | 1 | 10 |",
                "| 1  | 1 | 12 |",
                "+----+---+----+",
            ],
        ),
    )
    .await
    .expect("both recursive terms should terminate")
}

#[tokio::test]
async fn roundtrip_recursive_preserved_input() -> Result<()> {
    let sql = "SELECT o.id, s.n
               FROM (VALUES (1,1),(2,3),(3,-1)) o(id,depth)
               CROSS JOIN LATERAL (
                   WITH RECURSIVE walk(n) AS (
                       SELECT 0 WHERE o.depth >= 0
                       UNION
                       SELECT w.n + 1 FROM walk w RIGHT JOIN (SELECT 1) stable ON true
                       WHERE w.n IS NULL OR w.n < o.depth
                   )
                   SELECT n FROM walk
               ) s ORDER BY o.id, s.n";
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        assert_join_roundtrip(
            sql,
            &[
                "+----+---+",
                "| id | n |",
                "+----+---+",
                "| 1  | 0 |",
                "| 1  | 1 |",
                "| 2  | 0 |",
                "| 2  | 1 |",
                "| 2  | 2 |",
                "| 2  | 3 |",
                "+----+---+",
            ],
        ),
    )
    .await
    .expect("a finished binding must stay inactive")
}

#[tokio::test]
async fn roundtrip_outer_join_with_a_zero_column_row() -> Result<()> {
    use datafusion_expr::{JoinType, col};

    let ctx = SessionContext::new();
    let row = ctx.read_empty()?;
    let values = ctx
        .sql("SELECT * FROM (VALUES (7), (8)) __input_1(v)")
        .await?;
    for (left, join_type, right) in [
        (row.clone(), JoinType::Left, values.clone()),
        (values, JoinType::Right, row),
    ] {
        let plan = left
            .join_on(right, join_type, [col("__input_1.v").lt(lit(7_i64))])?
            .into_unoptimized_plan();
        let sql = plan_to_sql(&plan)?.to_string();
        let frame = ctx.sql(&sql).await?;
        assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
        datafusion::assert_batches_eq!(
            ["+---+", "| v |", "+---+", "|   |", "+---+"],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_folded_typed_nulls() -> Result<()> {
    use datafusion_expr::JoinType;

    let ctx = SessionContext::new();
    let right = ctx
        .sql(
            "SELECT * FROM (VALUES (7, true, DATE '2024-01-01', 1::DECIMAL(9, 2), NULL))
              t(v, b, d, amount, missing)",
        )
        .await?;
    let plan = ctx
        .read_empty()?
        .join_on(right, JoinType::Left, [lit(false)])?
        .into_optimized_plan()?;
    for unparser in [
        Unparser::default(),
        Unparser::new(&DuckDBDialect::new()),
        Unparser::new(&PostgreSqlDialect {}),
    ] {
        let sql = unparser.plan_to_sql(&plan)?.to_string();
        let frame = ctx.sql(&sql).await?;
        assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
        datafusion::assert_batches_eq!(
            [
                "+---+---+---+--------+---------+",
                "| v | b | d | amount | missing |",
                "+---+---+---+--------+---------+",
                "|   |   |   |        |         |",
                "+---+---+---+--------+---------+",
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn typed_nulls_in_casts() -> Result<()> {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{cast, try_cast};

    let ctx = SessionContext::new();
    let null = lit(ScalarValue::Int16(None));
    let plan = ctx
        .read_empty()?
        .select(vec![
            null.clone(),
            cast(null.clone(), DataType::Int64).alias("wide"),
            try_cast(null, DataType::Int32).alias("attempt"),
            cast(lit(ScalarValue::Null), DataType::BinaryView).is_null(),
            try_cast(
                cast(lit(ScalarValue::Null), DataType::Utf8View),
                DataType::LargeUtf8,
            ),
        ])?
        .into_unoptimized_plan();
    let sql = plan_to_sql(&plan)?.to_string();
    let frame = ctx.sql(&sql).await?;
    assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    assert!(sql.contains("CAST(NULL AS BIGINT) AS wide"), "{sql}");
    assert!(
        sql.contains("TRY_CAST(NULL AS INTEGER) AS attempt"),
        "{sql}"
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_nulls_in_explicit_casts() -> Result<()> {
    let ctx = SessionContext::new();
    for cast in ["CAST", "TRY_CAST"] {
        let query = format!(
            "SELECT {cast}(NULL AS BYTEA), {cast}(NULL AS TIMESTAMP(3)) IS NULL,
                    {cast}(NULL AS TIMESTAMP(3)[][]) AS stamps"
        );
        let frame = ctx.sql(&query).await?;
        let expected = frame.clone().collect().await?;
        let plan = frame.into_unoptimized_plan();
        let sql = plan_to_sql(&plan)?.to_string();
        let replay = ctx.sql(&sql).await?;
        assert_eq!(
            replay.schema().as_arrow(),
            plan.schema().as_arrow(),
            "{sql}"
        );
        assert_eq!(replay.collect().await?, expected, "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_varchar_nulls_in_correlated_values() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT o.k, s.v, s.label, s.note FROM (VALUES (1), (2)) o(k)
         LEFT JOIN LATERAL (
            SELECT DISTINCT ON (i.p) i.v, i.label, i.note
            FROM (VALUES (1, CAST(NULL AS VARCHAR), 3, NULL, NULL),
                         (1, CAST(NULL AS VARCHAR), 4, 'later', CAST('after' AS VARCHAR)))
                 i(k,p,v,label,note)
            WHERE i.k = o.k ORDER BY i.p, i.v
         ) s ON TRUE ORDER BY o.k";
    for views in [true, false] {
        ctx.sql(&format!(
            "SET datafusion.sql_parser.map_string_types_to_utf8view = {views}"
        ))
        .await?;
        join_roundtrip_rows(&ctx, sql).await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_arrow_typed_nulls() -> Result<()> {
    let ctx = SessionContext::new();
    for query in [
        "VALUES (arrow_cast(NULL, 'BinaryView'), arrow_cast(NULL, 'Timestamp(ms)'))",
        "VALUES (NULL, arrow_cast(NULL, 'LargeUtf8'), arrow_cast(NULL, 'Utf8')),
                ('later', arrow_cast('large', 'Utf8'), arrow_cast(NULL, 'Utf8'))",
        r#"SELECT arrow_cast(NULL, 'BinaryView') AS bytes,
                  arrow_cast(NULL, 'Timestamp(ms)') AS stamp,
                  arrow_cast(NULL, 'Utf8') AS plain,
                  arrow_cast(NULL, 'Utf8View') AS view_text,
                  arrow_cast(NULL, 'Map("entries": non-null Struct("key": non-null Utf8, "value": Int32), unsorted)') AS attributes,
                  arrow_cast(NULL, 'List(Int32)') AS missing,
                  arrow_cast(NULL, 'List(non-null Int32, field: ''points'')') AS positions,
                  arrow_cast([], 'List(Int32)') AS empty_list,
                  arrow_cast([NULL], 'List(Int32)') AS singleton,
                  arrow_cast(NULL, 'Struct("part": Int32)') AS missing_row,
                  named_struct('part', CAST(NULL AS INT)) AS present_row"#,
    ] {
        let frame = ctx.sql(query).await?;
        let expected = frame.clone().collect().await?;
        let optimized = frame.clone().into_optimized_plan()?;
        for plan in [frame.logical_plan(), &optimized] {
            let sql = plan_to_sql(plan)?.to_string();
            let replay = ctx.sql(&sql).await?;
            assert_eq!(
                replay.clone().into_optimized_plan()?.schema().as_arrow(),
                optimized.schema().as_arrow(),
                "{sql}"
            );
            assert_eq!(replay.collect().await?, expected, "{sql}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn reject_tagged_union_null() -> Result<()> {
    let ctx = SessionContext::new();
    let plan = ctx
        .sql(r#"SELECT arrow_cast(NULL, 'Union(Dense, 0: ("a": Int32), 1: ("b": Utf8))') AS v"#)
        .await?
        .into_optimized_plan()?;
    let err = plan_to_sql(&plan).unwrap_err();
    datafusion_common::assert_contains!(err.to_string(), "Unsupported scalar: Union");
    Ok(())
}

#[test]
fn reject_null_list_with_item_metadata() -> Result<()> {
    use datafusion_common::ScalarValue;
    use datafusion_expr::LogicalPlanBuilder;

    let item =
        Field::new_list_field(DataType::Int32, true).with_metadata([("unit", "items")]);
    let ty = DataType::new_list(DataType::FixedSizeList(Arc::new(item), 2), true);
    let plan = LogicalPlanBuilder::empty(true)
        .project([lit(ScalarValue::try_from(&ty)?)])?
        .build()?;
    let err = plan_to_sql(&plan).unwrap_err();
    datafusion_common::assert_contains!(
        err.to_string(),
        "Cannot represent a NULL of type"
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_filtered_zero_column_input() -> Result<()> {
    use datafusion_expr::JoinType;

    let ctx = SessionContext::new();
    let plan = ctx
        .sql("SELECT * FROM (VALUES (7), (8)) t(v)")
        .await?
        .join_on(
            ctx.read_empty()?.filter(lit(false))?,
            JoinType::Left,
            [lit(true)],
        )?
        .into_unoptimized_plan();
    let sql = plan_to_sql(&plan)?.to_string();
    let frame = ctx.sql(&sql).await?;
    assert_eq!(frame.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    datafusion::assert_batches_sorted_eq!(
        ["+---+", "| v |", "+---+", "| 7 |", "| 8 |", "+---+"],
        &frame.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_nested_cross_join_identity() -> Result<()> {
    for product in [
        "(SELECT 1) unit CROSS JOIN (VALUES (1),(3)) r(v)",
        "(VALUES (1),(3)) r(v) CROSS JOIN (SELECT 1) unit",
    ] {
        let sql = format!(
            "SELECT l.id, r.v FROM (VALUES (1),(1),(2)) l(id)
             RIGHT JOIN ({product}) ON l.id = r.v ORDER BY r.v"
        );
        assert_join_roundtrip(
            &sql,
            &[
                "+----+---+",
                "| id | v |",
                "+----+---+",
                "| 1  | 1 |",
                "| 1  | 1 |",
                "|    | 3 |",
                "+----+---+",
            ],
        )
        .await?;
        let empty = sql.replace("SELECT 1)", "SELECT 1 WHERE false)");
        assert_join_roundtrip(&empty, &["++", "++"]).await?;
    }
    Ok(())
}

async fn assert_lateral_projection(columns: &str, expected: &[&str]) -> Result<()> {
    let query = format!(
        "SELECT {columns} FROM (VALUES (1,5), (2,7), (3,5)) l(id,k)
         CROSS JOIN LATERAL (
            SELECT i.k, i.id FROM (VALUES (5,91), (7,92)) i(k,id) WHERE i.k = l.k
         ) r ORDER BY l.id"
    );
    assert_join_roundtrip(&query, expected).await
}

#[tokio::test]
async fn roundtrip_public_fields_reordered() -> Result<()> {
    assert_lateral_projection(
        "r.k, l.id, l.k, r.id",
        &[
            "+---+----+---+----+",
            "| k | id | k | id |",
            "+---+----+---+----+",
            "| 5 | 1  | 5 | 91 |",
            "| 7 | 2  | 7 | 92 |",
            "| 5 | 3  | 5 | 91 |",
            "+---+----+---+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_public_fields_retained_join() -> Result<()> {
    assert_join_roundtrip(
        "SELECT r.k, l.id, l.k, r.id FROM (VALUES (1,5), (2,7), (3,5)) l(id,k)
         CROSS JOIN LATERAL (
            SELECT i.k, i.id FROM (VALUES (5,91), (7,92)) i(k,id) WHERE i.k = l.k
         ) r
         WHERE EXISTS (SELECT 1 FROM (VALUES (5)) i(k) WHERE i.k = l.k)
         ORDER BY l.id",
        &[
            "+---+----+---+----+",
            "| k | id | k | id |",
            "+---+----+---+----+",
            "| 5 | 1  | 5 | 91 |",
            "| 5 | 3  | 5 | 91 |",
            "+---+----+---+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_public_fields_user_alias() -> Result<()> {
    assert_lateral_projection(
        "l.id, r.id, l.k AS c0",
        &[
            "+----+----+----+",
            "| id | id | c0 |",
            "+----+----+----+",
            "| 1  | 91 | 5  |",
            "| 2  | 92 | 7  |",
            "| 3  | 91 | 5  |",
            "+----+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_public_fields_explicit_aliases() -> Result<()> {
    assert_lateral_projection(
        "l.id AS left_id, r.id AS right_id",
        &[
            "+---------+----------+",
            "| left_id | right_id |",
            "+---------+----------+",
            "| 1       | 91       |",
            "| 2       | 92       |",
            "| 3       | 91       |",
            "+---------+----------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_public_fields_empty_asof() -> Result<()> {
    assert_join_roundtrip(
        "SELECT r.ts, l.k, l.ts, r.k FROM (VALUES (8,1)) l(ts,k)
         ASOF JOIN LATERAL (
            SELECT i.k, i.ts FROM (VALUES (4,2)) i(ts,k) WHERE i.k < l.k
         ) r MATCH_CONDITION (l.ts >= r.ts) WHERE false",
        &["++", "++"],
    )
    .await
}

#[tokio::test]
async fn roundtrip_public_fields_permutations() -> Result<()> {
    let ctx = join_context().await?;
    let source = "FROM (VALUES (1,5),(1,5),(2,NULL),(3,7)) __input_1(id,k)
        LEFT JOIN LATERAL (
            SELECT i.k, i.id FROM (VALUES (5,91),(7,92)) i(k,id)
            WHERE i.k = __input_1.k
        ) __cte_1 ON true";
    for columns in ["__cte_1.id", "__input_1.id", "__input_1.k AS c0"]
        .into_iter()
        .permutations(3)
    {
        for filter in ["", "WHERE __input_1.id > 0", "WHERE false"] {
            let query = format!(
                "SELECT {}, __cte_1.id AS c1 {source} {filter} ORDER BY __input_1.id",
                columns.join(", ")
            );
            join_roundtrip_rows(&ctx, &query).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_public_fields_filtered_pair() -> Result<()> {
    use datafusion_expr::{LogicalPlanBuilder, col};
    let ctx = join_context().await?;
    let pair = ctx
        .sql(
            "SELECT l.id, l.k, r.id, r.k
         FROM (VALUES (1,5), (2,7)) l(id,k)
         JOIN (VALUES (5,91), (7,92)) r(k,id) ON l.k = r.k",
        )
        .await?
        .into_unoptimized_plan();
    let plan = LogicalPlanBuilder::from(pair)
        .filter(col("l.id").gt(lit(1_i64)))?
        .project([col("r.id"), col("l.id"), col("l.k").alias("c0")])?
        .build()?;
    let sql = plan_to_sql(&plan)?.to_string();
    let df = ctx.sql(&sql).await?;
    assert_eq!(df.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    datafusion::assert_batches_eq!(
        [
            "+----+----+----+",
            "| id | id | c0 |",
            "+----+----+----+",
            "| 92 | 2  | 7  |",
            "+----+----+----+"
        ],
        &df.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_projected_lateral_owner() -> Result<()> {
    use datafusion_expr::{LogicalPlan, LogicalPlanBuilder, col};
    let ctx = join_context().await?;
    let sql = "SELECT l.id, r.id FROM (VALUES (1,5), (2,7)) l(id,k)
        CROSS JOIN LATERAL (
            SELECT i.id FROM (VALUES (5,91), (7,92)) i(k,id) WHERE i.k = l.k
        ) r";
    let LogicalPlan::Projection(mut output) = ctx.sql(sql).await?.into_unoptimized_plan()
    else {
        panic!("expected the query projection");
    };
    let LogicalPlan::Join(mut join) = Arc::unwrap_or_clone(output.input) else {
        panic!("expected the lateral join");
    };
    join.left = Arc::new(
        LogicalPlanBuilder::from(join.left)
            .project([col("l.id"), col("l.k")])?
            .build()?,
    );
    output.input = Arc::new(LogicalPlan::Join(join));
    let plan = LogicalPlan::Projection(output);
    let sql = plan_to_sql(&plan)?.to_string();
    let df = ctx.sql(&sql).await?;
    assert_eq!(df.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+",
            "| id | id |",
            "+----+----+",
            "| 1  | 91 |",
            "| 2  | 92 |",
            "+----+----+"
        ],
        &df.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_public_fields_metadata() -> Result<()> {
    use arrow::array::Int64Array;
    let ctx = join_context().await?;
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata([("origin", "request")]),
        Field::new("k", DataType::Int64, false),
    ]);
    ctx.register_batch(
        "requests",
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![5, 7])),
            ],
        )?,
    )?;
    let sql = "SELECT r.id, l.id FROM requests l
        CROSS JOIN LATERAL (
            SELECT i.id FROM (VALUES (5,91),(7,92)) i(k,id) WHERE i.k = l.k
        ) r ORDER BY l.id";
    assert_eq!(
        ctx.sql(sql).await?.schema().field(1).metadata()["origin"],
        "request"
    );
    assert_join_roundtrip_in(
        &ctx,
        sql,
        &[
            "+----+----+",
            "| id | id |",
            "+----+----+",
            "| 91 | 1  |",
            "| 92 | 2  |",
            "+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_derived_fields_hidden_bounds() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql(
        "CREATE TABLE requests AS SELECT * FROM (VALUES
         (1,10,6,7), (1,10,6,7), (2,10,6,6), (3,10,4,NULL)) l(id,ts,a,b)",
    )
    .await?;
    ctx.sql(
        "CREATE TABLE readings AS SELECT * FROM (VALUES
         (7,2,92,3), (9,3,93,2)) i(ts,v,id,unused)",
    )
    .await?;
    let sql = "SELECT l.id, r.t, r.id AS matched FROM requests l
         ASOF JOIN LATERAL (
            SELECT s.id, s.t FROM (
                SELECT i.ts AS t, i.id, i.v AS price FROM readings i WHERE i.v * 2 <= l.a
            ) s WHERE s.price * 2 < l.b
         ) r MATCH_CONDITION (l.ts >= r.t) ORDER BY l.id";
    let plan = ctx.sql(sql).await?.into_optimized_plan()?;
    let rendered = plan_to_sql(&plan)?.to_string();
    assert!(!rendered.contains("unused"), "{rendered}");
    assert_join_roundtrip_in(
        &ctx,
        sql,
        &[
            "+----+---+---------+",
            "| id | t | matched |",
            "+----+---+---------+",
            "| 1  | 9 | 93      |",
            "| 1  | 9 | 93      |",
            "| 2  | 7 | 92      |",
            "| 3  |   |         |",
            "+----+---+---------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_derived_fields_same_name() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE readings AS SELECT * FROM (VALUES (7,2), (9,3)) i(ts,v)")
        .await?;
    // Reading the scan's v instead of the projected v would select time 9.
    assert_join_roundtrip_in(
        &ctx,
        "SELECT l.id, r.ts FROM (VALUES (1,10,6)) l(id,ts,hi)
         ASOF JOIN LATERAL (
            SELECT i.ts, i.v * 2 AS v FROM readings i WHERE i.v * 2 < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts)",
        &[
            "+----+----+",
            "| id | ts |",
            "+----+----+",
            "| 1  | 7  |",
            "+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_derived_fields_empty_right() -> Result<()> {
    assert_join_roundtrip(
        "SELECT l.id, r.ts, r.tag FROM (VALUES (1,10,2), (2,10,4)) l(id,ts,hi)
         ASOF JOIN LATERAL (
            SELECT i.ts, CAST(NULL AS INT[]) AS tag FROM (VALUES (7,1), (9,3)) i(ts,v)
            WHERE false AND i.v < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id",
        &[
            "+----+----+-----+",
            "| id | ts | tag |",
            "+----+----+-----+",
            "| 1  |    |     |",
            "| 2  |    |     |",
            "+----+----+-----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_derived_fields_projection_inputs() -> Result<()> {
    use datafusion_expr::{JoinType, col, table_scan};

    let ctx = SessionContext::new();
    ctx.sql("CREATE TABLE readings AS SELECT * FROM (VALUES (7,2), (9,3)) i(ts,v)")
        .await?;
    let schema = ctx.table("readings").await?.schema().as_arrow().clone();
    let projected = table_scan(Some("readings"), &schema, Some(vec![0, 1]))?
        .project([col("ts"), (col("v") * lit(2_i64)).alias("v")])?;
    let named = projected.clone().alias("i")?;
    let joined = table_scan(Some("readings"), &schema, Some(vec![0, 1]))?
        .alias("l")?
        .join(
            named.clone().build()?,
            JoinType::Inner,
            (vec!["l.ts"], vec!["i.ts"]),
            None,
        )?
        .project([col("i.ts"), col("i.v")])?;
    for (input, key) in [
        (projected, "v"),
        (named.clone().alias("r")?, "r.v"),
        (named.project([col("i.v"), col("i.ts")])?.alias("r")?, "r.v"),
        (joined, "i.v"),
    ] {
        let plan = input.filter(col(key).lt(lit(6_i64)))?.build()?;
        let sql = plan_to_sql(&plan)?.to_string();
        let df = ctx.sql(&sql).await?;
        assert_eq!(df.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
        let rows = df.select_columns(&["ts"])?.collect().await?;
        datafusion::assert_batches_eq!(
            ["+----+", "| ts |", "+----+", "| 7  |", "+----+"],
            &rows
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_derived_fields_empty_arrow_types() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql(
        r#"CREATE TABLE readings AS SELECT 7 AS ts, 2 AS v,
        arrow_cast(NULL, 'Struct("part": List(Int32))') AS payload,
        arrow_cast(NULL, 'BinaryView') AS data, arrow_cast(NULL, 'Timestamp(ms)') AS stamp,
        named_struct('part', 5) AS required"#,
    )
    .await?;
    assert_join_roundtrip_in(
        &ctx,
        "SELECT l.id, r.payload, r.data, r.stamp, r.required FROM (VALUES (1,10,2)) l(id,ts,hi)
         ASOF JOIN LATERAL (
            SELECT * FROM readings i WHERE false AND i.v < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts)",
        &[
            "+----+---------+------+-------+----------+",
            "| id | payload | data | stamp | required |",
            "+----+---------+------+-------+----------+",
            "| 1  |         |      |       |          |",
            "+----+---------+------+-------+----------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_derived_fields_struct_key() -> Result<()> {
    let ctx = SessionContext::new();
    ctx.sql("SET datafusion.optimizer.enable_top_down_decorrelation = true")
        .await?;
    let sql = r#"SELECT o.id FROM (VALUES
            (named_struct('part', CAST(NULL AS BIGINT)), 1),
            (named_struct('part', 5), 2),
            (arrow_cast(NULL, 'Struct("part": Int64)'), 3)) o(k, id)
        WHERE EXISTS (SELECT 1 FROM (VALUES
            (named_struct('part', CAST(NULL AS BIGINT)))) i(k) WHERE i.k = o.k)"#;
    let expected = ["+----+", "| id |", "+----+", "| 1  |", "+----+"];
    assert_join_roundtrip_in(&ctx, sql, &expected).await?;
    assert_join_roundtrip(sql, &expected).await
}

#[tokio::test]
async fn roundtrip_distinct_on_signed_zero() -> Result<()> {
    let ctx = join_context().await?;
    for (ty, order, first, second) in
        [("DOUBLE", "ASC", "0", "-0"), ("FLOAT", "DESC", "-0", "0")]
    {
        let sql = format!(
            "SELECT o.id, s.v FROM (VALUES (1,1), (2,1), (3,2)) o(id,k)
             LEFT JOIN LATERAL (
                SELECT DISTINCT ON (i.p) i.v
                FROM (VALUES (1, CAST('{first}' AS {ty}), 1), (1, CAST('{second}' AS {ty}), 2),
                             (1, CAST(NULL AS {ty}), 3), (1, CAST(NULL AS {ty}), 4)) i(k,p,v)
                WHERE i.k = o.k ORDER BY i.p {order}, i.v
             ) s ON TRUE ORDER BY o.id, s.v"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &[
                "+----+---+",
                "| id | v |",
                "+----+---+",
                "| 1  | 2 |",
                "| 1  | 3 |",
                "| 2  | 2 |",
                "| 2  | 3 |",
                "| 3  |   |",
                "+----+---+",
            ],
        )
        .await?;
        join_roundtrip_rows(&ctx, &format!("{sql} LIMIT 0")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn postgres_window_over_derived_projection() -> Result<()> {
    let ctx = join_context().await?;
    for (group, order) in [("i.p", "i.p, i.v"), ("i.pos", "i.pos, i.p, i.v")] {
        let sql = format!(
            "SELECT o.id, s.pos, s.v
             FROM (VALUES (1,7), (2,7), (3,8)) o(id,k)
             LEFT JOIN LATERAL (
                 SELECT DISTINCT ON ({group}) i.v, i.pos
                 FROM (VALUES (1, 7, CAST('0' AS DOUBLE), 11),
                              (1, 7, CAST('-0' AS DOUBLE), 22)) i(pos,k,p,v)
                 WHERE o.k = i.k ORDER BY {order}
             ) s ON TRUE ORDER BY o.id"
        );
        let optimized = ctx.sql(&sql).await?.into_optimized_plan()?;
        let rendered = Unparser::new(&PostgreSqlDialect {})
            .plan_to_sql(&optimized)?
            .to_string();
        let restored = ctx.sql(&rendered).await?;
        assert_eq!(restored.schema().as_arrow(), optimized.schema().as_arrow());
        datafusion::assert_batches_eq!(
            [
                "+----+-----+----+",
                "| id | pos | v  |",
                "+----+-----+----+",
                "| 1  | 1   | 22 |",
                "| 2  | 1   | 22 |",
                "| 3  |     |    |",
                "+----+-----+----+",
            ],
            &restored.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn postgres_filter_on_window_with_two_inputs() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT o.id, s.v, s.k FROM (VALUES (1,7),(2,7),(3,8)) o(id,k)
        LEFT JOIN LATERAL (
            SELECT k, v FROM (
                SELECT a.k, b.k AS v, row_number() OVER (PARTITION BY a.k ORDER BY b.k DESC) AS n
                FROM (VALUES (7)) a(k) CROSS JOIN (VALUES (1), (2)) b(k)
            ) picked WHERE n = 1 AND k = o.k
        ) s ON TRUE ORDER BY o.id";
    let optimized = ctx.sql(sql).await?.into_optimized_plan()?;
    let rendered = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&optimized)?
        .to_string();
    let restored = ctx.sql(&rendered).await?;
    assert_eq!(restored.schema().as_arrow(), optimized.schema().as_arrow());
    datafusion::assert_batches_eq!(
        [
            "+----+---+---+",
            "| id | v | k |",
            "+----+---+---+",
            "| 1  | 2 | 7 |",
            "| 2  | 2 | 7 |",
            "| 3  |   |   |",
            "+----+---+---+",
        ],
        &restored.collect().await?
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_window_over_values() -> Result<()> {
    let ctx = join_context().await?;
    for request in ["o", "__qualify_subquery", "__qualify_subquery_1"] {
        let sql = format!(
            "SELECT {request}.column1 AS id, s.v FROM (VALUES (1),(2)) {request}(column1)
             LEFT JOIN LATERAL (
                 SELECT column1 AS v FROM (VALUES (1),(2))
                 QUALIFY row_number() OVER (ORDER BY column1) <= {request}.column1
             ) s ON TRUE ORDER BY id, s.v"
        );
        let mut frames =
            join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?;
        let plan = ctx.state().create_logical_plan(&sql).await?;
        for input in [&plan, &ctx.state().optimize(&plan)?] {
            let rendered = Unparser::new(&PostgreSqlDialect {})
                .plan_to_sql(input)?
                .to_string();
            let restored = ctx.sql(&rendered).await?;
            assert_eq!(
                restored.schema().as_arrow(),
                plan.schema().as_arrow(),
                "{rendered}"
            );
            frames.push(("PostgreSQL", restored));
        }
        for (_, frame) in frames {
            datafusion::assert_batches_eq!(
                [
                    "+----+---+",
                    "| id | v |",
                    "+----+---+",
                    "| 1  | 1 |",
                    "| 2  | 1 |",
                    "| 2  | 2 |",
                    "+----+---+",
                ],
                &frame.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_set_key_multiplicity() -> Result<()> {
    for (operation, remaining) in [("EXCEPT", 0), ("INTERSECT", 1)] {
        let sql = format!(
            "SELECT o.id, count(s.p) AS n
             FROM (VALUES (1,1), (2,1), (3,2), (4,3)) o(id,k)
             LEFT JOIN LATERAL (
                SELECT i.p FROM (VALUES (1, CAST('-0' AS DOUBLE)), (1, CAST('0' AS DOUBLE)),
                                        (2, CAST('0' AS DOUBLE))) i(k,p)
                WHERE i.k = o.k
                {operation} ALL
                SELECT j.p FROM (VALUES (CAST('0' AS DOUBLE))) j(p)
             ) s ON TRUE GROUP BY o.id ORDER BY o.id"
        );
        assert_join_roundtrip(
            &sql,
            &[
                "+----+---+",
                "| id | n |",
                "+----+---+",
                "| 1  | 1 |",
                "| 2  | 1 |",
                &format!("| 3  | {remaining} |"),
                "| 4  | 0 |",
                "+----+---+",
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_set_key_bits() -> Result<()> {
    use arrow::array::{AsArray, Float32Array, Float64Array};
    use arrow::datatypes::{Float32Type, Float64Type};
    use datafusion_expr::{col, set_operation::normalize_set_key_udf};

    let ctx = join_context().await?;
    let nan = f64::from_bits(0xfff8_0000_0000_1234);
    let values = [Some(-0.), Some(0.), Some(f64::INFINITY), Some(nan), None];
    ctx.register_batch(
        "keys",
        RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Float32Array::from_iter(values.map(|x| x.map(|v| v as f32))))
                    as _,
            ),
            ("b", Arc::new(Float64Array::from_iter(values)) as _),
        ])?,
    )?;
    let normalize = normalize_set_key_udf();
    let input = ctx.table("keys").await?.select(vec![
        normalize.call(vec![col("b")]).alias("wide"),
        normalize.call(vec![col("a")]).alias("narrow"),
    ])?;
    let sql = plan_to_sql(input.logical_plan())?.to_string();
    let restored = ctx.sql(&sql).await?;
    assert_eq!(input.schema().as_arrow(), restored.schema().as_arrow());
    let result = restored.collect().await?;
    let wide = result[0].column(0).as_primitive::<Float64Type>();
    let narrow = result[0].column(1).as_primitive::<Float32Type>();
    let expected = [Some(0.), Some(0.), Some(f64::INFINITY), Some(nan), None];
    assert!(
        wide.iter()
            .map(|x| x.map(f64::to_bits))
            .eq(expected.map(|x| x.map(f64::to_bits)))
    );
    assert!(
        narrow
            .iter()
            .map(|x| x.map(f32::to_bits))
            .eq(expected.map(|x| x.map(|v| (v as f32).to_bits())))
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_derived_fields_empty_join() -> Result<()> {
    use datafusion_expr::{EmptyRelation, LogicalPlan, LogicalPlanBuilder, col};

    let ctx = SessionContext::new();
    let pair = ctx.state().create_logical_plan(
        "SELECT a.v, b.v FROM (VALUES (CAST(1 AS INT))) a(v) CROSS JOIN (VALUES (2)) b(v)",
    ).await?;
    let plan = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::clone(pair.schema()),
    }))
    .project([col("b.v").alias("x"), col("a.v").alias("y")])?
    .build()?;
    let sql = plan_to_sql(&plan)?.to_string();
    let df = ctx.sql(&sql).await?;
    assert_eq!(df.schema().as_arrow(), plan.schema().as_arrow(), "{sql}");
    assert_eq!(df.count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn roundtrip_derived_fields_empty_left() -> Result<()> {
    assert_join_roundtrip(
        "SELECT l.id, r.ts FROM (
            SELECT * FROM (VALUES (1,10,2), (2,10,4)) t(id,ts,hi) WHERE false
         ) l ASOF JOIN LATERAL (
            SELECT i.ts FROM (VALUES (7,1), (9,3)) i(ts,v) WHERE i.v < l.hi
         ) r MATCH_CONDITION (l.ts >= r.ts)",
        &["++", "++"],
    )
    .await
}

#[tokio::test]
async fn roundtrip_join_nullable_asof_bucket() -> Result<()> {
    assert_join_roundtrip(
        "SELECT l.id, r.ts FROM (VALUES (1,8,NULL,2), (2,8,2,2), (1,8,NULL,2)) l(id,ts,bucket,lim)
         ASOF JOIN LATERAL (
            SELECT i.ts FROM (VALUES (6,NULL,1), (7,2,1)) i(ts,bucket,v)
            WHERE i.bucket IS NOT DISTINCT FROM l.bucket AND i.v < l.lim
         ) r MATCH_CONDITION (l.ts >= r.ts) ORDER BY l.id",
        &["+----+----+", "| id | ts |", "+----+----+", "| 1  | 6  |", "| 1  | 6  |", "| 2  | 7  |", "+----+----+"],
    ).await
}

#[tokio::test]
async fn roundtrip_join_set_inputs() -> Result<()> {
    for (operation, expected) in [
        ("INTERSECT", &["| 1  |   |", "| 1  |   |", "| 2  | 7 |"][..]),
        ("INTERSECT ALL", &["| 1  |   |", "| 1  |   |", "| 2  | 7 |"]),
        ("EXCEPT", &["| 3  | 8 |"]),
        ("EXCEPT ALL", &["| 1  |   |", "| 1  |   |", "| 3  | 8 |"]),
    ] {
        let sql = format!(
            "SELECT o.id, t.v FROM (VALUES (1,1), (1,1), (2,2), (3,3), (4,NULL)) o(id,k)
             CROSS JOIN LATERAL (
                SELECT s.v FROM (VALUES (1,NULL),(1,NULL),(2,7),(3,8),(NULL,9)) s(k,v)
                WHERE s.k = o.k
                {operation}
                SELECT j.v FROM (VALUES (NULL,1),(7,2),(19,3),(9,NULL)) j(v,k)
                WHERE j.k = o.k
             ) t ORDER BY o.id"
        );
        let mut rows = vec!["+----+---+", "| id | v |", "+----+---+"];
        rows.extend_from_slice(expected);
        rows.push("+----+---+");
        assert_join_roundtrip(&sql, &rows).await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_join_scalar_source() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT (SELECT COUNT(o.k)) AS n FROM (VALUES (1), (NULL), (2)) o(k)";
    // The optimizer puts the count on the nullable side of a left join.
    // Its SQL reconstruction has the same guarantee as that join.
    for (_, frame) in
        join_roundtrips(&ctx, sql, OutputNullability::LeftJoinedCount(0)).await?
    {
        datafusion::assert_batches_eq!(
            ["+---+", "| n |", "+---+", "| 2 |", "+---+"],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_tuple_membership() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.k, (o.x, o.y) NOT IN (
             SELECT i.x, i.y FROM (VALUES (1, 2, 3), (2, 4, NULL)) i(k, x, y)
             WHERE i.k = o.k
         ) AS absent
         FROM (VALUES (1, 2, 3), (2, 4, 8), (3, NULL, 1)) o(k, x, y)
         ORDER BY o.k",
        &[
            "+---+--------+",
            "| k | absent |",
            "+---+--------+",
            "| 1 | false  |",
            "| 2 |        |",
            "| 3 | true   |",
            "+---+--------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_join_marks_in_projection() -> Result<()> {
    use datafusion::optimizer::{
        Optimizer, decorrelate_predicate_subquery::DecorrelatePredicateSubquery,
    };

    let sql = "SELECT o.k, 1 NOT IN (
             SELECT i.v FROM (VALUES (1, NULL), (2, 1)) i(k, v) WHERE i.k = o.k
         ) AS absent FROM (VALUES (1), (2), (3)) o(k) ORDER BY o.k";
    let expected = [
        "+---+--------+",
        "| k | absent |",
        "+---+--------+",
        "| 1 |        |",
        "| 2 | false  |",
        "| 3 | true   |",
        "+---+--------+",
    ];
    let ctx = join_context().await?;
    assert_join_roundtrip_in(&ctx, sql, &expected).await?;

    // Isolate the predicate rule. Top-down analysis can consume this subquery
    // first, and equijoin extraction would move the keys from the filter to ON.
    let state = ctx.state();
    let optimizer =
        Optimizer::with_rules(vec![Arc::new(DecorrelatePredicateSubquery::new())]);
    let plan =
        optimizer.optimize(state.create_logical_plan(sql).await?, &state, |_, _| {})?;
    assert!(plan.display_indent().to_string().contains("LeftMark Join"));
    let generated = Unparser::default()
        .with_explicit_joins(true)
        .plan_to_sql(&plan)?
        .to_string();
    let rows = ctx.sql(&generated).await?.collect().await?;
    datafusion::assert_batches_eq!(expected, &rows);
    Ok(())
}

#[tokio::test]
async fn roundtrip_join_sibling_projections() -> Result<()> {
    use datafusion_expr::{JoinType, LogicalPlanBuilder, col};

    let ctx = SessionContext::new();
    let state = ctx.state();
    let mut plan = LogicalPlanBuilder::from(
        state
            .create_logical_plan("SELECT * FROM (VALUES (1), (2), (1)) a(k)")
            .await?,
    );
    for (name, value) in [("b", 27), ("c", 85)] {
        let input = state
            .create_logical_plan(&format!(
                "SELECT {name}.v, {name}.k FROM (VALUES (1,{value}),(2,9)) {name}(k,v)"
            ))
            .await?;
        plan = plan.join(
            input,
            JoinType::Inner,
            (vec!["a.k"], vec![format!("{name}.k")]),
            None,
        )?;
    }
    let siblings = plan.clone().project([col("c.v"), col("b.v")])?.build()?;
    let sql = Unparser::new(&PostgreSqlDialect {})
        .plan_to_sql(&siblings)?
        .to_string();
    let df = ctx.sql(&sql).await?;
    assert_eq!(
        df.schema().as_arrow(),
        siblings.schema().as_arrow(),
        "{sql}"
    );
    datafusion::assert_batches_sorted_eq!(
        [
            "+----+----+",
            "| v  | v  |",
            "+----+----+",
            "| 85 | 27 |",
            "| 85 | 27 |",
            "| 9  | 9  |",
            "+----+----+"
        ],
        &df.collect().await?
    );

    let tested = state
        .create_logical_plan("SELECT d.v FROM (VALUES (27)) d(v)")
        .await?;
    let plan = plan
        .join(tested, JoinType::LeftSemi, (vec!["b.v"], vec!["d.v"]), None)?
        .project([col("b.v").alias("x"), col("c.v").alias("y")])?
        .build()?;
    let sql = plan_to_sql(&plan)?.to_string();
    let result = ctx.sql(&sql).await?.collect().await?;
    datafusion::assert_batches_eq!(
        [
            "+----+----+",
            "| x  | y  |",
            "+----+----+",
            "| 27 | 85 |",
            "| 27 | 85 |",
            "+----+----+"
        ],
        &result
    );
    Ok(())
}

#[tokio::test]
async fn roundtrip_join_shared_projections() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.id, t.lx, t.ry
         FROM (VALUES (1, 10), (2, 20), (3, 20), (4, NULL)) o(id, k)
         LEFT JOIN LATERAL (
           WITH shared(x, y) AS MATERIALIZED (
             SELECT o.k, o.k + 1 WHERE o.k IS NOT NULL
           )
           SELECT l.x AS lx, r.y AS ry FROM shared l CROSS JOIN shared r
         ) t ON TRUE
         ORDER BY o.id",
        &[
            "+----+----+----+",
            "| id | lx | ry |",
            "+----+----+----+",
            "| 1  | 10 | 11 |",
            "| 2  | 20 | 21 |",
            "| 3  | 20 | 21 |",
            "| 4  |    |    |",
            "+----+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_join_nested_marks() -> Result<()> {
    let ctx = join_context().await?;
    let member = "o.k IN (SELECT i.v FROM (VALUES (1,1), (2,NULL), (3,7)) i(k,v)
                           WHERE i.k = o.k)";
    let present = "EXISTS (SELECT 1 FROM (VALUES (1), (3)) j(k) WHERE j.k = o.k)";
    let requests = "(VALUES (1,1), (2,2), (3,3), (4,2), (5,NULL)) o(id,k)";
    for (select, expected) in [
        (
            format!("({member}) AS mem, {present} AS present"),
            [
                "+----+-------+---------+",
                "| id | mem   | present |",
                "+----+-------+---------+",
                "| 1  | true  | true    |",
                "| 2  |       | false   |",
                "| 3  | false | true    |",
                "| 4  |       | false   |",
                "| 5  | false | false   |",
                "+----+-------+---------+",
            ],
        ),
        (
            format!("{present} AS present, ({member}) AS mem"),
            [
                "+----+---------+-------+",
                "| id | present | mem   |",
                "+----+---------+-------+",
                "| 1  | true    | true  |",
                "| 2  | false   |       |",
                "| 3  | true    | false |",
                "| 4  | false   |       |",
                "| 5  | false   | false |",
                "+----+---------+-------+",
            ],
        ),
        (
            format!(
                "CASE WHEN {member} THEN 2 WHEN {present} THEN 1 ELSE 0 END AS weight"
            ),
            [
                "+----+--------+",
                "| id | weight |",
                "+----+--------+",
                "| 1  | 2      |",
                "| 2  | 0      |",
                "| 3  | 1      |",
                "| 4  | 0      |",
                "| 5  | 0      |",
                "+----+--------+",
            ],
        ),
    ] {
        let sql = format!("SELECT o.id, {select} FROM {requests} ORDER BY o.id");
        assert_join_roundtrip_in(&ctx, &sql, &expected).await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_mark_alias_in_order_by() -> Result<()> {
    assert_join_roundtrip(
        "SELECT o.k, o.k IN (SELECT i.v FROM (VALUES (1,1),(2,NULL)) i(k,v)
                             WHERE i.k = o.k) AS mark
         FROM (VALUES (1),(2),(3)) o(k) ORDER BY mark",
        &[
            "+---+-------+",
            "| k | mark  |",
            "+---+-------+",
            "| 3 | false |",
            "| 1 | true  |",
            "| 2 |       |",
            "+---+-------+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_mark_names_in_sibling_inputs() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql(
        "CREATE TABLE y AS SELECT * FROM (VALUES (49,7,70),(59,8,80)) r(hidden,mark,id)",
    )
    .await?;
    let marked = "(SELECT o.k AS mark FROM (VALUES (1),(2)) o(k)
                   WHERE EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k=o.k) OR o.k=4) x";
    for other in [
        "(VALUES (7,70),(8,80)) y(mark,id)",
        "(SELECT r.id,r.mark FROM (VALUES (7,70),(8,80)) r(mark,id)) y",
        "y",
    ] {
        for (left, right) in [(marked, other), (other, marked)] {
            for (fields, rows) in [
                (
                    "x.mark, y.mark",
                    vec![
                        "+------+------+",
                        "| mark | mark |",
                        "+------+------+",
                        "| 1    | 7    |",
                        "| 1    | 8    |",
                        "+------+------+",
                    ],
                ),
                (
                    "x.mark, y.id, y.mark",
                    vec![
                        "+------+----+------+",
                        "| mark | id | mark |",
                        "+------+----+------+",
                        "| 1    | 70 | 7    |",
                        "| 1    | 80 | 8    |",
                        "+------+----+------+",
                    ],
                ),
                (
                    "y.mark, y.id, x.mark",
                    vec![
                        "+------+----+------+",
                        "| mark | id | mark |",
                        "+------+----+------+",
                        "| 7    | 70 | 1    |",
                        "| 8    | 80 | 1    |",
                        "+------+----+------+",
                    ],
                ),
            ] {
                let sql = format!(
                    "SELECT {fields} FROM {left} CROSS JOIN {right} ORDER BY y.mark"
                );
                assert_join_roundtrip_in(&ctx, &sql, &rows).await?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_mark_filter_and_conditional_projection() -> Result<()> {
    use arrow::array::{Array, AsArray};
    use arrow::datatypes::Int64Type;

    let ctx = join_context().await?;
    for (owner, name) in [("o", "found"), ("__input_1", "mark")] {
        for (requests, lookup, invalid) in [
            (true, true, false),
            (true, false, false),
            (false, true, false),
            (false, false, false),
            (true, true, true),
        ] {
            let first = if lookup { "bad" } else { "211" };
            let second = if invalid { "failed cast" } else { "222" };
            let sql = format!(
                "SELECT x.id, x.{name},
                    CASE WHEN x.{name} THEN 7 ELSE CAST(x.txt AS BIGINT) END AS n
                 FROM (
                     SELECT {owner}.id, {owner}.txt, {owner}.k IN (
                         SELECT i.v FROM (VALUES (1,1),(2,NULL),(3,8)) i(k,v)
                         WHERE i.k = {owner}.k AND {lookup}
                     ) AS {name}
                     FROM (VALUES (1,1,'{first}'), (2,2,'{second}'), (2,2,'{second}'),
                                  (3,3,'233'), (4,NULL,'244')) {owner}(id,k,txt)
                     WHERE {requests}
                 ) x
                 WHERE x.{name} IS NOT FALSE OR x.id <> 2 ORDER BY x.id"
            );
            let expected = match (requests, lookup) {
                (false, _) => vec![],
                (true, false) => vec![
                    (1, Some(false), 211),
                    (3, Some(false), 233),
                    (4, Some(false), 244),
                ],
                (true, true) => vec![
                    (1, Some(true), 7),
                    (2, None, 222),
                    (2, None, 222),
                    (3, Some(false), 233),
                    (4, Some(false), 244),
                ],
            };
            for (mode, df) in
                join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await?
            {
                let batches = df.collect().await;
                if invalid {
                    let err = batches.unwrap_err();
                    assert!(
                        err.to_string().contains("Cannot cast string 'failed cast'"),
                        "{err}"
                    );
                    continue;
                }
                let mut rows = Vec::new();
                for batch in batches? {
                    let ids = batch.column(0).as_primitive::<Int64Type>();
                    let marks = batch.column(1).as_boolean();
                    let numbers = batch.column(2).as_primitive::<Int64Type>();
                    assert_eq!(ids.null_count() + numbers.null_count(), 0);
                    rows.extend((0..batch.num_rows()).map(|row| {
                        (
                            ids.value(row),
                            marks.is_valid(row).then(|| marks.value(row)),
                            numbers.value(row),
                        )
                    }));
                }
                assert_eq!(rows, expected, "{mode}: {sql}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_mark_filters_retain_both_inputs() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE probe AS SELECT * FROM (VALUES (3),(4)) t(k)")
        .await?;
    ctx.sql("CREATE TABLE typed_probe AS SELECT * FROM (VALUES ('4')) t(s)")
        .await?;
    for (lookup, filter) in [
        ("(VALUES (4)) i(k)", "i.k = b.mark"),
        ("typed_probe i", "CAST(i.s AS BIGINT) = b.mark"),
        ("(VALUES (3),(4)) i(k)", "i.k = b.mark AND i.k > 3"),
        ("probe i", "i.k = b.mark AND i.k > 3"),
    ] {
        let sql = format!(
            "SELECT b.mark, a.__mark_1, a.mark FROM (VALUES (1,11),(2,22)) a(mark,__mark_1)
             CROSS JOIN (VALUES (3),(4)) b(mark)
             WHERE EXISTS (SELECT 1 FROM (VALUES (1)) i(k) WHERE i.k = a.mark)
                OR EXISTS (SELECT 1 FROM {lookup} WHERE {filter})
             ORDER BY a.mark, b.mark"
        );
        assert_join_roundtrip_in(
            &ctx,
            &sql,
            &[
                "+------+----------+------+",
                "| mark | __mark_1 | mark |",
                "+------+----------+------+",
                "| 3    | 11       | 1    |",
                "| 4    | 11       | 1    |",
                "| 4    | 22       | 2    |",
                "+------+----------+------+",
            ],
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_filtered_projection_owners() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE lookup AS SELECT * FROM (VALUES ('4')) t(s)")
        .await?;
    let source =
        "FROM (VALUES (1), (1), (2)) a(mark) CROSS JOIN (VALUES (3), (4)) b(mark)";
    for (first, second, rows) in [
        (
            "a",
            "b",
            [
                "| 1    | 3    |",
                "| 1    | 3    |",
                "| 1    | 4    |",
                "| 1    | 4    |",
                "| 2    | 4    |",
            ],
        ),
        (
            "b",
            "a",
            [
                "| 3    | 1    |",
                "| 3    | 1    |",
                "| 4    | 1    |",
                "| 4    | 1    |",
                "| 4    | 2    |",
            ],
        ),
    ] {
        let query = format!(
            "SELECT {first}.mark, {second}.mark FROM (
               SELECT a.mark, b.mark, EXISTS (
                 SELECT 1 FROM lookup i WHERE CAST(i.s AS BIGINT) = b.mark
               ) AS m {source}
             ) WHERE a.mark=1 OR m ORDER BY a.mark, b.mark"
        );
        let mut expected = vec!["+------+------+", "| mark | mark |", "+------+------+"];
        expected.extend(rows);
        expected.push("+------+------+");
        assert_join_roundtrip_in(&ctx, &query, &expected).await?;
        assert_join_roundtrip_in(&ctx, &format!("{query} LIMIT 0"), &["++", "++"])
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_projection_between_marks() -> Result<()> {
    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE lookup AS SELECT * FROM (VALUES ('4')) t(s)")
        .await?;
    assert_join_roundtrip_in(
        &ctx,
        "SELECT a.mark, b.mark, a.__mark_1 FROM (VALUES (1,11), (2,22)) a(mark,__mark_1)
         CROSS JOIN (VALUES (3), (4)) b(mark)
         WHERE (a.mark=1 OR EXISTS (SELECT 1 FROM lookup i WHERE CAST(i.s AS BIGINT)=b.mark))
           AND (b.mark=3 OR EXISTS (SELECT 1 FROM (VALUES (2)) i(k) WHERE i.k=a.mark))
         ORDER BY a.mark, b.mark",
        &["+------+------+----------+", "| mark | mark | __mark_1 |", "+------+------+----------+",
          "| 1    | 3    | 11       |", "| 2    | 4    | 22       |", "+------+------+----------+"],
    ).await
}

#[tokio::test]
async fn roundtrip_asof_scan_outputs() -> Result<()> {
    use datafusion_expr::{AsOfMatch, LogicalPlan, Operator, col, table_scan};
    let ctx = join_context().await?;
    for (name, values) in [
        ("requests", "(10,1,2,55)"),
        ("readings", "(7,91,1,77), (9,92,3,88)"),
    ] {
        ctx.sql(&format!(
            "CREATE TABLE {name} AS SELECT * FROM (VALUES {values}) t(ts,id,v,hidden)"
        ))
        .await?;
    }
    let schema = ctx.table("requests").await?.schema().as_arrow().clone();
    for (left, right) in [(None, Some(vec![1, 0, 2])), (Some(vec![1, 0, 2]), None)] {
        let logical = table_scan(Some("requests"), &schema, left)?
            .asof_join_on(
                table_scan(Some("readings"), &schema, right)?.build()?,
                None,
                col("requests.ts").gt_eq(col("readings.ts")),
            )?
            .build()?;
        let LogicalPlan::AsOfJoin(join) = logical else {
            unreachable!()
        };
        let bound = AsOfMatch::new(col("requests.v"), Operator::Gt, col("readings.v"));
        for (bounds, value) in [(Arc::from([]), 92), (Arc::from([bound]), 91)] {
            let plan = LogicalPlan::AsOfJoin(join.clone().with_bounds(bounds)?);
            let sql = plan_to_sql(&plan)?.to_string();
            let frame = ctx.sql(&sql).await?;
            assert_output_schema(
                "ASOF",
                &sql,
                plan.schema().as_arrow(),
                frame.schema().as_arrow(),
            );
            let projected = frame.select(vec![
                col("requests.id").alias("request"),
                col("readings.id").alias("reading"),
            ])?;
            datafusion::assert_batches_eq!(
                [
                    "+---------+---------+",
                    "| request | reading |",
                    "+---------+---------+",
                    &format!("| 1       | {value}      |"),
                    "+---------+---------+"
                ],
                &projected.collect().await?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_asof_lookup_alias() -> Result<()> {
    use arrow::array::{ArrayRef, Int64Array};
    use datafusion_expr::{AsOfMatch, LogicalPlan, LogicalPlanBuilder, Operator, col};

    let ctx = join_context().await?;
    ctx.sql("CREATE TABLE a AS SELECT * FROM (VALUES (10,3)) t(ts,v)")
        .await?;
    ctx.sql("CREATE TABLE i AS SELECT * FROM (VALUES (7,2,71),(9,4,91)) t(ts,v,hidden)")
        .await?;
    ctx.sql("CREATE TABLE j AS SELECT * FROM (VALUES (11)) t(other)")
        .await?;
    for extra in ["", ", i.hidden"] {
        let right = ctx
            .sql(&format!(
                "SELECT j.other, i.ts, i.v{extra} FROM i CROSS JOIN j"
            ))
            .await?
            .into_unoptimized_plan();
        let plan =
            LogicalPlanBuilder::from(ctx.table("a").await?.into_unoptimized_plan())
                .asof_join_on(right, None, col("a.ts").gt_eq(col("i.ts")))?
                .build()?;
        let LogicalPlan::AsOfJoin(join) = plan else {
            unreachable!()
        };
        let bound = AsOfMatch::new(col("a.v"), Operator::Gt, col("i.v"));
        let plan = LogicalPlan::AsOfJoin(join.with_bounds(Arc::from([bound]))?);
        let sql = Unparser::new(&PostgreSqlDialect {})
            .plan_to_sql(&plan)?
            .to_string();
        let frame = ctx.sql(&sql).await?;
        assert_output_schema(
            "bounded ASOF",
            &sql,
            plan.schema().as_arrow(),
            frame.schema().as_arrow(),
        );
        // The latest reading fails the bound. The other input contributes
        // 11 before the winning timestamp, even when a field is hidden.
        let values = if extra.is_empty() {
            vec![10, 3, 11, 7, 2]
        } else {
            vec![10, 3, 11, 7, 2, 71]
        };
        let schema = plan.schema().inner();
        let expected = RecordBatch::try_new(
            Arc::clone(schema),
            values
                .into_iter()
                .map(|value| Arc::new(Int64Array::from(vec![value])) as ArrayRef)
                .collect(),
        )?;
        let actual = arrow::compute::concat_batches(schema, &frame.collect().await?)?;
        assert_output_values("bounded ASOF", &sql, &expected, &actual);
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_asof_derived_owners() -> Result<()> {
    assert_join_roundtrip(
        "SELECT a.id, b.id, r.id, a.ts, r.ts FROM (
           SELECT a.id,b.id,a.ts,a.v FROM (VALUES (10,1,2),(10,2,4)) a(ts,id,v)
           CROSS JOIN (VALUES (101),(102)) b(id) ORDER BY a.id,b.id LIMIT 3
         ) ASOF JOIN LATERAL (
           SELECT i.id,i.ts FROM (VALUES (7,91,1),(9,92,3)) i(ts,id,v) WHERE i.v<a.v
         ) r MATCH_CONDITION (a.ts >= r.ts) ORDER BY a.id,b.id",
        &[
            "+----+-----+----+----+----+",
            "| id | id  | id | ts | ts |",
            "+----+-----+----+----+----+",
            "| 1  | 101 | 91 | 10 | 7  |",
            "| 1  | 102 | 91 | 10 | 7  |",
            "| 2  | 101 | 92 | 10 | 9  |",
            "+----+-----+----+----+----+",
        ],
    )
    .await?;
    assert_join_roundtrip(
        "SELECT a.id,i.id,j.id,a.ts,i.ts FROM (VALUES (10,1,2),(10,2,4)) a(ts,id,v)
         ASOF JOIN LATERAL (
           SELECT j.id,i.ts,i.id FROM (VALUES (7,91,1),(9,92,3)) i(ts,id,v)
           CROSS JOIN (VALUES (111)) j(id) WHERE i.v<a.v
         ) MATCH_CONDITION (a.ts >= i.ts) ORDER BY a.id",
        &[
            "+----+----+-----+----+----+",
            "| id | id | id  | ts | ts |",
            "+----+----+-----+----+----+",
            "| 1  | 91 | 111 | 10 | 7  |",
            "| 2  | 92 | 111 | 10 | 9  |",
            "+----+----+-----+----+----+",
        ],
    )
    .await
}

#[tokio::test]
async fn roundtrip_nested_full_join_outputs() -> Result<()> {
    let ctx = join_context().await?;
    let sql = "SELECT o.k, j.lv, j.rv FROM (VALUES (0), (1)) o(k)
        CROSS JOIN LATERAL (
            SELECT l.v AS lv, r.v AS rv
            FROM (SELECT v FROM (VALUES (0,1),(0,1),(0,2)) l(k,v) WHERE l.k=o.k) l
            FULL JOIN (VALUES (1),(3)) r(v)
              ON EXISTS (SELECT 1 FROM (VALUES (1,1)) p(lv,rv)
                         WHERE p.lv=l.v AND p.rv=r.v)
        ) j";
    for (_, frame) in join_roundtrips(&ctx, sql, OutputNullability::Unchanged).await? {
        datafusion::assert_batches_sorted_eq!(
            [
                "+---+----+----+",
                "| k | lv | rv |",
                "+---+----+----+",
                "| 0 |    | 3  |",
                "| 0 | 1  | 1  |",
                "| 0 | 1  | 1  |",
                "| 0 | 2  |    |",
                "| 1 |    | 1  |",
                "| 1 |    | 3  |",
                "+---+----+----+",
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn roundtrip_union_mark_owners() -> Result<()> {
    let ctx = join_context().await?;
    let source = "FROM (
        SELECT a.mark,b.mark, EXISTS (SELECT 1 FROM (VALUES (4)) i(k) WHERE i.k=b.mark) AS m
        FROM (VALUES (1),(2)) a(mark) CROSS JOIN (VALUES (3),(4)) b(mark)
    ) WHERE a.mark=1 OR m";
    let sql =
        format!("SELECT a.mark,b.mark {source} UNION ALL SELECT b.mark,a.mark {source}");
    for (_, frame) in join_roundtrips(&ctx, &sql, OutputNullability::Unchanged).await? {
        datafusion::assert_batches_sorted_eq!(
            [
                "+------+--------+",
                "| mark | mark_1 |",
                "+------+--------+",
                "| 1    | 3      |",
                "| 1    | 4      |",
                "| 2    | 4      |",
                "| 3    | 1      |",
                "| 4    | 1      |",
                "| 4    | 2      |",
                "+------+--------+"
            ],
            &frame.collect().await?
        );
    }
    Ok(())
}
