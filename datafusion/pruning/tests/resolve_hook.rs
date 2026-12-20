// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A source-defined resolver that answers the leaves of a predicate with the
//! [`StatisticsResolver::resolve`] hook.
//!
//! | Column  | Type   | Statistics                                             |
//! |---------|--------|--------------------------------------------------------|
//! | `attrs` | Utf8   | Null counts, and a serialized key filter per container |
//! | `ts`    | Int64  | Min, max, null counts                                  |
//!
//! The key filter is a comma-separated list of keys. A NULL filter means that
//! the container has no filter.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int64Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Column, Result, ScalarValue};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_expr_common::operator::Operator;
use datafusion_physical_expr::ScalarFunctionExpr;
use datafusion_physical_expr::expressions::{
    self as phys, BinaryExpr, IsNullExpr, NotExpr,
};
use datafusion_physical_plan::PhysicalExpr;
use datafusion_pruning::{
    ColumnResolver, PruningPredicate, PruningPredicateBuilder, ResolveContext, Resolved,
    StandardStatistic, StatisticsProvider, StatisticsResolver, standard,
};

/// `json_key_present(attrs, key)` in the user predicate, and
/// `bloom_contains(filter, key)` in the pruning predicate. The second counts
/// the containers that it checks.
#[derive(Debug)]
struct TestUdf {
    name: &'static str,
    signature: Signature,
    rows_seen: Arc<AtomicUsize>,
}

impl PartialEq for TestUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}
impl Eq for TestUdf {}
impl std::hash::Hash for TestUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state)
    }
}

impl ScalarUDFImpl for TestUdf {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(key))) = &args.args[1] else {
            unreachable!("the key is a string literal")
        };
        let filters = args.args[0].to_array(args.number_rows)?;
        self.rows_seen.fetch_add(filters.len(), Ordering::SeqCst);
        let filters = filters.as_binary::<i32>();
        let result: BooleanArray = filters
            .iter()
            .map(|filter| {
                filter.map(|filter| {
                    std::str::from_utf8(filter)
                        .unwrap()
                        .split(',')
                        .any(|k| k == key)
                })
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

fn udf(name: &'static str, rows_seen: &Arc<AtomicUsize>) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::from(TestUdf {
        name,
        signature: Signature::any(2, Volatility::Immutable),
        rows_seen: Arc::clone(rows_seen),
    }))
}

fn call(fun: Arc<ScalarUDF>, args: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    let name = fun.name().to_string();
    Arc::new(ScalarFunctionExpr::new(
        &name,
        fun,
        args,
        Arc::new(Field::new(name.clone(), DataType::Boolean, true)),
        Arc::new(ConfigOptions::default()),
    ))
}

#[derive(Debug, Clone, PartialEq)]
enum JsonStat {
    Standard(StandardStatistic<Column>),
    /// The serialized key filter of a JSON column, one `Binary` per container.
    KeyFilter(Column),
}

impl From<StandardStatistic<Column>> for JsonStat {
    fn from(stat: StandardStatistic<Column>) -> Self {
        Self::Standard(stat)
    }
}

struct JsonResolver {
    bloom_contains: Arc<ScalarUDF>,
}

impl JsonResolver {
    /// `(attrs, 'k')` if `expr` is `json_key_present(attrs, 'k')`.
    fn json_key_present(
        expr: &Arc<dyn PhysicalExpr>,
    ) -> Option<(Column, Arc<dyn PhysicalExpr>)> {
        let func = expr.downcast_ref::<ScalarFunctionExpr>()?;
        if func.name() != "json_key_present" {
            return None;
        }
        let column = ColumnResolver::column_key(&func.args()[0])?;
        func.args()[1].downcast_ref::<phys::Literal>()?;
        Some((column, Arc::clone(&func.args()[1])))
    }
}

impl StatisticsResolver for JsonResolver {
    type Key = Column;
    type Stat = JsonStat;

    fn resolve(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &mut ResolveContext<'_, JsonStat>,
    ) -> Option<Resolved> {
        // As a predicate: ask the key filter.
        if let Some((column, key)) = Self::json_key_present(expr) {
            let filter = ctx.register(
                JsonStat::KeyFilter(column.clone()),
                format!("{}_key_filter", column.name),
                DataType::Binary,
            );
            return Some(Resolved::may_match(call(
                Arc::clone(&self.bloom_contains),
                vec![filter, key],
            )));
        }
        // As the operand of IS NULL: the function is NULL exactly when its
        // JSON column is NULL, so use the null count of the column.
        if let Some(is_null) = expr.downcast_ref::<IsNullExpr>()
            && let Some(func) = is_null.arg().downcast_ref::<ScalarFunctionExpr>()
            && Self::json_key_present(is_null.arg()).is_some()
        {
            return standard::is_null(
                &func.args()[0],
                false,
                &ColumnResolver::column_key,
                ctx,
            );
        }
        standard::resolve(expr, &ColumnResolver::column_key, ctx)
    }

    fn key(&self, expr: &Arc<dyn PhysicalExpr>) -> Option<Column> {
        ColumnResolver::column_key(expr)
    }

    fn standard(&self, stat: StandardStatistic<Column>) -> Option<Self::Stat> {
        Some(stat.into())
    }
}

struct JsonStats {
    filters: Vec<Option<&'static str>>,
    attrs_null_counts: Vec<u64>,
    ts_max: Vec<i64>,
}

impl StatisticsProvider<JsonStat> for JsonStats {
    fn container_count(&self) -> usize {
        self.filters.len()
    }

    fn statistic(&self, stat: &JsonStat) -> Option<ArrayRef> {
        let n = self.filters.len();
        Some(match stat {
            JsonStat::KeyFilter(c) if c.name == "attrs" => Arc::new(
                self.filters
                    .iter()
                    .map(|f| f.map(str::as_bytes))
                    .collect::<BinaryArray>(),
            ),
            JsonStat::Standard(StandardStatistic::NullCount(c)) if c.name == "attrs" => {
                Arc::new(UInt64Array::from(self.attrs_null_counts.clone()))
            }
            JsonStat::Standard(StandardStatistic::NullCount(c)) if c.name == "ts" => {
                Arc::new(UInt64Array::from(vec![0; n]))
            }
            JsonStat::Standard(StandardStatistic::RowCount) => {
                Arc::new(UInt64Array::from(vec![10; n]))
            }
            JsonStat::Standard(StandardStatistic::Min(c)) if c.name == "ts" => {
                Arc::new(Int64Array::from(vec![0; n]))
            }
            JsonStat::Standard(StandardStatistic::Max(c)) if c.name == "ts" => {
                Arc::new(Int64Array::from(self.ts_max.clone()))
            }
            _ => return None,
        })
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("attrs", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
    ]))
}

struct Fixture {
    json_key_present: Arc<ScalarUDF>,
    bloom_rows_seen: Arc<AtomicUsize>,
    resolver: JsonResolver,
}

fn fixture() -> Fixture {
    let unused = Arc::new(AtomicUsize::new(0));
    let bloom_rows_seen = Arc::new(AtomicUsize::new(0));
    Fixture {
        json_key_present: udf("json_key_present", &unused),
        resolver: JsonResolver {
            bloom_contains: udf("bloom_contains", &bloom_rows_seen),
        },
        bloom_rows_seen,
    }
}

impl Fixture {
    /// `json_key_present(attrs, 'k')`
    fn key_present(&self) -> Arc<dyn PhysicalExpr> {
        call(
            Arc::clone(&self.json_key_present),
            vec![
                Arc::new(phys::Column::new("attrs", 0)),
                phys::lit(ScalarValue::Utf8(Some("k".into()))),
            ],
        )
    }

    fn build(&self, expr: Arc<dyn PhysicalExpr>) -> PruningPredicate<JsonStat> {
        PruningPredicateBuilder::new()
            .with_file_schema(schema())
            .with_resolver(&self.resolver)
            .try_build(expr)
            .unwrap()
    }
}

/// `ts > value`
fn ts_gt(value: i64) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(
        Arc::new(phys::Column::new("ts", 1)),
        Operator::Gt,
        phys::lit(value),
    ))
}

fn stats_of(predicate: &PruningPredicate<JsonStat>) -> Vec<JsonStat> {
    predicate.required_statistics().cloned().collect()
}

#[test]
fn custom_leaf_in_or_with_min_max_branch() {
    let f = fixture();
    // json_key_present(attrs, 'k') OR ts > 100
    let expr = Arc::new(BinaryExpr::new(f.key_present(), Operator::Or, ts_gt(100)));
    let predicate = f.build(expr);
    assert_eq!(
        predicate.predicate_expr().to_string(),
        "bloom_contains(attrs_key_filter@0, k) OR ts_null_count@2 != row_count@3 AND ts_max@1 > 100"
    );
    let stats = JsonStats {
        //        no k      k          no k       no filter
        filters: vec![Some("a"), Some("k,b"), Some("a"), None],
        attrs_null_counts: vec![0; 4],
        ts_max: vec![50, 50, 200, 50],
    };
    assert_eq!(predicate.prune(&stats).unwrap(), [false, true, true, true]);
}

#[test]
fn same_function_as_predicate_and_as_is_null_operand() {
    let f = fixture();
    let as_predicate = f.build(f.key_present());
    assert_eq!(
        stats_of(&as_predicate),
        [JsonStat::KeyFilter(Column::from_name("attrs"))]
    );

    let as_operand = f.build(Arc::new(IsNullExpr::new(f.key_present())));
    assert_eq!(
        as_operand.predicate_expr().to_string(),
        "attrs_null_count@0 > 0"
    );
    assert_eq!(
        stats_of(&as_operand),
        [
            JsonStat::Standard(StandardStatistic::NullCount(Column::from_name("attrs"))),
            JsonStat::Standard(StandardStatistic::RowCount),
        ]
    );
    let stats = JsonStats {
        filters: vec![Some("k"), Some("k")],
        attrs_null_counts: vec![0, 3],
        ts_max: vec![0, 0],
    };
    assert_eq!(as_operand.prune(&stats).unwrap(), [false, true]);
}

#[test]
fn not_of_leaf_without_all_match_is_unknown() {
    let f = fixture();
    let predicate = f.build(Arc::new(NotExpr::new(f.key_present())));
    // The builder rolls back the statistics of the unused child.
    assert!(predicate.always_true());
    assert_eq!(stats_of(&predicate), []);

    // `standard::is_null` has `all_match`: `NOT (f IS NULL)` prunes a
    // container where every row is NULL.
    let predicate = f.build(Arc::new(NotExpr::new(Arc::new(IsNullExpr::new(
        f.key_present(),
    )))));
    assert_eq!(
        predicate.predicate_expr().to_string(),
        "attrs_null_count@0 != row_count@1"
    );
    let stats = JsonStats {
        filters: vec![None, None],
        attrs_null_counts: vec![10, 3],
        ts_max: vec![0, 0],
    };
    assert_eq!(predicate.prune(&stats).unwrap(), [false, true]);
}

#[test]
fn min_max_term_short_circuits_the_bloom_term() {
    let f = fixture();
    let stats = JsonStats {
        filters: vec![Some("k"); 10],
        attrs_null_counts: vec![0; 10],
        // Only container 0 can hold `ts > 100`.
        ts_max: vec![200, 50, 50, 50, 50, 50, 50, 50, 50, 50],
    };

    // ts > 100 AND json_key_present(attrs, 'k')
    let expr = Arc::new(BinaryExpr::new(ts_gt(100), Operator::And, f.key_present()));
    let predicate = f.build(expr);
    assert_eq!(
        predicate.predicate_expr().to_string(),
        "ts_null_count@1 != row_count@2 AND ts_max@0 > 100 AND bloom_contains(attrs_key_filter@3, k)"
    );
    let keep = predicate.prune(&stats).unwrap();
    assert_eq!(
        keep,
        [
            true, false, false, false, false, false, false, false, false, false
        ]
    );
    assert_eq!(f.bloom_rows_seen.load(Ordering::SeqCst), 1);

    // Without the min/max term, the filter checks every container.
    f.bloom_rows_seen.store(0, Ordering::SeqCst);
    f.build(f.key_present()).prune(&stats).unwrap();
    assert_eq!(f.bloom_rows_seen.load(Ordering::SeqCst), 10);
}
