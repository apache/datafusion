// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::oracle::{
    Aggregate, Comparison, Expr, Join, Output, Projection, Quantifier, Query, Relation,
    Row, Type, Value,
};

pub(super) const SEEDS: std::ops::Range<u64> = 0..64;

#[derive(Debug, Clone, Copy)]
pub(super) enum Shape {
    Exists,
    Count,
    IntersectAll,
    GuardedSetCount,
    GuardedScalar,
    NotInLeftJoin,
    NotInDerivedTable,
    ScalarSlice,
    CountElseExists,
    ScalarElseExists,
}

#[derive(Debug, Clone)]
pub(super) struct Inputs {
    tables: [Vec<Row>; 3],
}

impl Inputs {
    pub(super) fn generate(seed: u64) -> Self {
        let mut state = seed;
        let mut pick = |bound| {
            // Fixed arithmetic keeps seed receipts reproducible across toolchains.
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 32) % bound
        };
        let tables = [2, 1, 1].map(|width| {
            (0..pick(6))
                .map(|_| {
                    (0..width)
                        .map(|_| {
                            Value::Int(match pick(4) {
                                0 => None,
                                1 => Some(-1),
                                2 => Some(0),
                                _ => Some(1),
                            })
                        })
                        .collect()
                })
                .collect()
        });
        Self { tables }
    }

    pub(super) fn generate_composition(seed: u64) -> Self {
        let mut inputs = Self::generate(seed);
        let [outer, left, right] = &mut inputs.tables;
        match seed % 4 {
            0 => {
                // Make the set's duplicate count observable after the guard.
                let key = [None, Some(-1), Some(0), Some(1)][(seed / 4 % 4) as usize];
                outer.push(vec![Value::Int(key), Value::Int(Some(1))]);
                outer.push(vec![Value::Int(key), Value::Int(Some(1))]);
                left.extend([vec![Value::Int(key)], vec![Value::Int(key)]]);
                right.extend([vec![Value::Int(key)], vec![Value::Int(key)]]);
            }
            1 => outer.push(vec![Value::Int(Some(2)), Value::Int(Some(1))]),
            2 => {
                // A skipped scalar must ignore a binding that would return two rows.
                outer.push(vec![Value::Int(Some(2)), Value::Int(Some(0))]);
                left.extend([vec![Value::Int(Some(2))], vec![Value::Int(Some(2))]]);
            }
            _ => {}
        }
        inputs
    }

    pub(super) fn smaller(&self) -> Vec<Self> {
        let mut candidates = Vec::new();
        for (table, rows) in self.tables.iter().enumerate() {
            for (row, values) in rows.iter().enumerate() {
                let mut candidate = self.clone();
                candidate.tables[table].remove(row);
                candidates.push(candidate);
                for (slot, value) in values.iter().enumerate() {
                    if *value != Value::Int(None) {
                        let mut candidate = self.clone();
                        candidate.tables[table][row][slot] = Value::Int(None);
                        candidates.push(candidate);
                    }
                }
            }
        }
        candidates
    }

    pub(super) fn query(&self, shape: Shape) -> Query {
        let [outer, inner, right] = &self.tables;
        let on_key = |op| compare(op, (0, 0), (1, 0));
        let matching =
            |input, op| select(input, Some(on_key(op)), vec![Expr::int_col(0, 0)]);
        let count_rows = |input, filter| Relation::Select {
            input: Box::new(input),
            filter,
            projection: Projection::Aggregate {
                by: vec![],
                values: vec![Aggregate::CountRows],
            },
        };
        let outer = values(2, outer.clone());
        let inner = values(1, inner.clone());
        let outer_columns = vec![Expr::int_col(0, 0), Expr::int_col(0, 1)];
        let relation = match shape {
            Shape::Exists => {
                let exists = matching(inner, Comparison::Equal);
                select(outer, Some(Expr::Exists(Box::new(exists))), outer_columns)
            }
            Shape::Count => {
                let count = count_rows(inner, Some(on_key(Comparison::Equal)));
                project_result(outer, outer_columns, Expr::Scalar(Box::new(count)))
            }
            Shape::IntersectAll => Relation::IntersectAll(
                Box::new(inner),
                Box::new(values(1, right.clone())),
            ),
            Shape::GuardedSetCount => {
                let matches = Relation::IntersectAll(
                    Box::new(matching(inner, Comparison::NullSafeEqual)),
                    Box::new(matching(
                        values(1, right.clone()),
                        Comparison::NullSafeEqual,
                    )),
                );
                let count = count_rows(matches, None);
                project_result(outer, outer_columns, guarded_scalar(count))
            }
            Shape::GuardedScalar => {
                let inner = matching(inner, Comparison::Equal);
                project_result(outer, outer_columns, guarded_scalar(inner))
            }
            Shape::CountElseExists | Shape::ScalarElseExists => {
                let scalar = if matches!(shape, Shape::CountElseExists) {
                    count_rows(inner, Some(on_key(Comparison::NullSafeEqual)))
                } else {
                    matching(inner, Comparison::NullSafeEqual)
                };
                let exists = matching(values(1, right.clone()), Comparison::Equal);
                let result = guarded(
                    equals_one(Expr::Scalar(Box::new(scalar))),
                    Expr::Exists(Box::new(exists)),
                );
                project_result(outer, outer_columns, result)
            }
            Shape::NotInLeftJoin => {
                let join = Relation::Join {
                    left: Box::new(inner),
                    right: Box::new(values(1, right.clone())),
                    kind: Join::Left,
                    on: Expr::And(
                        Box::new(compare(Comparison::Equal, (0, 0), (0, 1))),
                        Box::new(compare(Comparison::NullSafeEqual, (0, 1), (1, 0))),
                    ),
                };
                let selected = select(join, None, vec![Expr::int_col(0, 1)]);
                project_result(
                    outer,
                    outer_columns,
                    Expr::Quantified {
                        comparison: Comparison::NotEqual,
                        value: Box::new(Expr::int_col(0, 1)),
                        quantifier: Quantifier::All,
                        input: Box::new(selected),
                    },
                )
            }
            Shape::NotInDerivedTable => {
                // Use the two-column table on the right. The derived table
                // names its first output c0, hiding the original filter key.
                let candidates = select(
                    outer,
                    Some(on_key(Comparison::NullSafeEqual)),
                    vec![Expr::int_col(0, 1)],
                );
                let projected = select(candidates, None, vec![Expr::int_col(0, 0)]);
                let predicate = Expr::Quantified {
                    comparison: Comparison::NotEqual,
                    value: Box::new(Expr::int_col(0, 0)),
                    quantifier: Quantifier::All,
                    input: Box::new(projected),
                };
                select(inner, Some(predicate), vec![Expr::int_col(0, 0)])
            }
            Shape::ScalarSlice => {
                let slice = Relation::Slice {
                    input: Box::new(matching(inner, Comparison::NotEqual)),
                    order_by: vec![0],
                    offset: 1,
                    fetch: 1,
                };
                project_result(outer, outer_columns, Expr::Scalar(Box::new(slice)))
            }
        };
        Query {
            relation,
            order_by: vec![],
        }
    }

    fn intersection_by_occurrence(&self) -> Output {
        let [_, left, right] = &self.tables;
        let mut unmatched = right.clone();
        let mut result = Vec::new();
        for row in left {
            if let Some(position) =
                unmatched.iter().position(|candidate| row == candidate)
            {
                unmatched.remove(position);
                result.push(row.clone());
            }
        }
        Output::from_rows(result, false)
    }

    fn intersection_disagrees(&self) -> bool {
        self.query(Shape::IntersectAll).evaluate().result
            != Ok(self.intersection_by_occurrence())
    }
}

fn compare(op: Comparison, left: (usize, usize), right: (usize, usize)) -> Expr {
    Expr::Compare(
        op,
        Box::new(Expr::int_col(left.0, left.1)),
        Box::new(Expr::int_col(right.0, right.1)),
    )
}

fn equals_one(expr: Expr) -> Expr {
    Expr::Compare(
        Comparison::Equal,
        Box::new(expr),
        Box::new(Expr::Literal(Value::Int(Some(1)))),
    )
}

fn guarded(then: Expr, otherwise: Expr) -> Expr {
    Expr::Case {
        when: Box::new(equals_one(Expr::int_col(0, 1))),
        then: Box::new(then),
        otherwise: Box::new(otherwise),
    }
}

fn guarded_scalar(input: Relation) -> Expr {
    guarded(
        Expr::Scalar(Box::new(input)),
        Expr::Literal(Value::Int(Some(-1))),
    )
}

fn project_result(input: Relation, mut columns: Vec<Expr>, result: Expr) -> Relation {
    columns.push(result);
    select(input, None, columns)
}

pub(super) fn values(width: usize, rows: Vec<Row>) -> Relation {
    Relation::Values {
        types: vec![Type::Int; width],
        rows,
    }
}

pub(super) fn select(
    input: Relation,
    filter: Option<Expr>,
    expressions: Vec<Expr>,
) -> Relation {
    Relation::Select {
        input: Box::new(input),
        filter,
        projection: Projection::Expressions(expressions),
    }
}

#[test]
fn generated_intersect_all_matches_occurrence_pairing() {
    for seed in SEEDS {
        let mut input = Inputs::generate(seed);
        if input.intersection_disagrees() {
            while let Some(smaller) = input
                .smaller()
                .into_iter()
                .find(Inputs::intersection_disagrees)
            {
                input = smaller;
            }
            let query = input.query(Shape::IntersectAll);
            panic!(
                "seed {seed}\n{};\nexpected: {:?}\nactual: {:?}",
                query.sql(),
                input.intersection_by_occurrence(),
                query.evaluate().result,
            );
        }
    }
}
