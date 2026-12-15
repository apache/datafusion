// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

// This finite interpreter chooses a direct visitation order. Compare evaluation
// counts and demanded errors only in contexts with a specified demand contract.

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::ops::ControlFlow::{self, Break, Continue};
use std::rc::Rc;

#[path = "sql.rs"]
mod sql;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Truth {
    Unknown,
    False,
    True,
}

impl From<bool> for Truth {
    fn from(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Type {
    Int,
    Bool,
}

impl Type {
    pub(super) fn null(self) -> Value {
        match self {
            Self::Int => Value::Int(None),
            Self::Bool => Value::Bool(Truth::Unknown),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Value {
    Int(Option<i64>),
    Bool(Truth),
}

impl Value {
    fn is_null(self) -> bool {
        matches!(self, Self::Int(None) | Self::Bool(Truth::Unknown))
    }

    fn ty(self) -> Type {
        match self {
            Self::Int(_) => Type::Int,
            Self::Bool(_) => Type::Bool,
        }
    }

    fn int(self) -> Option<i64> {
        let Self::Int(value) = self else {
            panic!("expected an integer, got {self:?}");
        };
        value
    }

    fn truth(self) -> Truth {
        let Self::Bool(value) = self else {
            panic!("expected a boolean, got {self:?}");
        };
        value
    }
}

pub(super) type Row = Vec<Value>;
pub(super) type Bag = BTreeMap<Row, usize>;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Output {
    Bag(Bag),
    Ordered(Vec<Row>),
}

impl Output {
    pub(super) fn from_rows(rows: Vec<Row>, ordered: bool) -> Self {
        if ordered {
            Self::Ordered(rows)
        } else {
            Self::Bag(bag(rows))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SqlError {
    ScalarCardinality,
    DivisionByZero,
    Overflow,
}

type SqlResult<T> = Result<T, SqlError>;

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Calls(BTreeMap<u8, usize>);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Observation {
    pub(super) result: SqlResult<Output>,
    pub(super) calls: Calls,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Comparison {
    Equal,
    NotEqual,
    NullSafeEqual,
}

impl Comparison {
    fn evaluate(self, left: Value, right: Value) -> Truth {
        match self {
            Self::NullSafeEqual => (left == right).into(),
            _ if left.is_null() || right.is_null() => Truth::Unknown,
            Self::Equal => (left == right).into(),
            Self::NotEqual => (left != right).into(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Quantifier {
    Any,
    All,
}

#[derive(Debug)]
pub(super) enum Expr {
    Column {
        depth: usize,
        slot: usize,
        ty: Type,
    },
    Literal(Value),
    Compare(Comparison, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Divide(Box<Expr>, Box<Expr>),
    Case {
        when: Box<Expr>,
        then: Box<Expr>,
        otherwise: Box<Expr>,
    },
    Exists(Box<Relation>),
    Scalar(Box<Relation>),
    Quantified {
        comparison: Comparison,
        value: Box<Expr>,
        quantifier: Quantifier,
        input: Box<Relation>,
    },
    Probe(u8, Box<Expr>),
}

impl Expr {
    pub(super) fn int_col(depth: usize, slot: usize) -> Self {
        Self::Column {
            depth,
            slot,
            ty: Type::Int,
        }
    }

    fn ty(&self) -> Type {
        match self {
            Self::Column { ty, .. } => *ty,
            Self::Literal(value) => value.ty(),
            Self::Compare(..)
            | Self::And(..)
            | Self::Quantified { .. }
            | Self::Exists(_) => Type::Bool,
            Self::Divide(..) => Type::Int,
            Self::Case { then, .. } | Self::Probe(_, then) => then.ty(),
            Self::Scalar(relation) => relation.types()[0],
        }
    }

    fn evaluate(&self, calls: &mut Calls, scope: &Scope<'_>) -> SqlResult<Value> {
        match self {
            Self::Column { depth, slot, .. } => scope.field(*depth, *slot).get(calls),
            Self::Literal(value) => Ok(*value),
            Self::Compare(comparison, left, right) => {
                Ok(Value::Bool(comparison.evaluate(
                    left.evaluate(calls, scope)?,
                    right.evaluate(calls, scope)?,
                )))
            }
            Self::And(left, right) => {
                let left = left.evaluate(calls, scope)?.truth();
                let right = right.evaluate(calls, scope)?.truth();
                Ok(Value::Bool(match (left, right) {
                    (Truth::False, _) | (_, Truth::False) => Truth::False,
                    (Truth::True, Truth::True) => Truth::True,
                    _ => Truth::Unknown,
                }))
            }
            Self::Divide(left, right) => match (
                left.evaluate(calls, scope)?.int(),
                right.evaluate(calls, scope)?.int(),
            ) {
                (Some(_), Some(0)) => Err(SqlError::DivisionByZero),
                (Some(left), Some(right)) => left
                    .checked_div(right)
                    .map(|value| Value::Int(Some(value)))
                    .ok_or(SqlError::Overflow),
                _ => Ok(Value::Int(None)),
            },
            Self::Case {
                when,
                then,
                otherwise,
            } => {
                let selected = if when.evaluate(calls, scope)?.truth() == Truth::True {
                    then
                } else {
                    otherwise
                };
                selected.evaluate(calls, scope)
            }
            Self::Exists(relation) => Ok(Value::Bool(
                relation
                    .visit(calls, scope, &mut |_, _| Ok(Break(())))?
                    .is_break()
                    .into(),
            )),
            Self::Scalar(relation) => {
                let mut value = None;
                let _ = relation.visit(calls, scope, &mut |calls, row| {
                    if value.is_some() {
                        return Err(SqlError::ScalarCardinality);
                    }
                    value = Some(row[0].get(calls)?);
                    Ok(Continue(()))
                })?;
                Ok(value.unwrap_or_else(|| self.ty().null()))
            }
            Self::Quantified {
                comparison,
                value,
                quantifier,
                input,
            } => {
                let value = value.evaluate(calls, scope)?;
                let (mut result, decisive) = match quantifier {
                    Quantifier::Any => (Truth::False, Truth::True),
                    Quantifier::All => (Truth::True, Truth::False),
                };
                let _ = input.visit(calls, scope, &mut |calls, row| {
                    let comparison = comparison.evaluate(value, row[0].get(calls)?);
                    if comparison == decisive {
                        result = decisive;
                        Ok(Break(()))
                    } else {
                        if comparison == Truth::Unknown {
                            result = Truth::Unknown;
                        }
                        Ok(Continue(()))
                    }
                })?;
                Ok(Value::Bool(result))
            }
            Self::Probe(id, value) => {
                *calls.0.entry(*id).or_default() += 1;
                value.evaluate(calls, scope)
            }
        }
    }
}

#[derive(Debug)]
pub(super) enum Aggregate {
    CountRows,
    Count(Expr),
    Sum(Expr),
}

impl Aggregate {
    fn evaluate(&self, calls: &mut Calls, rows: &[Scope<'_>]) -> SqlResult<Value> {
        let mut count = 0;
        let mut sum = None::<i64>;
        for row in rows {
            match self {
                Self::CountRows => count += 1,
                Self::Count(expr) => {
                    count += i64::from(!expr.evaluate(calls, row)?.is_null())
                }
                Self::Sum(expr) => {
                    if let Some(value) = expr.evaluate(calls, row)?.int() {
                        sum = Some(
                            sum.unwrap_or(0)
                                .checked_add(value)
                                .ok_or(SqlError::Overflow)?,
                        );
                    }
                }
            }
        }
        Ok(Value::Int(match self {
            Self::CountRows | Self::Count(_) => Some(count),
            Self::Sum(_) => sum,
        }))
    }
}

#[derive(Debug)]
pub(super) enum Projection {
    Expressions(Vec<Expr>),
    Aggregate {
        by: Vec<Expr>,
        values: Vec<Aggregate>,
    },
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Join {
    Inner,
    Left,
    Full,
}

#[derive(Debug)]
pub(super) enum Relation {
    Values {
        types: Vec<Type>,
        rows: Vec<Row>,
    },
    Select {
        input: Box<Relation>,
        filter: Option<Expr>,
        projection: Projection,
    },
    Join {
        left: Box<Relation>,
        right: Box<Relation>,
        kind: Join,
        on: Expr,
    },
    IntersectAll(Box<Relation>, Box<Relation>),
    Slice {
        input: Box<Relation>,
        order_by: Vec<usize>,
        offset: usize,
        fetch: usize,
    },
}

impl Relation {
    pub(super) fn types(&self) -> Vec<Type> {
        match self {
            Self::Values { types, .. } => types.clone(),
            Self::Select { projection, .. } => match projection {
                Projection::Expressions(exprs) => exprs.iter().map(Expr::ty).collect(),
                Projection::Aggregate { by, values } => by
                    .iter()
                    .map(Expr::ty)
                    .chain(values.iter().map(|_| Type::Int))
                    .collect(),
            },
            Self::Join { left, right, .. } => [left.types(), right.types()].concat(),
            Self::IntersectAll(left, _) => left.types(),
            Self::Slice { input, .. } => input.types(),
        }
    }

    fn visit<'a>(
        &'a self,
        calls: &mut Calls,
        outer: &Scope<'a>,
        visitor: &mut Visitor<'a, '_>,
    ) -> Visit {
        match self {
            Self::Values { rows, .. } => {
                for row in rows {
                    if visitor(calls, fields(row.iter().copied()))?.is_break() {
                        return Ok(Break(()));
                    }
                }
                Ok(Continue(()))
            }
            Self::Select {
                input,
                filter,
                projection,
            } => match projection {
                Projection::Expressions(exprs) => {
                    input.select(calls, outer, filter.as_ref(), &mut |calls, scope| {
                        let row = exprs
                            .iter()
                            .map(|expr| {
                                let scope = scope.clone();
                                Field::defer(move |calls| expr.evaluate(calls, &scope))
                            })
                            .collect();
                        visitor(calls, row)
                    })
                }
                Projection::Aggregate { by, values } => {
                    if by.is_empty() {
                        // A static group exists even when none of its aggregate values are requested.
                        let rows = Rc::new(OnceCell::new());
                        let output = values
                            .iter()
                            .map(|aggregate| {
                                let rows = Rc::clone(&rows);
                                let outer = outer.clone();
                                Field::defer(move |calls| {
                                    let rows = rows.get_or_init(|| {
                                        let mut rows = Vec::new();
                                        let _ = input.select(
                                            calls,
                                            &outer,
                                            filter.as_ref(),
                                            &mut |_, row| {
                                                rows.push(row);
                                                Ok(Continue(()))
                                            },
                                        )?;
                                        Ok(rows)
                                    });
                                    aggregate.evaluate(
                                        calls,
                                        rows.as_ref().map_err(|error| *error)?,
                                    )
                                })
                            })
                            .collect();
                        return visitor(calls, output);
                    }
                    let mut groups = BTreeMap::<Row, Vec<Scope<'a>>>::new();
                    let _ = input.select(
                        calls,
                        outer,
                        filter.as_ref(),
                        &mut |calls, row| {
                            let key = by
                                .iter()
                                .map(|expr| expr.evaluate(calls, &row))
                                .collect::<SqlResult<_>>()?;
                            groups.entry(key).or_default().push(row);
                            Ok(Continue(()))
                        },
                    )?;
                    for (key, rows) in groups {
                        let rows = Rc::new(rows);
                        let mut output = fields(key);
                        output.extend(values.iter().map(|aggregate| {
                            let rows = Rc::clone(&rows);
                            Field::defer(move |calls| aggregate.evaluate(calls, &rows))
                        }));
                        if visitor(calls, output)?.is_break() {
                            return Ok(Break(()));
                        }
                    }
                    Ok(Continue(()))
                }
            },
            Self::Join {
                left,
                right,
                kind,
                on,
            } => {
                let mut right_rows = Vec::new();
                let _ = right.visit(calls, outer, &mut |_, row| {
                    right_rows.push((row, false));
                    Ok(Continue(()))
                })?;
                let null_right = fields(right.types().into_iter().map(Type::null));
                let left_result = left.visit(calls, outer, &mut |calls, left_row| {
                    let mut matched = false;
                    for (right_row, right_matched) in &mut right_rows {
                        let pair = [left_row.as_slice(), right_row.as_slice()].concat();
                        if on.evaluate(calls, &outer.enter(pair.clone()))?.truth()
                            == Truth::True
                        {
                            matched = true;
                            *right_matched = true;
                            if visitor(calls, pair)?.is_break() {
                                return Ok(Break(()));
                            }
                        }
                    }
                    if !matched && matches!(kind, Join::Left | Join::Full) {
                        return visitor(calls, [left_row, null_right.clone()].concat());
                    }
                    Ok(Continue(()))
                })?;
                if left_result.is_break() {
                    return Ok(Break(()));
                }
                if matches!(kind, Join::Full) {
                    let null_left = fields(left.types().into_iter().map(Type::null));
                    for (right_row, matched) in right_rows {
                        if !matched
                            && visitor(calls, [null_left.clone(), right_row].concat())?
                                .is_break()
                        {
                            return Ok(Break(()));
                        }
                    }
                }
                Ok(Continue(()))
            }
            Self::IntersectAll(left, right) => {
                // The set comparison consumes payloads even when the caller only asks for existence.
                let matched = intersect_all(
                    bag(left.rows(calls, outer)?),
                    &bag(right.rows(calls, outer)?),
                );
                for (row, count) in matched {
                    for _ in 0..count {
                        if visitor(calls, fields(row.iter().copied()))?.is_break() {
                            return Ok(Break(()));
                        }
                    }
                }
                Ok(Continue(()))
            }
            Self::Slice {
                input,
                order_by,
                offset,
                fetch,
            } => {
                let mut rows = input.rows(calls, outer)?;
                sort_rows(&mut rows, order_by);
                for row in rows.into_iter().skip(*offset).take(*fetch) {
                    if visitor(calls, fields(row))?.is_break() {
                        return Ok(Break(()));
                    }
                }
                Ok(Continue(()))
            }
        }
    }

    fn select<'a>(
        &'a self,
        calls: &mut Calls,
        outer: &Scope<'a>,
        filter: Option<&Expr>,
        visitor: &mut dyn FnMut(&mut Calls, Scope<'a>) -> Visit,
    ) -> Visit {
        self.visit(calls, outer, &mut |calls, row| {
            let scope = outer.enter(row);
            if let Some(filter) = filter
                && filter.evaluate(calls, &scope)?.truth() != Truth::True
            {
                return Ok(Continue(()));
            }
            visitor(calls, scope)
        })
    }

    fn rows(&self, calls: &mut Calls, outer: &Scope<'_>) -> SqlResult<Vec<Row>> {
        let mut rows = Vec::new();
        let _ = self.visit(calls, outer, &mut |calls, row| {
            rows.push(
                row.iter()
                    .map(|field| field.get(calls))
                    .collect::<SqlResult<_>>()?,
            );
            Ok(Continue(()))
        })?;
        Ok(rows)
    }
}

type Visit = SqlResult<ControlFlow<()>>;
type Visitor<'ast, 'callback> = dyn FnMut(&mut Calls, LazyRow<'ast>) -> Visit + 'callback;
type LazyRow<'a> = Vec<Field<'a>>;
type Compute<'a> = dyn Fn(&mut Calls) -> SqlResult<Value> + 'a;

#[derive(Clone)]
enum Field<'a> {
    Value(Value),
    Deferred(Rc<Deferred<'a>>),
}

struct Deferred<'a> {
    value: OnceCell<SqlResult<Value>>,
    compute: Box<Compute<'a>>,
}

impl<'a> Field<'a> {
    fn defer(compute: impl Fn(&mut Calls) -> SqlResult<Value> + 'a) -> Self {
        Self::Deferred(Rc::new(Deferred {
            value: OnceCell::new(),
            compute: Box::new(compute),
        }))
    }

    fn get(&self, calls: &mut Calls) -> SqlResult<Value> {
        match self {
            Self::Value(value) => Ok(*value),
            Self::Deferred(field) => *field.value.get_or_init(|| (field.compute)(calls)),
        }
    }
}

fn fields<'a>(values: impl IntoIterator<Item = Value>) -> LazyRow<'a> {
    values.into_iter().map(Field::Value).collect()
}

#[derive(Clone, Default)]
struct Scope<'a>(Option<Rc<Frame<'a>>>);

struct Frame<'a> {
    fields: LazyRow<'a>,
    outer: Scope<'a>,
}

impl<'a> Scope<'a> {
    fn enter(&self, fields: LazyRow<'a>) -> Self {
        Self(Some(Rc::new(Frame {
            fields,
            outer: self.clone(),
        })))
    }

    fn field(&self, depth: usize, slot: usize) -> &Field<'a> {
        let frame = self.0.as_deref().expect("column must have a lexical frame");
        if depth == 0 {
            &frame.fields[slot]
        } else {
            frame.outer.field(depth - 1, slot)
        }
    }
}

#[derive(Debug)]
pub(super) struct Query {
    pub(super) relation: Relation,
    pub(super) order_by: Vec<usize>,
}

impl Query {
    pub(super) fn sql(&self) -> String {
        sql::render(self)
    }

    pub(super) fn evaluate(&self) -> Observation {
        let mut calls = Calls::default();
        let result = self
            .relation
            .rows(&mut calls, &Scope::default())
            .map(|mut rows| {
                if !self.order_by.is_empty() {
                    sort_rows(&mut rows, &self.order_by);
                }
                Output::from_rows(rows, !self.order_by.is_empty())
            });
        Observation { result, calls }
    }
}

fn sort_rows(rows: &mut [Row], order_by: &[usize]) {
    rows.sort_by(|left, right| {
        order_by
            .iter()
            .map(|slot| &left[*slot])
            .cmp(order_by.iter().map(|slot| &right[*slot]))
    });
}

fn bag(rows: impl IntoIterator<Item = Row>) -> Bag {
    let mut counts = Bag::new();
    for row in rows {
        *counts.entry(row).or_default() += 1;
    }
    counts
}

fn intersect_all(left: Bag, right: &Bag) -> Bag {
    left.into_iter()
        .filter_map(|(row, count)| {
            let matched = count.min(right.get(&row).copied().unwrap_or(0));
            (matched != 0).then_some((row, matched))
        })
        .collect()
}

#[test]
fn intersect_all_preserves_the_smaller_null_multiplicity() {
    let null = vec![Value::Int(None)];
    let one = vec![Value::Int(Some(1))];
    let left = Bag::from([(null.clone(), 3), (one, 1)]);
    let right = Bag::from([(null.clone(), 2)]);
    assert_eq!(intersect_all(left, &right), Bag::from([(null, 2)]));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cases::{select, values};

    fn ints<const WIDTH: usize, const ROWS: usize>(
        rows: [[Option<i64>; WIDTH]; ROWS],
    ) -> Relation {
        values(
            WIDTH,
            rows.into_iter()
                .map(|row| row.into_iter().map(Value::Int).collect())
                .collect(),
        )
    }

    fn query(relation: Relation) -> Query {
        Query {
            relation,
            order_by: vec![],
        }
    }

    fn scalar(input: Relation) -> Expr {
        Expr::Scalar(Box::new(input))
    }

    #[test]
    fn nested_exists_keeps_outer_occurrences_and_lexical_owners() {
        let outer = ints([[Some(1)], [Some(1)], [Some(2)], [None]]);
        let middle = ints([[Some(99)]]);
        let inner = ints([[Some(1)], [None]]);
        let inner = select(
            inner,
            Some(Expr::Compare(
                Comparison::Equal,
                Box::new(Expr::int_col(0, 0)),
                Box::new(Expr::int_col(2, 0)),
            )),
            vec![Expr::int_col(0, 0)],
        );
        let middle = select(
            middle,
            Some(Expr::Exists(Box::new(inner))),
            vec![Expr::int_col(0, 0)],
        );
        let query = query(select(
            outer,
            Some(Expr::Exists(Box::new(middle))),
            vec![Expr::int_col(0, 0)],
        ));
        assert_eq!(
            query.evaluate().result,
            Ok(Output::Bag(Bag::from([(vec![Value::Int(Some(1))], 2)])))
        );
    }

    #[test]
    fn joins_count_each_pair_and_pad_unmatched_occurrences() {
        let n = Value::Int(None);
        let i = |value| Value::Int(Some(value));
        let mut expected = vec![vec![i(1), i(10), i(1), i(20)]; 4];
        expected.push(vec![n, i(11), n, i(21)]);
        for kind in [Join::Inner, Join::Left, Join::Full] {
            let relation = Relation::Join {
                left: Box::new(ints([
                    [Some(1), Some(10)],
                    [Some(1), Some(10)],
                    [None, Some(11)],
                    [Some(2), Some(12)],
                ])),
                right: Box::new(ints([
                    [Some(1), Some(20)],
                    [Some(1), Some(20)],
                    [None, Some(21)],
                    [Some(3), Some(22)],
                ])),
                kind,
                on: Expr::Compare(
                    Comparison::NullSafeEqual,
                    Box::new(Expr::int_col(0, 0)),
                    Box::new(Expr::int_col(0, 2)),
                ),
            };
            if matches!(kind, Join::Left) {
                expected.push(vec![i(2), i(12), n, n]);
            }
            if matches!(kind, Join::Full) {
                expected.push(vec![n, n, i(3), i(22)]);
            }
            assert_eq!(
                query(relation).evaluate().result,
                Ok(Output::from_rows(expected.clone(), false)),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn grouped_count_and_sum_treat_null_keys_and_payloads_separately() {
        let relation = Relation::Select {
            input: Box::new(ints([
                [Some(1), Some(4)],
                [None, None],
                [Some(1), None],
                [None, None],
            ])),
            filter: None,
            projection: Projection::Aggregate {
                by: vec![Expr::int_col(0, 0)],
                values: vec![
                    Aggregate::CountRows,
                    Aggregate::Count(Expr::int_col(0, 1)),
                    Aggregate::Sum(Expr::int_col(0, 1)),
                ],
            },
        };
        let query = Query {
            relation,
            order_by: vec![0],
        };
        let expected = [
            [None, Some(2), Some(0), None],
            [Some(1), Some(2), Some(1), Some(4)],
        ];
        let expected = expected
            .map(|row| row.into_iter().map(Value::Int).collect())
            .to_vec();
        assert_eq!(query.evaluate().result, Ok(Output::Ordered(expected)));
    }

    #[test]
    fn scalar_distinguishes_empty_and_one_null_from_two_null_rows() {
        for rows in [
            vec![],
            vec![vec![Value::Int(None)]],
            vec![vec![Value::Int(None)]; 2],
        ] {
            let expected = if rows.len() == 2 {
                Err(SqlError::ScalarCardinality)
            } else {
                Ok(Output::Bag(Bag::from([(vec![Value::Int(None)], 1)])))
            };
            let root = ints([[Some(1)]]);
            let expression = scalar(values(1, rows));
            assert_eq!(
                query(select(root, None, vec![expression]))
                    .evaluate()
                    .result,
                expected
            );
        }
    }

    #[test]
    fn case_only_requests_the_selected_scalar() {
        let then = scalar(select(
            ints([[Some(7)]]),
            None,
            vec![Expr::Probe(4, Box::new(Expr::int_col(0, 0)))],
        ));
        let scope = Relation::Values {
            types: vec![Type::Bool],
            rows: [Truth::True, Truth::True, Truth::False, Truth::Unknown]
                .map(|truth| vec![Value::Bool(truth)])
                .to_vec(),
        };
        let guarded = Expr::Case {
            when: Box::new(Expr::Column {
                depth: 0,
                slot: 0,
                ty: Type::Bool,
            }),
            then: Box::new(then),
            otherwise: Box::new(Expr::Literal(Value::Int(Some(0)))),
        };
        let actual = query(select(scope, None, vec![guarded])).evaluate();
        assert_eq!(
            actual,
            Observation {
                result: Ok(Output::Bag(Bag::from([
                    (vec![Value::Int(Some(7))], 2),
                    (vec![Value::Int(Some(0))], 2)
                ]))),
                calls: Calls(BTreeMap::from([(4, 2)])),
            }
        );

        let guarded = Expr::Case {
            when: Box::new(Expr::Literal(Value::Bool(Truth::Unknown))),
            then: Box::new(scalar(ints([[Some(11)], [Some(11)]]))),
            otherwise: Box::new(Expr::Literal(Value::Int(Some(0)))),
        };
        assert_eq!(
            query(select(ints([[Some(1)]]), None, vec![guarded]))
                .evaluate()
                .result,
            Ok(Output::Bag(Bag::from([(vec![Value::Int(Some(0))], 1)])))
        );
    }

    #[test]
    fn exists_requests_presence_and_intersect_requests_payload() {
        let failing_payload = || {
            select(
                ints([[Some(0)]]),
                None,
                vec![Expr::Probe(
                    9,
                    Box::new(Expr::Divide(
                        Box::new(Expr::Literal(Value::Int(Some(1)))),
                        Box::new(Expr::int_col(0, 0)),
                    )),
                )],
            )
        };
        let exists = |input| {
            query(select(
                ints([[Some(1)]]),
                None,
                vec![Expr::Exists(Box::new(input))],
            ))
            .evaluate()
        };
        assert_eq!(
            exists(failing_payload()),
            Observation {
                result: Ok(Output::Bag(Bag::from([(
                    vec![Value::Bool(Truth::True)],
                    1
                )]))),
                calls: Calls::default(),
            }
        );
        let set = Relation::IntersectAll(
            Box::new(failing_payload()),
            Box::new(ints([[Some(1)]])),
        );
        assert_eq!(
            exists(set),
            Observation {
                result: Err(SqlError::DivisionByZero),
                calls: Calls(BTreeMap::from([(9, 1)])),
            }
        );
    }

    #[test]
    fn quantified_marks_keep_unknown_and_empty_identities() {
        let marks = [
            (Comparison::Equal, Quantifier::Any, vec![], Truth::False),
            (Comparison::NotEqual, Quantifier::All, vec![], Truth::True),
            (
                Comparison::Equal,
                Quantifier::Any,
                vec![None, Some(2)],
                Truth::Unknown,
            ),
            (
                Comparison::NotEqual,
                Quantifier::All,
                vec![None, Some(2)],
                Truth::Unknown,
            ),
            (
                Comparison::Equal,
                Quantifier::Any,
                vec![None, Some(1)],
                Truth::True,
            ),
            (
                Comparison::NotEqual,
                Quantifier::All,
                vec![None, Some(1)],
                Truth::False,
            ),
        ];
        for (comparison, quantifier, rows, expected) in marks {
            let mark = Expr::Quantified {
                comparison,
                quantifier,
                value: Box::new(Expr::int_col(0, 0)),
                input: Box::new(values(
                    1,
                    rows.into_iter()
                        .map(|value| vec![Value::Int(value)])
                        .collect(),
                )),
            };
            assert_eq!(
                query(select(ints([[Some(1)]]), None, vec![mark]))
                    .evaluate()
                    .result,
                Ok(Output::Bag(Bag::from([(vec![Value::Bool(expected)], 1)])))
            );
        }
    }
}
