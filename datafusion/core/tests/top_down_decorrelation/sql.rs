// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::{
    Aggregate, Comparison, Expr, Join, Projection, Quantifier, Query, Relation, Row,
    Truth, Value,
};

pub(super) fn render(query: &Query) -> String {
    let sql = Renderer::default().relation(&query.relation, &[]);
    if query.order_by.is_empty() {
        return sql;
    }
    let order = order_by(&query.order_by);
    format!("SELECT * FROM ({sql}) AS ordered ORDER BY {order}")
}

#[derive(Default)]
struct Renderer {
    next_alias: usize,
}

type Scope = [Vec<String>];

impl Renderer {
    fn relation(&mut self, relation: &Relation, outer: &Scope) -> String {
        match relation {
            Relation::Values { .. } => {
                let (from, columns) = self.source(relation, outer);
                format!("SELECT {} FROM {from}", columns.join(", "))
            }
            Relation::Select {
                input,
                filter,
                projection,
            } => {
                let (from, columns) = self.source(input, outer);
                let scope = enter(columns, outer);
                let (select, group) = match projection {
                    Projection::Expressions(expressions) => (
                        expressions
                            .iter()
                            .map(|expr| self.expr(expr, &scope))
                            .collect(),
                        String::new(),
                    ),
                    Projection::Aggregate { by, values } => {
                        let mut select: Vec<String> =
                            by.iter().map(|expr| self.expr(expr, &scope)).collect();
                        let group = if by.is_empty() {
                            String::new()
                        } else {
                            format!(" GROUP BY {}", select.join(", "))
                        };
                        select.extend(
                            values
                                .iter()
                                .map(|aggregate| self.aggregate(aggregate, &scope)),
                        );
                        (select, group)
                    }
                };
                let filter = filter
                    .as_ref()
                    .map(|expr| format!(" WHERE {}", self.expr(expr, &scope)))
                    .unwrap_or_default();
                format!(
                    "SELECT {} FROM {from}{filter}{group}",
                    self.named_projection(&select)
                )
            }
            Relation::Join {
                left,
                right,
                kind,
                on,
            } => {
                let (left, mut columns) = self.source(left, outer);
                let (right, right_columns) = self.source(right, outer);
                columns.extend(right_columns);
                let select = self.named_projection(&columns);
                let on = self.expr(on, &enter(columns, outer));
                let kind = match kind {
                    Join::Inner => "INNER",
                    Join::Left => "LEFT",
                    Join::Full => "FULL",
                };
                format!("SELECT {select} FROM {left} {kind} JOIN {right} ON {on}")
            }
            Relation::IntersectAll(left, right) => format!(
                "({}) INTERSECT ALL ({})",
                self.relation(left, outer),
                self.relation(right, outer),
            ),
            Relation::Slice {
                input,
                order_by: keys,
                offset,
                fetch,
            } => format!(
                "SELECT * FROM ({}) AS sliced ORDER BY {} LIMIT {fetch} OFFSET {offset}",
                self.relation(input, outer),
                order_by(keys),
            ),
        }
    }

    fn source(&mut self, relation: &Relation, outer: &Scope) -> (String, Vec<String>) {
        let alias = format!("t{}", self.next_alias);
        self.next_alias += 1;
        let names: Vec<_> = (0..relation.types().len())
            .map(|slot| format!("c{slot}"))
            .collect();
        let source = match relation {
            Relation::Values { types, rows } if rows.is_empty() => {
                let values: Vec<_> = types.iter().map(|ty| literal(ty.null())).collect();
                format!(
                    "(SELECT {} WHERE FALSE) AS {alias}",
                    projection_with_names(&values, &names)
                )
            }
            Relation::Values { rows, .. } => {
                let rows = rows.iter().map(render_row).collect::<Vec<_>>().join(", ");
                format!("(VALUES {rows}) AS {alias}({})", names.join(", "))
            }
            relation => format!(
                "({}) AS {alias}({})",
                self.relation(relation, outer),
                names.join(", "),
            ),
        };
        let columns = names.iter().map(|name| format!("{alias}.{name}")).collect();
        (source, columns)
    }

    fn named_projection(&mut self, columns: &[String]) -> String {
        let id = self.next_alias;
        self.next_alias += 1;
        let names = (0..columns.len())
            .map(|slot| format!("p{id}_{slot}"))
            .collect::<Vec<_>>();
        projection_with_names(columns, &names)
    }

    fn expr(&mut self, expr: &Expr, scope: &Scope) -> String {
        match expr {
            Expr::Column { depth, slot, .. } => scope[*depth][*slot].clone(),
            Expr::Literal(value) => literal(*value),
            Expr::Compare(op, left, right) => format!(
                "({} {} {})",
                self.expr(left, scope),
                comparison(*op),
                self.expr(right, scope)
            ),
            Expr::And(left, right) => {
                format!(
                    "({} AND {})",
                    self.expr(left, scope),
                    self.expr(right, scope)
                )
            }
            Expr::Divide(left, right) => {
                format!("({} / {})", self.expr(left, scope), self.expr(right, scope))
            }
            Expr::Case {
                when,
                then,
                otherwise,
            } => format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                self.expr(when, scope),
                self.expr(then, scope),
                self.expr(otherwise, scope)
            ),
            Expr::Exists(input) => format!("EXISTS ({})", self.relation(input, scope)),
            Expr::Scalar(input) => format!("({})", self.relation(input, scope)),
            Expr::Quantified {
                comparison: op,
                value,
                quantifier,
                input,
            } => {
                let op = match (op, quantifier) {
                    (Comparison::Equal, Quantifier::Any) => "IN".to_owned(),
                    (Comparison::NotEqual, Quantifier::All) => "NOT IN".to_owned(),
                    (op, Quantifier::Any) => format!("{} ANY", comparison(*op)),
                    (op, Quantifier::All) => format!("{} ALL", comparison(*op)),
                };
                format!(
                    "({} {op} ({}))",
                    self.expr(value, scope),
                    self.relation(input, scope)
                )
            }
            // Probes are oracle-only. The SQL preserves the value expression.
            Expr::Probe(_, value) => self.expr(value, scope),
        }
    }

    fn aggregate(&mut self, aggregate: &Aggregate, scope: &Scope) -> String {
        match aggregate {
            Aggregate::CountRows => "COUNT(*)".to_owned(),
            Aggregate::Count(expr) => format!("COUNT({})", self.expr(expr, scope)),
            Aggregate::Sum(expr) => format!("SUM({})", self.expr(expr, scope)),
        }
    }
}

fn order_by(keys: &[usize]) -> String {
    keys.iter()
        .map(|slot| format!("{} ASC NULLS FIRST", slot + 1))
        .collect::<Vec<_>>()
        .join(", ")
}

fn enter(row: Vec<String>, outer: &Scope) -> Vec<Vec<String>> {
    std::iter::once(row).chain(outer.iter().cloned()).collect()
}

fn projection_with_names(columns: &[String], names: &[String]) -> String {
    columns
        .iter()
        .zip(names)
        .map(|(expr, name)| format!("{expr} AS {name}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn comparison(op: Comparison) -> &'static str {
    match op {
        Comparison::Equal => "=",
        Comparison::NotEqual => "<>",
        Comparison::NullSafeEqual => "IS NOT DISTINCT FROM",
    }
}

fn render_row(row: &Row) -> String {
    let values = row
        .iter()
        .copied()
        .map(literal)
        .collect::<Vec<_>>()
        .join(", ");
    format!("({values})")
}

fn literal(value: Value) -> String {
    match value {
        Value::Int(Some(value)) => format!("CAST({value} AS BIGINT)"),
        Value::Int(None) => "CAST(NULL AS BIGINT)".to_owned(),
        Value::Bool(Truth::Unknown) => "CAST(NULL AS BOOLEAN)".to_owned(),
        Value::Bool(Truth::False) => "FALSE".to_owned(),
        Value::Bool(Truth::True) => "TRUE".to_owned(),
    }
}
