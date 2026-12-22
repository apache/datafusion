// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Interactive SQL editing, validation, and completion of table names and file paths.

use std::borrow::Cow;
use std::cell::Cell;

use crate::complete::{SqlAutocompleter, SqlCompleter};
use crate::highlighter::{Color, NoSyntaxHighlighter, SyntaxHighlighter};

use datafusion::execution::context::SessionState;
use datafusion::sql::parser::{DFParser, DFParserBuilder, Statement};
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion_common::config::{Dialect, SqlParserOptions};

use rustyline::completion::{Completer, FilenameCompleter, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::{CmdKind, Highlighter};
use rustyline::hint::Hinter;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
use rustyline::{Context, Helper, Result};

/// Default suggestion shown when the input line is empty.
const DEFAULT_HINT_SUGGESTION: &str = " \\? for help, \\q to quit";

pub struct CliHelper {
    completer: FilenameCompleter,
    dialect: Dialect,
    recursion_limit: usize,
    sql_completer: Box<dyn SqlCompleter>,
    highlighter: Box<dyn Highlighter>,
    /// Tracks whether to show the default hint. Set to `false` once the user
    /// types anything, so the hint doesn't reappear after deleting back to
    /// an empty line. Reset to `true` when the line is submitted.
    show_hint: Cell<bool>,
}

impl CliHelper {
    pub fn new(dialect: &Dialect, color: bool) -> Self {
        let highlighter: Box<dyn Highlighter> = if !color {
            Box::new(NoSyntaxHighlighter {})
        } else {
            Box::new(SyntaxHighlighter::new(dialect))
        };
        Self {
            completer: FilenameCompleter::new(),
            dialect: *dialect,
            recursion_limit: SqlParserOptions::default().recursion_limit.get(),
            sql_completer: Box::new(SqlAutocompleter::default()),
            highlighter,
            show_hint: Cell::new(true),
        }
    }

    pub(crate) fn set_session_state(&mut self, state: SessionState) {
        self.set_parser_options(&state.config_options().sql_parser);
        self.sql_completer.set_session_state(state);
    }

    /// Replace the default SQL completer.
    pub fn set_sql_completer(&mut self, sql_completer: Box<dyn SqlCompleter>) {
        self.sql_completer = sql_completer;
    }

    pub fn set_dialect(&mut self, dialect: &Dialect) {
        if *dialect != self.dialect {
            self.dialect = *dialect;
        }
    }

    /// Sets the parser options (dialect and recursion limit) used when
    /// validating input, see `datafusion.sql_parser.*`.
    pub fn set_parser_options(&mut self, options: &SqlParserOptions) {
        self.set_dialect(&options.dialect);
        self.recursion_limit = options.recursion_limit.get();
    }

    /// Re-enable the default hint for the next prompt.
    pub fn reset_hint(&self) {
        self.show_hint.set(true);
    }

    fn validate_input(&self, input: &str) -> Result<ValidationResult> {
        if let Some(sql) = input.strip_suffix(';') {
            let Some(dialect) = dialect_from_str(self.dialect) else {
                return Ok(ValidationResult::Invalid(Some(format!(
                    "  🤔 Invalid dialect: {}",
                    self.dialect
                ))));
            };
            let lines = split_from_semicolon(sql);
            for line in lines {
                let statements = DFParserBuilder::new(line.as_str())
                    .with_dialect(dialect.as_ref())
                    .with_recursion_limit(self.recursion_limit)
                    .build()
                    .and_then(|mut parser| parser.parse_statements());
                match statements {
                    Ok(statements) if statements.is_empty() => {
                        return Ok(ValidationResult::Invalid(Some(
                            "  🤔 You entered an empty statement".to_string(),
                        )));
                    }
                    Ok(_statements) => {}
                    Err(err) => {
                        return Ok(ValidationResult::Invalid(Some(format!(
                            "  🤔 Invalid statement: {err}",
                        ))));
                    }
                }
            }
            Ok(ValidationResult::Valid(None))
        } else if input.starts_with('\\') {
            // command
            Ok(ValidationResult::Valid(None))
        } else {
            Ok(ValidationResult::Incomplete)
        }
    }
}

impl Default for CliHelper {
    fn default() -> Self {
        Self::new(&Dialect::Generic, false)
    }
}

impl Highlighter for CliHelper {
    fn highlight<'l>(&self, line: &'l str, pos: usize) -> Cow<'l, str> {
        self.highlighter.highlight(line, pos)
    }

    fn highlight_char(&self, line: &str, pos: usize, kind: CmdKind) -> bool {
        self.highlighter.highlight_char(line, pos, kind)
    }

    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        Color::gray(hint).into()
    }
}

impl Hinter for CliHelper {
    type Hint = String;

    fn hint(&self, line: &str, _pos: usize, _ctx: &Context<'_>) -> Option<String> {
        if !line.is_empty() {
            self.show_hint.set(false);
        }
        (self.show_hint.get() && line.trim().is_empty())
            .then(|| DEFAULT_HINT_SUGGESTION.to_owned())
    }
}

/// returns true if the current position is after the open quote for
/// creating an external table.
fn is_open_quote_for_location(line: &str, pos: usize) -> bool {
    let mut sql = line[..pos].to_string();
    sql.push('\'');
    DFParser::parse_sql(&sql).is_ok_and(|stmts| {
        matches!(stmts.back(), Some(Statement::CreateExternalTable(_)))
    })
}

impl Completer for CliHelper {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        ctx: &Context<'_>,
    ) -> std::result::Result<(usize, Vec<Pair>), ReadlineError> {
        if is_open_quote_for_location(line, pos) {
            self.completer.complete(line, pos, ctx)
        } else {
            Ok(self
                .sql_completer
                .try_complete(line, pos)
                .unwrap_or_default())
        }
    }
}

impl Validator for CliHelper {
    fn validate(&self, ctx: &mut ValidationContext<'_>) -> Result<ValidationResult> {
        let input = ctx.input().trim_end();
        let result = self.validate_input(input);
        self.reset_hint();
        result
    }
}

impl Helper for CliHelper {}

/// Splits a string which consists of multiple queries.
pub(crate) fn split_from_semicolon(sql: &str) -> Vec<String> {
    let mut commands = Vec::new();
    let mut current_command = String::with_capacity(sql.len());
    let mut in_single_quote = false;
    let mut in_double_quote = false;

    for c in sql.chars() {
        if c == '\'' && !in_double_quote {
            in_single_quote = !in_single_quote;
        } else if c == '"' && !in_single_quote {
            in_double_quote = !in_double_quote;
        }

        if c == ';' && !in_single_quote && !in_double_quote {
            if !current_command.trim().is_empty() {
                commands.push(format!("{};", current_command.trim()));
                current_command.clear();
            }
        } else {
            current_command.push(c);
        }
    }

    if !current_command.trim().is_empty() {
        commands.push(format!("{};", current_command.trim()));
    }

    commands
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, Cursor};
    use std::sync::Arc;

    use super::*;

    use arrow::datatypes::Schema;
    use arrow::record_batch::RecordBatch;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use datafusion_common::TableReference;
    use datafusion_common::config::ConfigNonZeroUsize;
    use rustyline::history::DefaultHistory;

    #[test]
    fn table_name_completion() {
        let config =
            SessionConfig::new().with_default_catalog_and_schema("demo", "sales");
        let session = SessionContext::new_with_config(config);
        let mut helper = CliHelper::default();
        helper.set_session_state(session.state());
        let history = DefaultHistory::new();
        let ctx = Context::new(&history);
        let complete = |line: &str, pos| {
            let (start, pairs) = helper.complete(line, pos, &ctx).unwrap();
            let names = pairs.into_iter().map(|p| p.replacement).collect::<Vec<_>>();
            (start, names)
        };

        let sql = "SELECT * FROM ";
        assert!(complete(sql, sql.len()).1.is_empty());
        for name in [
            "orders",
            "customers",
            "order",
            "where",
            "table",
            "unnest",
            "interval",
            "customer orders",
            "MixedCase",
        ] {
            let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
            session
                .register_batch(TableReference::bare(name), batch)
                .unwrap();
        }
        let (start, names) = complete(sql, sql.len());
        assert_eq!(start, sql.len());
        assert_eq!(names, ["customers", "orders"]);

        let query = "SELECT * FROM ord";
        let (start, names) = complete(query, query.len());
        assert_eq!(&query[start..], "ord");
        assert_eq!(names, ["orders"]);

        let query = "select 'é'\nfrom OR;";
        let (start, names) = complete(query, query.len() - 1);
        assert_eq!(&query[start..], "OR;");
        assert_eq!(names, ["orders"]);

        for line in [
            "SELECT * FROM orders ",
            "SELECT * FROM orders WHERE ord",
            "SELECT * FROM orders AS ord",
            "SELECT * FROM customers JOIN ord",
            "SELECT * FROM customers, ord",
            "SELECT * FROM public.ord",
            "SELECT * FROM \"orders\"",
            "SELECT * FROM -- ord",
            "SELECT * -- FROM ord",
            "SELECT 'FROM ord'",
            "SELECT extract(year FROM ord",
            "SELECT * FROM orders WHERE id IS DISTINCT FROM ord",
        ] {
            assert!(complete(line, line.len()).1.is_empty(), "{line}");
        }
        assert!(complete("SELECT * FROM orders", sql.len() + 2).1.is_empty());

        session.deregister_table("orders").unwrap();
        assert_eq!(complete(sql, sql.len()).1, ["customers"]);
    }

    #[test]
    fn requested_table_name_prefixes_complete() {
        let session = SessionContext::new();
        for name in ["data", "region", "part", "logs", "metrics"] {
            let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
            session
                .register_batch(TableReference::bare(name), batch)
                .unwrap();
        }

        let mut helper = CliHelper::default();
        helper.set_session_state(session.state());
        let history = DefaultHistory::new();
        let ctx = Context::new(&history);

        for (name, input, prefix) in [
            ("data", "SELECT * FROM da", "da"),
            ("region", "SELECT * FROM reg", "reg"),
            ("part", "SELECT * FROM par", "par"),
            ("logs", "SELECT * FROM lo", "lo"),
            ("metrics", "SELECT * FROM met", "met"),
        ] {
            let (start, pairs) = helper.complete(input, input.len(), &ctx).unwrap();
            assert_eq!(&input[start..], prefix);
            assert_eq!(
                pairs
                    .into_iter()
                    .map(|pair| pair.replacement)
                    .collect::<Vec<_>>(),
                [name]
            );
        }
    }

    #[test]
    fn cli_helper_uses_custom_sql_completer() {
        struct FixedSqlCompleter;

        impl SqlCompleter for FixedSqlCompleter {
            fn try_complete(
                &self,
                _line: &str,
                _pos: usize,
            ) -> Option<(usize, Vec<Pair>)> {
                Some((
                    0,
                    vec![Pair {
                        display: "custom".to_owned(),
                        replacement: "custom".to_owned(),
                    }],
                ))
            }
        }

        let mut helper = CliHelper::default();
        helper.set_sql_completer(Box::new(FixedSqlCompleter));
        let history = DefaultHistory::new();
        let ctx = Context::new(&history);

        let (_, pairs) = helper.complete("SELECT", 6, &ctx).unwrap();
        assert_eq!(pairs[0].replacement, "custom");
    }

    fn readline_direct(
        mut reader: impl BufRead,
        validator: &CliHelper,
    ) -> Result<ValidationResult> {
        let mut input = String::new();

        if reader.read_line(&mut input)? == 0 {
            return Err(ReadlineError::Eof);
        }

        validator.validate_input(&input)
    }

    #[test]
    fn unescape_readline_input() -> Result<()> {
        let validator = CliHelper::default();

        // should be valid
        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' ',');"
                     .as_bytes(),
             ),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' '\0');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' '\n');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' '\r');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' '\t');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' '\\');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
             Cursor::new(
                 r"create external table test stored as csv location 'data.csv' options ('format.delimiter' ',,');"
                     .as_bytes()),
             &validator,
         )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        let result = readline_direct(
            Cursor::new(
                r"select '\', '\\', '\\\\\', 'dsdsds\\\\', '\t', '\0', '\n';".as_bytes(),
            ),
            &validator,
        )?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        Ok(())
    }

    #[test]
    fn sql_dialect() -> Result<()> {
        let mut validator = CliHelper::default();

        // should be invalid in generic dialect
        let result = readline_direct(Cursor::new(br"select 1 # 2;"), &validator)?;
        assert!(
            matches!(result, ValidationResult::Invalid(Some(e)) if e.contains("Invalid statement"))
        );

        // valid in postgresql dialect
        validator.set_dialect(&Dialect::PostgreSQL);
        let result = readline_direct(Cursor::new(br"select 1 # 2;"), &validator)?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        Ok(())
    }

    #[test]
    fn sql_recursion_limit() -> Result<()> {
        let mut validator = CliHelper::default();
        let nested = |depth: usize| {
            format!("select {}1{};", "abs(".repeat(depth), ")".repeat(depth))
        };
        let with_limit = |limit: usize| SqlParserOptions {
            recursion_limit: ConfigNonZeroUsize::try_new(limit).unwrap(),
            ..Default::default()
        };

        // exceeds the default recursion limit
        let result = readline_direct(Cursor::new(nested(60)), &validator)?;
        assert!(
            matches!(result, ValidationResult::Invalid(Some(e)) if e.contains("RecursionLimitExceeded"))
        );

        validator.set_parser_options(&with_limit(100));
        let result = readline_direct(Cursor::new(nested(60)), &validator)?;
        assert!(matches!(result, ValidationResult::Valid(None)));

        validator.set_parser_options(&with_limit(5));
        let result = readline_direct(Cursor::new(nested(10)), &validator)?;
        assert!(
            matches!(result, ValidationResult::Invalid(Some(e)) if e.contains("RecursionLimitExceeded"))
        );

        Ok(())
    }

    #[test]
    fn test_split_from_semicolon() {
        let sql = "SELECT 1; SELECT 2;";
        let expected = vec!["SELECT 1;", "SELECT 2;"];
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = r#"SELECT ";";"#;
        let expected = vec![r#"SELECT ";";"#];
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = "SELECT ';';";
        let expected = vec!["SELECT ';';"];
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = r#"SELECT 1; SELECT 'value;value'; SELECT 1 as "text;text";"#;
        let expected = vec![
            "SELECT 1;",
            "SELECT 'value;value';",
            r#"SELECT 1 as "text;text";"#,
        ];
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = "";
        let expected: Vec<String> = Vec::new();
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = "SELECT 1";
        let expected = vec!["SELECT 1;"];
        assert_eq!(split_from_semicolon(sql), expected);

        let sql = "SELECT 1;   ";
        let expected = vec!["SELECT 1;"];
        assert_eq!(split_from_semicolon(sql), expected);
    }
}
