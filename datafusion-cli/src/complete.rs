// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! SQL completion for the interactive CLI.

use datafusion::execution::context::SessionState;
use datafusion::sql::sqlparser::{
    ast::{Statement as SqlStatement, TableFactor},
    dialect::{Dialect as SqlDialect, dialect_from_str},
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Span, Token, TokenWithSpan, Tokenizer},
};
use datafusion_common::TableReference;
use rustyline::completion::Pair;

/// Provides SQL completion candidates for the interactive CLI.
pub trait SqlCompleter {
    /// Return the replacement start and completion candidates for this input.
    fn try_complete(&self, line: &str, pos: usize) -> Option<(usize, Vec<Pair>)>;

    /// Update session data used by the completer before the next prompt.
    ///
    /// Custom completers that do not depend on the current session can use the
    /// default implementation.
    fn set_session_state(&mut self, _state: SessionState) {}
}

/// Completes registered table names after the first `FROM` in a top-level
/// `SELECT` statement.
#[derive(Default)]
pub struct SqlAutocompleter {
    session_state: Option<SessionState>,
}

impl SqlCompleter for SqlAutocompleter {
    fn try_complete(&self, line: &str, pos: usize) -> Option<(usize, Vec<Pair>)> {
        let state = self.session_state.as_ref()?;
        let options = &state.config_options().sql_parser;
        let dialect = dialect_from_str(options.dialect)?;
        let prefix =
            table_prefix(line, pos, dialect.as_ref(), options.recursion_limit.get())?;
        let schema = state.schema_for_ref(TableReference::bare(prefix)).ok()?;
        let mut names = schema.table_names().ok()?;
        names.retain(|name| {
            name.get(..prefix.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
                && (!options.enable_ident_normalization
                    || !name.bytes().any(|b| b.is_ascii_uppercase()))
                && is_bare_name(name, dialect.as_ref())
        });
        names.sort_unstable();
        names.dedup();
        let candidates = names
            .into_iter()
            .map(|name| Pair {
                display: name.clone(),
                replacement: name,
            })
            .collect();
        Some((pos - prefix.len(), candidates))
    }

    fn set_session_state(&mut self, state: SessionState) {
        self.session_state = Some(state);
    }
}

fn table_prefix<'a>(
    line: &'a str,
    pos: usize,
    dialect: &dyn SqlDialect,
    recursion_limit: usize,
) -> Option<&'a str> {
    let (before, after) = line.split_at_checked(pos)?;
    if !after.is_empty()
        && !after.starts_with(char::is_whitespace)
        && !after.starts_with(';')
    {
        return None;
    }
    let (sql, prefix) = before.rsplit_once(char::is_whitespace)?;
    if !prefix.chars().all(|ch| dialect.is_identifier_part(ch)) {
        return None;
    }
    let mut tokens = Tokenizer::new(dialect, sql.trim_end())
        .tokenize_with_location()
        .ok()?;
    if !matches!(&tokens.last()?.token, Token::Word(w) if w.keyword == Keyword::FROM) {
        return None;
    }

    // Give the incomplete query a table name with an empty source span. Check
    // where it parsed, since FROM can also occur in expressions like EXTRACT.
    tokens.push(TokenWithSpan::wrap(Token::make_word("_", None)));
    let statements = Parser::new(dialect)
        .with_recursion_limit(recursion_limit)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .ok()?;
    let SqlStatement::Query(query) = statements.last()? else {
        return None;
    };
    let TableFactor::Table { name, .. } = &query.body.as_select()?.from.first()?.relation
    else {
        return None;
    };
    let ident = name.0.first()?.as_ident()?;
    (ident.quote_style.is_none() && ident.span == Span::empty()).then_some(prefix)
}

fn is_bare_name(name: &str, dialect: &dyn SqlDialect) -> bool {
    let Ok(tokens) = Tokenizer::new(dialect, name).tokenize() else {
        return false;
    };
    let [Token::Word(word)] = tokens.as_slice() else {
        return false;
    };
    if word.quote_style.is_some() {
        return false;
    }
    let keyword = word.keyword;
    if keyword == Keyword::NoKeyword {
        return true;
    }

    // DATA is a keyword but can name a table. Check for special forms like
    // TABLE(...) and use the dialect's alias rules to skip clauses like ORDER BY.
    let mut parser = Parser::new(dialect).with_tokens(tokens);
    !dialect.is_reserved_for_identifier(keyword)
        && matches!(parser.parse_table_factor(), Ok(TableFactor::Table { .. }))
        && dialect.is_table_factor(&keyword, &mut parser)
        && dialect.is_table_alias(&keyword, &mut parser)
}
