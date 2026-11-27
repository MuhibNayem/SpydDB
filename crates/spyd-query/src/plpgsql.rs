//! PL/pgSQL procedural block compiler targeting SpydQL procedural blocks.
//!
//! Translates PostgreSQL `DECLARE ... BEGIN ... [EXCEPTION WHEN ... THEN ...] END;`
//! blocks (used in `CREATE PROCEDURE ... LANGUAGE plpgsql` and `CREATE FUNCTION ...
//! LANGUAGE plpgsql`) into canonical SpydQL procedural block text (`{ ... }`),
//! rewriting local variable and parameter references inside embedded SQL queries
//! cleanly via `sql::translate_with_vars` and `sql::translate_expr_with_vars`.

use std::collections::HashSet;

use crate::catalog::Catalog;
use crate::security::Session;
use crate::sql::{SqlError, translate_expr_with_vars, translate_with_vars};

/// Compile a PostgreSQL PL/pgSQL body string into SpydQL procedural block syntax.
pub(crate) fn compile_plpgsql_block(
    body: &str,
    params: &[String],
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let trimmed = strip_leading_label(body.trim());
    let mut vars: HashSet<String> = params.iter().map(|p| p.to_ascii_lowercase()).collect();
    let mut out = String::from("{ ");

    let (decl_part, begin_part) = split_declare_and_begin(trimmed)?;
    let mut cursor_counter = 0usize;

    if let Some(decl) = decl_part {
        let decl_stmts = split_pl_statements(decl)?;
        for stmt in decl_stmts {
            let s = stmt.trim();
            if s.is_empty() {
                continue;
            }
            if let Some((cur_name, query_sql)) = parse_declare_cursor(s) {
                let translated = translate_with_vars(catalog, session, &query_sql, &vars)?;
                out.push_str(&format!("cursor {cur_name} = {translated}; "));
                continue;
            }
            let (var_name, spyd_ty, init_expr) = parse_declare_var(s, &vars, catalog, session)?;
            vars.insert(var_name.to_ascii_lowercase());
            out.push_str(&format!("let {var_name}: {spyd_ty} = {init_expr}; "));
        }
    }

    let compiled_body =
        compile_begin_end(begin_part, &mut vars, &mut cursor_counter, catalog, session)?;
    out.push_str(&compiled_body);
    out.push_str(" }");
    Ok(out)
}

fn compile_begin_end(
    block: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let trimmed = strip_trailing_end(block.trim())?;
    let body_after_begin = strip_keyword_prefix(trimmed, "begin").ok_or_else(|| {
        SqlError::new(
            "42601",
            "PL/pgSQL block must start with BEGIN (or DECLARE ... BEGIN)",
        )
    })?;

    if let Some((try_part, catch_part)) = split_top_level_exception(body_after_begin) {
        let try_spyd = compile_stmt_list(try_part, vars, cursor_counter, catalog, session)?;
        let catch_stmts = parse_exception_handler(catch_part)?;
        let mut catch_vars = vars.clone();
        catch_vars.insert("sqlerrm".to_owned());
        let catch_spyd = compile_stmt_list(
            &catch_stmts,
            &mut catch_vars,
            cursor_counter,
            catalog,
            session,
        )?;
        return Ok(format!(
            "try {{ {try_spyd} }} catch sqlerrm {{ {catch_spyd} }}"
        ));
    }

    compile_stmt_list(body_after_begin, vars, cursor_counter, catalog, session)
}

fn compile_stmt_list(
    raw: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let stmts = split_pl_statements(raw)?;
    let mut out = String::new();
    for stmt in stmts {
        let s = stmt.trim();
        if s.is_empty() {
            continue;
        }
        let compiled = compile_single_stmt(s, vars, cursor_counter, catalog, session)?;
        if !compiled.is_empty() {
            out.push_str(&compiled);
            if !compiled.ends_with(';') && !compiled.ends_with('}') {
                out.push(';');
            }
            out.push(' ');
        }
    }
    Ok(out)
}

fn compile_single_stmt(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let s = strip_leading_label(s.trim())
        .trim()
        .trim_end_matches(';')
        .trim();
    if s.is_empty() {
        return Ok(String::new());
    }
    let lower = s.to_ascii_lowercase();

    // Nested DECLARE / BEGIN ... END block
    if starts_with_word(&lower, "declare") || starts_with_word(&lower, "begin") {
        let mut inner_vars = vars.clone();
        let compiled =
            compile_plpgsql_inner_block(s, &mut inner_vars, cursor_counter, catalog, session)?;
        return Ok(compiled);
    }

    // IF ... THEN ... [ELSIF ... THEN ...] [ELSE ...] END IF
    if starts_with_word(&lower, "if") {
        return compile_if(s, vars, cursor_counter, catalog, session);
    }

    // CASE ... WHEN ... THEN ... END CASE
    if starts_with_word(&lower, "case") {
        return compile_case(s, vars, cursor_counter, catalog, session);
    }

    // WHILE cond LOOP ... END LOOP
    if starts_with_word(&lower, "while") {
        return compile_while(s, vars, cursor_counter, catalog, session);
    }

    // FOR ... IN ... LOOP ... END LOOP
    if starts_with_word(&lower, "for") {
        return compile_for(s, vars, cursor_counter, catalog, session);
    }

    // LOOP ... END LOOP
    if starts_with_word(&lower, "loop") {
        let inner = extract_between_keywords(s, "loop", "end loop")?;
        let body = compile_stmt_list(&inner, vars, cursor_counter, catalog, session)?;
        return Ok(format!("while true {{ {body} }}"));
    }

    // EXIT [WHEN cond]
    if starts_with_word(&lower, "exit") {
        let rest = s[4..].trim();
        if let Some(cond) = strip_keyword_prefix(rest, "when") {
            let cond_spyd = translate_expr_with_vars(cond, vars)?;
            return Ok(format!("if {cond_spyd} {{ break }}"));
        }
        return Ok("break".to_owned());
    }

    // CONTINUE [WHEN cond]
    if starts_with_word(&lower, "continue") {
        let rest = s[8..].trim();
        if let Some(cond) = strip_keyword_prefix(rest, "when") {
            let cond_spyd = translate_expr_with_vars(cond, vars)?;
            return Ok(format!("if {cond_spyd} {{ continue }}"));
        }
        return Ok("continue".to_owned());
    }

    // FETCH [NEXT FROM | FROM] cur INTO var
    if starts_with_word(&lower, "fetch") {
        return compile_fetch(s);
    }

    // CLOSE cur
    if starts_with_word(&lower, "close") {
        let name = s[5..].trim();
        return Ok(format!("close cursor {name}"));
    }

    // SAVEPOINT / ROLLBACK TO / RELEASE
    if starts_with_word(&lower, "savepoint") {
        let sp = s[9..].trim();
        return Ok(format!("savepoint {sp}"));
    }
    if starts_with_word(&lower, "rollback") {
        let rest = s[8..].trim();
        if let Some(after_to) = strip_keyword_prefix(rest, "to") {
            let sp = strip_keyword_prefix(after_to, "savepoint")
                .unwrap_or(after_to)
                .trim();
            return Ok(format!("rollback to savepoint {sp}"));
        }
        return Err(SqlError::unsupported(
            "ROLLBACK without SAVEPOINT inside PL/pgSQL",
        ));
    }
    if starts_with_word(&lower, "release") {
        let rest = s[7..].trim();
        let sp = strip_keyword_prefix(rest, "savepoint")
            .unwrap_or(rest)
            .trim();
        return Ok(format!("release savepoint {sp}"));
    }

    // RAISE [EXCEPTION | NOTICE | ...]
    if starts_with_word(&lower, "raise") {
        return compile_raise(s, vars);
    }

    // RETURN NEXT / RETURN QUERY / RETURN [expr]
    if starts_with_word(&lower, "return") {
        let rest = s[6..].trim();
        if let Some(next_expr) = strip_keyword_prefix(rest, "next") {
            let exprs = split_top_level_commas(next_expr);
            let mut out = Vec::with_capacity(exprs.len());
            for e in exprs {
                out.push(translate_expr_with_vars(e.trim(), vars)?);
            }
            return Ok(format!("return next ({})", out.join(", ")));
        }
        if let Some(query_sql) = strip_keyword_prefix(rest, "query") {
            let spyd_q = translate_with_vars(catalog, session, query_sql.trim(), vars)?;
            return Ok(format!("return query {spyd_q}"));
        }
        if rest.is_empty() {
            return Ok("return".to_owned());
        }
        let expr_spyd = translate_expr_with_vars(rest, vars)?;
        return Ok(format!("return {expr_spyd}"));
    }

    // CALL proc(args...)
    if starts_with_word(&lower, "call") {
        let rest = s[4..].trim();
        return translate_call_like(rest, vars);
    }

    // PERFORM expr_or_call
    if starts_with_word(&lower, "perform") {
        let rest = s[7..].trim();
        if let Some((fname, args_str)) = split_call_signature(rest)
            && procedure_exists_in_session(catalog, session, fname)
        {
            return translate_call_like(&format!("{fname}({args_str})"), vars);
        }
        let expr_spyd = translate_expr_with_vars(rest, vars)?;
        return Ok(format!(
            "let _perform_discard: json = cast({expr_spyd} as json)"
        ));
    }

    // Variable assignment `var := expr` or `var = expr`
    if let Some((var_name, rhs)) = split_assignment(s)
        && vars.contains(&var_name.to_ascii_lowercase())
    {
        let rhs_spyd = translate_expr_with_vars(rhs, vars)?;
        return Ok(format!("set {var_name} = {rhs_spyd}"));
    }

    // SELECT ... INTO [STRICT] vars ...
    if starts_with_word(&lower, "select")
        && let Some((clean_sql, into_vars, strict)) = extract_select_into(s)
    {
        if find_top_level_keyword(&clean_sql, "from").is_none() {
            let expr_part = strip_keyword_prefix(&clean_sql, "select")
                .unwrap_or(&clean_sql)
                .trim();
            let exprs = split_top_level_commas(expr_part);
            if exprs.len() != into_vars.len() {
                return Err(SqlError::new(
                    "42601",
                    format!(
                        "SELECT INTO target count ({}) does not match expression count ({})",
                        into_vars.len(),
                        exprs.len()
                    ),
                ));
            }
            let mut assignments = Vec::with_capacity(into_vars.len());
            for (var, raw_expr) in into_vars.iter().zip(exprs) {
                let expr_only = match find_top_level_keyword(raw_expr.trim(), "as") {
                    Some(pos) => raw_expr.trim()[..pos].trim(),
                    None => raw_expr.trim(),
                };
                let spyd_expr = translate_expr_with_vars(expr_only, vars)?;
                assignments.push(format!("set {var} = {spyd_expr}"));
            }
            return Ok(assignments.join("; "));
        }
        let translated_q = translate_with_vars(catalog, session, &clean_sql, vars)?;
        return Ok(format!(
            "select_into {}({}) as {}",
            if strict { "strict " } else { "" },
            into_vars.join(", "),
            translated_q
        ));
    }

    // Embedded SQL statement (SELECT / INSERT / UPDATE / DELETE)
    translate_with_vars(catalog, session, s, vars)
}

fn compile_plpgsql_inner_block(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let (decl_part, begin_part) = split_declare_and_begin(s)?;
    let mut out = String::from("{ ");
    if let Some(decl) = decl_part {
        for stmt in split_pl_statements(decl)? {
            let trimmed = stmt.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((cur_name, query_sql)) = parse_declare_cursor(trimmed) {
                let translated = translate_with_vars(catalog, session, &query_sql, vars)?;
                out.push_str(&format!("cursor {cur_name} = {translated}; "));
                continue;
            }
            let (var_name, spyd_ty, init_expr) =
                parse_declare_var(trimmed, vars, catalog, session)?;
            vars.insert(var_name.to_ascii_lowercase());
            out.push_str(&format!("let {var_name}: {spyd_ty} = {init_expr}; "));
        }
    }
    let body = compile_begin_end(begin_part, vars, cursor_counter, catalog, session)?;
    out.push_str(&body);
    out.push_str(" }");
    Ok(out)
}

fn translate_call_like(call_str: &str, vars: &HashSet<String>) -> Result<String, SqlError> {
    let Some((name, args_raw)) = split_call_signature(call_str) else {
        return Err(SqlError::new(
            "42601",
            format!("invalid CALL syntax `{call_str}`"),
        ));
    };
    let args = if args_raw.trim().is_empty() {
        Vec::new()
    } else {
        split_top_level_commas(args_raw)
    };
    let mut spyd_args = Vec::with_capacity(args.len());
    for a in args {
        spyd_args.push(translate_expr_with_vars(a.trim(), vars)?);
    }
    Ok(format!("call {name}({})", spyd_args.join(", ")))
}

fn compile_if(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let body = strip_trailing_keyword_pair(s, "end", "if")?;
    let rest =
        strip_keyword_prefix(body, "if").ok_or_else(|| SqlError::new("42601", "expected IF"))?;

    // Scan top-level THEN / ELSIF / ELSE inside IF ... END IF
    let mut out = String::new();
    let mut pos = 0usize;
    let mut first = true;

    loop {
        let then_pos = find_top_level_keyword(&rest[pos..], "then")
            .ok_or_else(|| SqlError::new("42601", "expected THEN in IF statement"))?
            + pos;
        let cond_str = rest[pos..then_pos].trim();
        let cond_spyd = translate_expr_with_vars(cond_str, vars)?;
        pos = then_pos + 4;

        let next_elsif = find_top_level_keyword(&rest[pos..], "elsif").map(|i| pos + i);
        let next_elseif = find_top_level_keyword(&rest[pos..], "elseif").map(|i| pos + i);
        let next_else = find_top_level_keyword(&rest[pos..], "else").map(|i| pos + i);

        let next_branch = [next_elsif, next_elseif, next_else]
            .into_iter()
            .flatten()
            .min();

        let branch_end = next_branch.unwrap_or(rest.len());
        let branch_sql = &rest[pos..branch_end];
        let mut b_vars = vars.clone();
        let branch_spyd =
            compile_stmt_list(branch_sql, &mut b_vars, cursor_counter, catalog, session)?;

        if first {
            out.push_str(&format!("if {cond_spyd} {{ {branch_spyd} }}"));
            first = false;
        } else {
            out.push_str(&format!(" else if {cond_spyd} {{ {branch_spyd} }}"));
        }

        match next_branch {
            None => break,
            Some(idx) if Some(idx) == next_elsif => {
                pos = idx + 5;
            }
            Some(idx) if Some(idx) == next_elseif => {
                pos = idx + 6;
            }
            Some(idx) => {
                let else_sql = &rest[idx + 4..];
                let mut e_vars = vars.clone();
                let else_spyd =
                    compile_stmt_list(else_sql, &mut e_vars, cursor_counter, catalog, session)?;
                out.push_str(&format!(" else {{ {else_spyd} }}"));
                break;
            }
        }
    }
    Ok(out)
}

fn compile_case(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let body = strip_trailing_keyword_pair(s, "end", "case")?;
    let rest = strip_keyword_prefix(body, "case")
        .ok_or_else(|| SqlError::new("42601", "expected CASE"))?;

    let first_when = find_top_level_keyword(rest, "when")
        .ok_or_else(|| SqlError::new("42601", "CASE needs WHEN"))?;
    let subject_raw = rest[..first_when].trim();
    let mut out = if subject_raw.is_empty() {
        String::from("case { ")
    } else {
        let subj_spyd = translate_expr_with_vars(subject_raw, vars)?;
        format!("case {subj_spyd} {{ ")
    };

    let mut pos = first_when;
    loop {
        pos += 4; // skip WHEN
        let then_pos = find_top_level_keyword(&rest[pos..], "then")
            .ok_or_else(|| SqlError::new("42601", "CASE WHEN needs THEN"))?
            + pos;
        let when_expr = translate_expr_with_vars(rest[pos..then_pos].trim(), vars)?;
        pos = then_pos + 4;
        let next_when = find_top_level_keyword(&rest[pos..], "when").map(|i| pos + i);
        let next_else = find_top_level_keyword(&rest[pos..], "else").map(|i| pos + i);
        let next = [next_when, next_else].into_iter().flatten().min();
        let end = next.unwrap_or(rest.len());
        let mut b_vars = vars.clone();
        let branch = compile_stmt_list(
            &rest[pos..end],
            &mut b_vars,
            cursor_counter,
            catalog,
            session,
        )?;
        out.push_str(&format!("when {when_expr} {{ {branch} }} "));
        match next {
            None => break,
            Some(i) if Some(i) == next_when => pos = i,
            Some(i) => {
                let mut e_vars = vars.clone();
                let else_spyd = compile_stmt_list(
                    &rest[i + 4..],
                    &mut e_vars,
                    cursor_counter,
                    catalog,
                    session,
                )?;
                out.push_str(&format!("else {{ {else_spyd} }} "));
                break;
            }
        }
    }
    out.push('}');
    Ok(out)
}

fn compile_while(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let body = strip_trailing_keyword_pair(s, "end", "loop")?;
    let rest = strip_keyword_prefix(body, "while")
        .ok_or_else(|| SqlError::new("42601", "expected WHILE"))?;
    let loop_pos = find_top_level_keyword(rest, "loop")
        .ok_or_else(|| SqlError::new("42601", "WHILE needs LOOP"))?;
    let cond = translate_expr_with_vars(rest[..loop_pos].trim(), vars)?;
    let mut b_vars = vars.clone();
    let inner = compile_stmt_list(
        &rest[loop_pos + 4..],
        &mut b_vars,
        cursor_counter,
        catalog,
        session,
    )?;
    Ok(format!("while {cond} {{ {inner} }}"))
}

fn compile_for(
    s: &str,
    vars: &mut HashSet<String>,
    cursor_counter: &mut usize,
    catalog: &Catalog,
    session: &Session,
) -> Result<String, SqlError> {
    let body = strip_trailing_keyword_pair(s, "end", "loop")?;
    let rest =
        strip_keyword_prefix(body, "for").ok_or_else(|| SqlError::new("42601", "expected FOR"))?;
    let in_pos =
        find_top_level_keyword(rest, "in").ok_or_else(|| SqlError::new("42601", "FOR needs IN"))?;
    let var_name = rest[..in_pos].trim();
    let after_in = rest[in_pos + 2..].trim();
    let loop_pos = find_top_level_keyword(after_in, "loop")
        .ok_or_else(|| SqlError::new("42601", "FOR needs LOOP"))?;
    let iter_spec = after_in[..loop_pos].trim();
    let loop_body_sql = after_in[loop_pos + 4..].trim();

    let mut b_vars = vars.clone();
    b_vars.insert(var_name.to_ascii_lowercase());
    let compiled_body =
        compile_stmt_list(loop_body_sql, &mut b_vars, cursor_counter, catalog, session)?;

    // Check integer range `FOR i IN [REVERSE] a..b [BY step]`
    if let Some((reverse, start_raw, end_raw, step_raw)) = parse_int_range_spec(iter_spec) {
        *cursor_counter += 1;
        let n = *cursor_counter;
        let end_var = format!("_for_end_{n}");
        let step_expr = if let Some(sr) = step_raw {
            translate_expr_with_vars(&sr, vars)?
        } else {
            "1".to_owned()
        };
        let s_expr = translate_expr_with_vars(&start_raw, vars)?;
        let e_expr = translate_expr_with_vars(&end_raw, vars)?;
        return Ok(if reverse {
            format!(
                "let {var_name}: i64 = cast({s_expr} as i64); let {end_var}: i64 = cast({e_expr} as i64); \
                 while ${var_name} >= ${end_var} {{ {compiled_body} set {var_name} = ${var_name} - cast({step_expr} as i64); }}"
            )
        } else {
            format!(
                "let {var_name}: i64 = cast({s_expr} as i64); let {end_var}: i64 = cast({e_expr} as i64); \
                 while ${var_name} <= ${end_var} {{ {compiled_body} set {var_name} = ${var_name} + cast({step_expr} as i64); }}"
            )
        });
    }

    // Cursor or query FOR loop
    let spec_stripped = strip_outer_parens(iter_spec);
    if starts_with_word(&spec_stripped.to_ascii_lowercase(), "select") {
        let translated_q = translate_with_vars(catalog, session, spec_stripped, vars)?;
        *cursor_counter += 1;
        let cur_name = format!("_for_cur_{}", *cursor_counter);
        Ok(format!(
            "cursor {cur_name} = {translated_q}; for {var_name} in cursor {cur_name} {{ {compiled_body} }}"
        ))
    } else {
        Ok(format!(
            "for {var_name} in cursor {spec_stripped} {{ {compiled_body} }}"
        ))
    }
}

fn compile_fetch(s: &str) -> Result<String, SqlError> {
    let rest = s[5..].trim();
    let after_next = strip_keyword_prefix(rest, "next").unwrap_or(rest).trim();
    let after_from = strip_keyword_prefix(after_next, "from")
        .unwrap_or(after_next)
        .trim();
    let into_pos = find_top_level_keyword(after_from, "into")
        .ok_or_else(|| SqlError::new("42601", "FETCH needs INTO"))?;
    let cur = after_from[..into_pos].trim();
    let var = after_from[into_pos + 4..].trim();
    Ok(format!("fetch from cursor {cur} into {var}"))
}

fn compile_raise(s: &str, vars: &HashSet<String>) -> Result<String, SqlError> {
    let rest = s[5..].trim();
    let upper = rest.to_ascii_uppercase();
    let is_non_fatal = upper.starts_with("NOTICE")
        || upper.starts_with("INFO")
        || upper.starts_with("LOG")
        || upper.starts_with("WARNING")
        || upper.starts_with("DEBUG");
    if is_non_fatal {
        return Ok(String::new());
    }
    let msg_raw = strip_keyword_prefix(rest, "exception")
        .unwrap_or(rest)
        .trim();
    let parts = split_top_level_commas(msg_raw);
    if parts.is_empty() || msg_raw.is_empty() {
        return Ok("raise \"PL/pgSQL exception\"".to_owned());
    }
    let mut expr_str = translate_expr_with_vars(parts[0].trim(), vars)?;
    for arg in &parts[1..] {
        let arg_spyd = translate_expr_with_vars(arg.trim(), vars)?;
        expr_str = format!("concat({expr_str}, concat(\" \", cast({arg_spyd} as text)))");
    }
    Ok(format!("raise {expr_str}"))
}

fn parse_declare_cursor(s: &str) -> Option<(String, String)> {
    // Support both `cur CURSOR FOR SELECT ...` and `CURSOR cur FOR SELECT ...`
    let tokens = split_header_prefix(s);
    if tokens.len() >= 4 && tokens[1].eq_ignore_ascii_case("cursor") {
        let cur = tokens[0].to_owned();
        if let Some(for_pos) = find_top_level_keyword(s, "for") {
            return Some((cur, s[for_pos + 3..].trim().to_owned()));
        }
    }
    if tokens.len() >= 4 && tokens[0].eq_ignore_ascii_case("cursor") {
        let cur = tokens[1].to_owned();
        if let Some(for_pos) = find_top_level_keyword(s, "for") {
            return Some((cur, s[for_pos + 3..].trim().to_owned()));
        }
    }
    None
}

fn parse_declare_var(
    s: &str,
    vars: &HashSet<String>,
    catalog: &Catalog,
    session: &Session,
) -> Result<(String, String, String), SqlError> {
    let s = s.trim().trim_end_matches(';').trim();
    let _ = catalog;
    let _ = session;
    let first_ws = s
        .find(|c: char| c.is_whitespace())
        .ok_or_else(|| SqlError::new("42601", format!("invalid DECLARE item `{s}`")))?;
    let var_name = s[..first_ws].trim().to_owned();
    let mut rest = s[first_ws..].trim();
    if let Some(after) = strip_keyword_prefix(rest, "constant") {
        rest = after.trim();
    }

    // Split initializer `:=`, `=`, or `DEFAULT` at top level
    let (ty_part, init_raw) = if let Some(idx) = find_top_level_str(rest, ":=") {
        (rest[..idx].trim(), Some(rest[idx + 2..].trim()))
    } else if let Some(idx) = find_top_level_str(rest, "=") {
        (rest[..idx].trim(), Some(rest[idx + 1..].trim()))
    } else if let Some(idx) = find_top_level_keyword(rest, "default") {
        (rest[..idx].trim(), Some(rest[idx + 7..].trim()))
    } else {
        (rest, None)
    };

    let ty_clean = strip_trailing_keyword_pair_opt(ty_part, "not", "null");
    let spyd_ty = pg_type_name_to_spyd(ty_clean)?;
    let init_spyd = match init_raw {
        Some(expr) => translate_expr_with_vars(expr, vars)?,
        None => format!("cast(null as {spyd_ty})"),
    };
    Ok((var_name, spyd_ty, init_spyd))
}

pub(crate) fn pg_type_name_to_spyd(raw: &str) -> Result<String, SqlError> {
    let lower = raw.trim().to_ascii_lowercase();
    let base = lower.split('(').next().unwrap_or(&lower).trim();
    Ok(match base {
        "bool" | "boolean" => "bool".to_owned(),
        "smallint" | "int2" | "i16" => "i16".to_owned(),
        "integer" | "int" | "int4" | "i32" => "i32".to_owned(),
        "bigint" | "int8" | "i64" => "i64".to_owned(),
        "u8" => "u8".to_owned(),
        "u16" => "u16".to_owned(),
        "u32" => "u32".to_owned(),
        "u64" => "u64".to_owned(),
        "i8" => "i8".to_owned(),
        "real" | "float4" | "f32" => "f32".to_owned(),
        "double precision" | "double" | "float8" | "float" | "f64" => "f64".to_owned(),
        "numeric" | "decimal" => "decimal(38, 9)".to_owned(),
        "text" | "varchar" | "character varying" | "char" | "string" => "text".to_owned(),
        "bytea" | "bytes" => "bytes".to_owned(),
        "json" | "jsonb" | "record" => "json".to_owned(),
        "uuid" => "uuid".to_owned(),
        "date" => "date".to_owned(),
        "timestamp"
        | "timestamptz"
        | "timestamp with time zone"
        | "timestamp without time zone" => "timestamp".to_owned(),
        other => return Err(SqlError::unsupported(format!("PL/pgSQL type `{other}`"))),
    })
}

fn split_declare_and_begin(s: &str) -> Result<(Option<&str>, &str), SqlError> {
    let lower = s.to_ascii_lowercase();
    if starts_with_word(&lower, "declare") {
        let after_decl = &s[7..];
        let begin_pos = find_top_level_keyword(after_decl, "begin")
            .ok_or_else(|| SqlError::new("42601", "DECLARE block missing BEGIN"))?;
        Ok((Some(&after_decl[..begin_pos]), &after_decl[begin_pos..]))
    } else {
        Ok((None, s))
    }
}

fn strip_leading_label(s: &str) -> &str {
    if s.starts_with("<<")
        && let Some(end) = s.find(">>")
    {
        return s[end + 2..].trim_start();
    }
    s
}

fn strip_trailing_end(s: &str) -> Result<&str, SqlError> {
    let trimmed = s.trim().trim_end_matches(';').trim();
    if let Some(pos) = rfind_top_level_keyword(trimmed, "end") {
        return Ok(trimmed[..pos].trim());
    }
    Err(SqlError::new("42601", "PL/pgSQL BEGIN block missing END"))
}

fn strip_trailing_keyword_pair<'a>(s: &'a str, k1: &str, k2: &str) -> Result<&'a str, SqlError> {
    let trimmed = s.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.ends_with(k2) {
        let before_k2 = trimmed[..trimmed.len() - k2.len()].trim_end();
        if before_k2.to_ascii_lowercase().ends_with(k1) {
            return Ok(before_k2[..before_k2.len() - k1.len()].trim_end());
        }
    }
    Err(SqlError::new(
        "42601",
        format!("expected END {} in PL/pgSQL block", k2.to_ascii_uppercase()),
    ))
}

fn strip_trailing_keyword_pair_opt<'a>(s: &'a str, k1: &str, k2: &str) -> &'a str {
    let trimmed = s.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower.ends_with(k2) {
        let before_k2 = trimmed[..trimmed.len() - k2.len()].trim_end();
        if before_k2.to_ascii_lowercase().ends_with(k1) {
            return before_k2[..before_k2.len() - k1.len()].trim_end();
        }
    }
    trimmed
}

fn split_top_level_exception(s: &str) -> Option<(&str, &str)> {
    let idx = find_top_level_keyword(s, "exception")?;
    Some((s[..idx].trim(), s[idx + 9..].trim()))
}

fn parse_exception_handler(s: &str) -> Result<String, SqlError> {
    let rest = s.trim();
    if find_top_level_keyword(rest, "when").is_some()
        && let Some(then_pos) = find_top_level_keyword(rest, "then")
    {
        return Ok(rest[then_pos + 4..].trim().to_owned());
    }
    Ok(rest.to_owned())
}

fn split_assignment(s: &str) -> Option<(&str, &str)> {
    if let Some(idx) = find_top_level_str(s, ":=") {
        let lhs = s[..idx].trim();
        let rhs = s[idx + 2..].trim();
        if !lhs.is_empty() && lhs.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Some((lhs, rhs));
        }
    }
    None
}

fn extract_select_into(s: &str) -> Option<(String, Vec<String>, bool)> {
    let into_pos = find_top_level_keyword(s, "into")?;
    let before = s[..into_pos].trim();
    let after_into = s[into_pos + 4..].trim();
    let (strict, after_strict) = if let Some(a) = strip_keyword_prefix(after_into, "strict") {
        (true, a.trim())
    } else {
        (false, after_into)
    };
    let rest_kw_pos = [
        find_top_level_keyword(after_strict, "from"),
        find_top_level_keyword(after_strict, "where"),
        find_top_level_keyword(after_strict, "group"),
        find_top_level_keyword(after_strict, "order"),
        find_top_level_keyword(after_strict, "limit"),
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or(after_strict.len());
    let target_list = after_strict[..rest_kw_pos].trim();
    let tail = after_strict[rest_kw_pos..].trim();
    let targets: Vec<String> = split_top_level_commas(target_list)
        .into_iter()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .collect();
    if targets.is_empty() {
        return None;
    }
    let clean_sql = if tail.is_empty() {
        before.to_owned()
    } else {
        format!("{before} {tail}")
    };
    Some((clean_sql, targets, strict))
}

fn parse_int_range_spec(spec: &str) -> Option<(bool, String, String, Option<String>)> {
    let (reverse, rest) = if let Some(r) = strip_keyword_prefix(spec, "reverse") {
        (true, r.trim())
    } else {
        (false, spec.trim())
    };
    let dots = find_top_level_str(rest, "..")?;
    let start = rest[..dots].trim().to_owned();
    let after_dots = rest[dots + 2..].trim();
    if let Some(by_pos) = find_top_level_keyword(after_dots, "by") {
        let end = after_dots[..by_pos].trim().to_owned();
        let step = after_dots[by_pos + 2..].trim().to_owned();
        Some((reverse, start, end, Some(step)))
    } else {
        Some((reverse, start, after_dots.to_owned(), None))
    }
}

fn split_call_signature(s: &str) -> Option<(&str, &str)> {
    let lp = s.find('(')?;
    let rp = s.rfind(')')?;
    if rp < lp {
        return None;
    }
    Some((s[..lp].trim(), &s[lp + 1..rp]))
}

fn strip_outer_parens(s: &str) -> &str {
    let t = s.trim();
    if t.starts_with('(') && t.ends_with(')') {
        t[1..t.len() - 1].trim()
    } else {
        t
    }
}

fn split_header_prefix(s: &str) -> Vec<&str> {
    s.split_whitespace().take(4).collect()
}

fn extract_between_keywords(s: &str, start_kw: &str, end_kw: &str) -> Result<String, SqlError> {
    let body = strip_keyword_prefix(s, start_kw)
        .ok_or_else(|| SqlError::new("42601", format!("expected {start_kw}")))?;
    let parts: Vec<&str> = end_kw.split_whitespace().collect();
    if parts.len() == 2 {
        Ok(strip_trailing_keyword_pair(body, parts[0], parts[1])?.to_owned())
    } else {
        Ok(body.to_owned())
    }
}

/// Split semicolon-separated PL/pgSQL statements while tracking nested IF/CASE/LOOP/BEGIN blocks.
pub(crate) fn split_pl_statements(input: &str) -> Result<Vec<String>, SqlError> {
    let bytes = input.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut block_depth = 0usize;

    while i < bytes.len() {
        if let Some(next_i) = skip_non_code(input, i) {
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b';' if paren_depth == 0 && block_depth == 0 => {
                let slice = input[start..i].trim();
                if !slice.is_empty() {
                    out.push(slice.to_owned());
                }
                i += 1;
                start = i;
            }
            _ => {
                if paren_depth == 0 && is_word_start(bytes, i) {
                    let word_end = scan_word_end(bytes, i);
                    let word = &input[i..word_end];
                    if word.eq_ignore_ascii_case("begin")
                        || word.eq_ignore_ascii_case("if")
                        || word.eq_ignore_ascii_case("case")
                        || word.eq_ignore_ascii_case("loop")
                    {
                        if !((word.eq_ignore_ascii_case("case")
                            || word.eq_ignore_ascii_case("if")
                            || word.eq_ignore_ascii_case("loop"))
                            && is_end_case_or_if_suffix(input, i))
                        {
                            block_depth += 1;
                        }
                    } else if word.eq_ignore_ascii_case("end") {
                        block_depth = block_depth.saturating_sub(1);
                    }
                    i = word_end;
                } else {
                    i += 1;
                }
            }
        }
    }
    let tail = input[start..].trim();
    if !tail.is_empty() {
        out.push(tail.to_owned());
    }
    Ok(out)
}

fn is_end_case_or_if_suffix(input: &str, pos: usize) -> bool {
    let before = input[..pos].trim_end();
    before
        .split_whitespace()
        .last()
        .is_some_and(|w| w.eq_ignore_ascii_case("end"))
}

fn skip_non_code(input: &str, i: usize) -> Option<usize> {
    let bytes = input.as_bytes();
    if bytes[i] == b'\'' {
        let mut j = i + 1;
        while j < bytes.len() {
            if bytes[j] == b'\'' {
                if j + 1 < bytes.len() && bytes[j + 1] == b'\'' {
                    j += 2;
                    continue;
                }
                return Some(j + 1);
            }
            j += 1;
        }
        return Some(bytes.len());
    }
    if bytes[i] == b'"' {
        let mut j = i + 1;
        while j < bytes.len() {
            if bytes[j] == b'"' {
                return Some(j + 1);
            }
            j += 1;
        }
        return Some(bytes.len());
    }
    if bytes[i] == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
        let mut j = i + 2;
        while j < bytes.len() && bytes[j] != b'\n' {
            j += 1;
        }
        return Some(j);
    }
    if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
        if let Some(end) = input[i + 2..].find("*/") {
            return Some(i + 2 + end + 2);
        }
        return Some(bytes.len());
    }
    if bytes[i] == b'$'
        && let Some((tag_len, close_pos)) = scan_dollar_quote(input, i)
    {
        let _ = tag_len;
        return Some(close_pos);
    }
    None
}

pub(crate) fn scan_dollar_quote(input: &str, start: usize) -> Option<(usize, usize)> {
    let bytes = input.as_bytes();
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let mut end_tag = start + 1;
    while end_tag < bytes.len()
        && (bytes[end_tag].is_ascii_alphanumeric() || bytes[end_tag] == b'_')
    {
        end_tag += 1;
    }
    if bytes.get(end_tag) != Some(&b'$') {
        return None;
    }
    let tag = &input[start..=end_tag];
    let after_open = end_tag + 1;
    let rel_close = input[after_open..].find(tag)?;
    Some((tag.len(), after_open + rel_close + tag.len()))
}

fn is_word_start(bytes: &[u8], i: usize) -> bool {
    (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_')
        && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
}

fn scan_word_end(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    i
}

pub(crate) fn starts_with_word(lower: &str, word: &str) -> bool {
    if !lower.starts_with(word) {
        return false;
    }
    let rest = &lower[word.len()..];
    rest.is_empty()
        || rest
            .as_bytes()
            .first()
            .is_some_and(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
}

fn strip_keyword_prefix<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let t = s.trim_start();
    let lower = t.to_ascii_lowercase();
    if starts_with_word(&lower, kw) {
        Some(t[kw.len()..].trim_start())
    } else {
        None
    }
}

fn find_top_level_keyword(input: &str, kw: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut block_depth = 0usize;
    while i < bytes.len() {
        if let Some(next_i) = skip_non_code(input, i) {
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            _ => {
                if is_word_start(bytes, i) {
                    let end = scan_word_end(bytes, i);
                    let word = &input[i..end];
                    if paren_depth == 0 && block_depth == 0 && word.eq_ignore_ascii_case(kw) {
                        return Some(i);
                    }
                    if word.eq_ignore_ascii_case("begin")
                        || word.eq_ignore_ascii_case("if")
                        || word.eq_ignore_ascii_case("case")
                        || word.eq_ignore_ascii_case("loop")
                    {
                        if !((word.eq_ignore_ascii_case("case")
                            || word.eq_ignore_ascii_case("if")
                            || word.eq_ignore_ascii_case("loop"))
                            && is_end_case_or_if_suffix(input, i))
                        {
                            block_depth += 1;
                        }
                    } else if word.eq_ignore_ascii_case("end") {
                        block_depth = block_depth.saturating_sub(1);
                    }
                    i = end;
                } else {
                    i += 1;
                }
            }
        }
    }
    None
}

fn rfind_top_level_keyword(input: &str, kw: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut last = None;
    while i < bytes.len() {
        if let Some(next_i) = skip_non_code(input, i) {
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            _ => {
                if paren_depth == 0 && is_word_start(bytes, i) {
                    let end = scan_word_end(bytes, i);
                    if input[i..end].eq_ignore_ascii_case(kw) {
                        last = Some(i);
                    }
                    i = end;
                } else {
                    i += 1;
                }
            }
        }
    }
    last
}

fn find_top_level_str(input: &str, needle: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    while i < bytes.len() {
        if let Some(next_i) = skip_non_code(input, i) {
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            _ => {
                if paren_depth == 0 && input[i..].starts_with(needle) {
                    return Some(i);
                }
                i += 1;
            }
        }
    }
    None
}

pub(crate) fn split_top_level_commas(input: &str) -> Vec<&str> {
    let bytes = input.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    while i < bytes.len() {
        if let Some(next_i) = skip_non_code(input, i) {
            i = next_i;
            continue;
        }
        match bytes[i] {
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                i += 1;
            }
            b',' if paren_depth == 0 => {
                out.push(&input[start..i]);
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    if start <= input.len() {
        let tail = input[start..].trim();
        if !tail.is_empty() || !out.is_empty() {
            out.push(&input[start..]);
        }
    }
    out
}

fn procedure_exists_in_session(catalog: &Catalog, session: &Session, raw_name: &str) -> bool {
    let clean = raw_name.trim().trim_matches('"');
    if let Some((schema, name)) = clean.split_once('.') {
        return catalog
            .procedure_in(
                schema.trim().trim_matches('"'),
                name.trim().trim_matches('"'),
            )
            .is_some();
    }
    for schema in session.search_path() {
        let resolved = if schema == "$user" {
            session.user()
        } else {
            schema.as_str()
        };
        if catalog.procedure_in(resolved, clean).is_some() {
            return true;
        }
    }
    catalog.procedure_in("public", clean).is_some()
}
