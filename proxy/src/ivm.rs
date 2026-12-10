use crate::diff::{ColumnDef, Row};
use crate::state::{SettleWindow, WatchExecResult};
use serde::Deserialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmAggKind {
    Count,
    Sum,
    Avg,
}

impl IvmAggKind {
    pub fn as_str(self) -> &'static str {
        match self {
            IvmAggKind::Count => "count",
            IvmAggKind::Sum => "sum",
            IvmAggKind::Avg => "avg",
        }
    }

    pub fn default_col_name(self) -> &'static str {
        self.as_str()
    }

    pub fn type_oid(self) -> u32 {
        match self {
            IvmAggKind::Count => 20, // INT8OID
            IvmAggKind::Sum => 701,  // FLOAT8OID (ivm.c emits %.15g)
            IvmAggKind::Avg => 701,  // FLOAT8OID
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmOrderDir {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IvmOrderTarget {
    Group,
    Agg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IvmAggSpec {
    pub table: String,
    pub agg_kind: IvmAggKind,
    pub agg_col: Option<String>,
    pub group_col: Option<String>,
    pub where_sql: Option<String>,
    pub group_alias: Option<String>,
    pub agg_alias: String,
    pub order_by: Option<(IvmOrderTarget, IvmOrderDir)>,
}

/// JSON payload returned by `SELECT kyber.ivm_sql_register(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmSqlRegisterReply {
    pub supported: bool,
    #[serde(default)]
    #[allow(dead_code)]
    pub reason: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub view_id: i64,
    #[serde(default)]
    pub rel_oids: Vec<u32>,
    #[serde(default)]
    pub cols: Vec<ColumnDef>,
    #[serde(default)]
    pub rows: Vec<Row>,
    #[serde(default)]
    pub csn: u64,
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

impl IvmSqlRegisterReply {
    pub fn into_watch_exec_result(self) -> WatchExecResult {
        WatchExecResult {
            csn: self.csn,
            locks: 0,
            cols: self.cols,
            rows: self.rows,
            mode: Some("ivm".to_string()),
            readset: None,
            rerun: false,
            settle: self.settle,
        }
    }
}

/// JSON payload returned by `SELECT kyber.ivm_sql_sync(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmSqlSyncReply {
    #[allow(dead_code)]
    pub view_id: i64,
    #[serde(default)]
    pub overrun: bool,
    #[serde(default)]
    pub cols: Vec<ColumnDef>,
    #[serde(default)]
    pub rows: Vec<Row>,
    #[serde(default)]
    pub csn: u64,
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

impl IvmSqlSyncReply {
    pub fn into_watch_exec_result(self) -> WatchExecResult {
        WatchExecResult {
            csn: self.csn,
            locks: 0,
            cols: self.cols,
            rows: self.rows,
            mode: Some("ivm".to_string()),
            readset: None,
            rerun: false,
            settle: self.settle,
        }
    }
}

/// JSON payload returned by `SELECT kyber.ivm_agg_register(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmRegisterReply {
    #[allow(dead_code)]
    pub view_id: i64,
    pub groups: serde_json::Map<String, serde_json::Value>,
    /// Every commit at or below it is in `groups`.
    pub csn: u64,
    /// The transactions that wrote before the table was watched and had not ended at its scan: a commit of one leaves
    /// the view stale, so it reaches the query by its xid, as a run's settle window does.
    #[serde(default)]
    pub settle: Option<SettleWindow>,
    #[serde(default)]
    #[allow(dead_code)]
    pub ring_pos: u64,
}

/// JSON payload returned by `SELECT kyber.ivm_agg_sync(...)`.
#[derive(Debug, Clone, Deserialize)]
pub struct IvmSyncReply {
    #[allow(dead_code)]
    pub view_id: i64,
    #[serde(default)]
    #[allow(dead_code)]
    pub txns: i32,
    #[serde(default)]
    #[allow(dead_code)]
    pub rows: i32,
    #[serde(default)]
    pub overrun: bool,
    pub groups: serde_json::Map<String, serde_json::Value>,
    pub csn: u64,
    #[serde(default)]
    pub settle: Option<SettleWindow>,
}

/// Conservative SQL pattern recognizer for single-table Z-Set IVM aggregates:
/// - `SELECT COUNT(*) [AS alias] FROM tbl [WHERE cond]`
/// - `SELECT COUNT(col)|SUM(col)|AVG(col) [AS alias] FROM tbl [WHERE cond]`
/// - `SELECT grp [AS galias], COUNT(*)|COUNT(col)|SUM(col)|AVG(col) [AS aalias] FROM tbl [WHERE cond] GROUP BY grp [ORDER BY ...]`
///
/// Rejects `$` parameters, joins, subqueries, DISTINCT, HAVING, LIMIT, OFFSET,
/// CTEs, window functions, set operations, multiple aggregates, table aliases,
/// comments, and clock/volatile functions so false positives are impossible.
pub fn detect_ivm_agg(sql: &str) -> Option<IvmAggSpec> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }

    // Reject comments, multiple statements, or `$` parameters anywhere outside quotes
    // (conservatively reject anywhere in the query string to guarantee zero false positives).
    if trimmed.contains(';')
        || trimmed.contains("--")
        || trimmed.contains("/*")
        || trimmed.contains("*/")
        || has_dollar_param(trimmed)
    {
        return None;
    }

    // Tokenize at top-level (tracking single-quoted strings and parenthesized depth).
    let tokens = scan_top_level_tokens(trimmed)?;
    if tokens.is_empty() || !tokens[0].text.eq_ignore_ascii_case("SELECT") {
        return None;
    }

    // Reject disallowed keywords anywhere in the query outside string literals.
    if contains_forbidden_keyword(trimmed) {
        return None;
    }

    // Locate top-level clause keywords: FROM, optional WHERE, optional GROUP BY, optional ORDER BY.
    let from_idx = find_top_keyword(&tokens, 1, "FROM")?;
    if from_idx <= 1 {
        return None;
    }

    let select_slice = trimmed[tokens[0].end..tokens[from_idx].start].trim();

    // Parse clause boundaries after FROM.
    let after_from = from_idx + 1;
    if after_from >= tokens.len() {
        return None;
    }

    let where_idx = find_top_keyword(&tokens, after_from, "WHERE");
    let group_idx = find_top_keyword(&tokens, after_from, "GROUP");
    let order_idx = find_top_keyword(&tokens, after_from, "ORDER");

    // Ensure clause order is strictly FROM < WHERE < GROUP < ORDER if present.
    let mut prev_pos = from_idx;
    if let Some(w) = where_idx {
        if w <= prev_pos {
            return None;
        }
        prev_pos = w;
    }
    if let Some(g) = group_idx {
        if g <= prev_pos {
            return None;
        }
        prev_pos = g;
    }
    if let Some(o) = order_idx {
        if o <= prev_pos {
            return None;
        }
    }

    // Extract FROM table clause (must be a single table name, optional schema.table, NO alias/join).
    let from_end = where_idx
        .or(group_idx)
        .or(order_idx)
        .map(|i| tokens[i].start)
        .unwrap_or(trimmed.len());
    let from_slice = trimmed[tokens[from_idx].end..from_end].trim();
    if !is_simple_table_ref(from_slice) {
        return None;
    }
    let table = from_slice.to_string();

    // Extract optional WHERE condition.
    let where_sql = if let Some(w) = where_idx {
        let w_end = group_idx
            .or(order_idx)
            .map(|i| tokens[i].start)
            .unwrap_or(trimmed.len());
        let cond = trimmed[tokens[w].end..w_end].trim();
        if cond.is_empty() {
            return None;
        }
        Some(cond.to_string())
    } else {
        None
    };

    // Extract optional GROUP BY column (must be single simple identifier).
    let group_by_col = if let Some(g) = group_idx {
        if g + 1 >= tokens.len() || !tokens[g + 1].text.eq_ignore_ascii_case("BY") {
            return None;
        }
        let g_end = order_idx.map(|i| tokens[i].start).unwrap_or(trimmed.len());
        let g_slice = trimmed[tokens[g + 1].end..g_end].trim();
        if !is_simple_ident(g_slice) {
            return None;
        }
        Some(g_slice.to_string())
    } else {
        None
    };

    // Parse SELECT list items (split on top-level commas).
    let select_items = split_top_level_commas(select_slice)?;
    let (group_col, group_alias, agg_kind, agg_col, agg_alias) = match select_items.as_slice() {
        [agg_item] => {
            if group_by_col.is_some() {
                return None;
            }
            let (kind, col, alias) = parse_agg_select_item(agg_item)?;
            (None, None, kind, col, alias)
        }
        [grp_item, agg_item] => {
            let gb = group_by_col.as_ref()?;
            let (g_col, g_alias) = parse_group_select_item(grp_item)?;
            if !g_col.eq_ignore_ascii_case(gb) {
                return None;
            }
            let (kind, col, alias) = parse_agg_select_item(agg_item)?;
            (Some(g_col), Some(g_alias), kind, col, alias)
        }
        _ => return None,
    };

    // Parse optional ORDER BY clause (must be a single simple term matching group or agg).
    let order_by = if let Some(o) = order_idx {
        if o + 1 >= tokens.len() || !tokens[o + 1].text.eq_ignore_ascii_case("BY") {
            return None;
        }
        let o_slice = trimmed[tokens[o + 1].end..].trim();
        let spec = parse_order_by(
            o_slice,
            group_col.as_deref(),
            group_alias.as_deref(),
            &agg_alias,
            agg_kind,
            agg_col.as_deref(),
        )?;
        Some(spec)
    } else {
        None
    };

    Some(IvmAggSpec {
        table,
        agg_kind,
        agg_col,
        group_col,
        where_sql,
        group_alias,
        agg_alias,
        order_by,
    })
}

/// Convert the `groups` JSON object returned by `kyber.ivm_agg_register` or
/// `kyber.ivm_agg_sync` into a `WatchExecResult` with deterministic row ordering.
pub fn ivm_groups_to_result(
    spec: &IvmAggSpec,
    csn: u64,
    groups: &serde_json::Map<String, serde_json::Value>,
) -> WatchExecResult {
    let mut cols: Vec<ColumnDef> = Vec::with_capacity(2);
    if let Some(ref g_alias) = spec.group_alias {
        cols.push((g_alias.clone(), 25)); // TEXTOID
    }
    cols.push((spec.agg_alias.clone(), spec.agg_kind.type_oid()));

    if spec.group_col.is_none() {
        // Ungrouped aggregate ALWAYS returns exactly 1 row in SQL.
        let val_opt = if let Some(v) = groups.get("").or_else(|| groups.values().next()) {
            Some(format_ivm_value(spec.agg_kind, v))
        } else {
            match spec.agg_kind {
                IvmAggKind::Count => Some("0".to_string()),
                IvmAggKind::Sum | IvmAggKind::Avg => None,
            }
        };
        return WatchExecResult {
            csn,
            locks: 0,
            cols,
            rows: vec![vec![val_opt]],
            mode: Some("ivm".to_string()),
            ..Default::default()
        };
    }

    // Grouped aggregate: convert each map entry into (group_opt, numeric_val, formatted_val).
    let mut entries: Vec<(Option<String>, f64, String)> = Vec::with_capacity(groups.len());
    for (k, v) in groups {
        let group_opt = if k == "\x01NULL" {
            None
        } else {
            Some(k.clone())
        };
        let num = v.as_f64().unwrap_or(0.0);
        let formatted = format_ivm_value(spec.agg_kind, v);
        entries.push((group_opt, num, formatted));
    }

    // Apply ORDER BY if requested, otherwise sort deterministically by group key.
    let (target, dir) = spec
        .order_by
        .unwrap_or((IvmOrderTarget::Group, IvmOrderDir::Asc));
    entries.sort_by(|a, b| {
        let ord = match target {
            IvmOrderTarget::Group => cmp_opt_str(&a.0, &b.0, dir),
            IvmOrderTarget::Agg => {
                let primary = match dir {
                    IvmOrderDir::Asc => a.1.total_cmp(&b.1),
                    IvmOrderDir::Desc => b.1.total_cmp(&a.1),
                };
                primary.then_with(|| cmp_opt_str(&a.0, &b.0, IvmOrderDir::Asc))
            }
        };
        ord
    });

    let rows: Vec<Row> = entries
        .into_iter()
        .map(|(g, _, val)| vec![g, Some(val)])
        .collect();

    WatchExecResult {
        csn,
        locks: 0,
        cols,
        rows,
        mode: Some("ivm".to_string()),
        ..Default::default()
    }
}

fn cmp_opt_str(a: &Option<String>, b: &Option<String>, dir: IvmOrderDir) -> std::cmp::Ordering {
    // Match PostgreSQL default: NULLS LAST for ASC, NULLS FIRST for DESC.
    match (a, b) {
        (Some(sa), Some(sb)) => match dir {
            IvmOrderDir::Asc => sa.cmp(sb),
            IvmOrderDir::Desc => sb.cmp(sa),
        },
        (Some(_), None) => match dir {
            IvmOrderDir::Asc => std::cmp::Ordering::Less,
            IvmOrderDir::Desc => std::cmp::Ordering::Greater,
        },
        (None, Some(_)) => match dir {
            IvmOrderDir::Asc => std::cmp::Ordering::Greater,
            IvmOrderDir::Desc => std::cmp::Ordering::Less,
        },
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn format_ivm_value(kind: IvmAggKind, v: &serde_json::Value) -> String {
    match kind {
        IvmAggKind::Count => {
            if let Some(i) = v.as_i64() {
                i.to_string()
            } else if let Some(u) = v.as_u64() {
                u.to_string()
            } else if let Some(f) = v.as_f64() {
                (f.round() as i64).to_string()
            } else {
                v.to_string()
            }
        }
        IvmAggKind::Sum | IvmAggKind::Avg => {
            if let Some(i) = v.as_i64() {
                i.to_string()
            } else if let Some(u) = v.as_u64() {
                u.to_string()
            } else if let Some(f) = v.as_f64() {
                if f.fract() == 0.0 && f.abs() < 1e15 {
                    format!("{}", f as i64)
                } else {
                    format!("{f}")
                }
            } else {
                v.to_string()
            }
        }
    }
}

struct TopToken<'a> {
    text: &'a str,
    start: usize,
    end: usize,
}

fn has_dollar_param(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut in_single = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
        } else if b == b'\'' {
            in_single = true;
        } else if b == b'$' {
            return true;
        }
        i += 1;
    }
    false
}

fn scan_top_level_tokens(sql: &str) -> Option<Vec<TopToken<'_>>> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    let mut depth: i32 = 0;
    let mut in_single = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b == b'"' {
            // Conservatively reject quoted identifiers to avoid case-sensitivity bugs.
            return None;
        }
        if b == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth -= 1;
            if depth < 0 {
                return None;
            }
            i += 1;
            continue;
        }
        if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(TopToken {
                text: &sql[start..i],
                start,
                end: i,
            });
            continue;
        }
        i += 1;
    }

    if in_single || depth != 0 {
        return None;
    }
    Some(tokens)
}

fn find_top_keyword(tokens: &[TopToken<'_>], from: usize, kw: &str) -> Option<usize> {
    for (idx, tok) in tokens.iter().enumerate().skip(from) {
        if tok.text.eq_ignore_ascii_case(kw) {
            return Some(idx);
        }
    }
    None
}

fn contains_forbidden_keyword(sql: &str) -> bool {
    const FORBIDDEN: &[&str] = &[
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
        "LATERAL",
        "HAVING",
        "LIMIT",
        "OFFSET",
        "FETCH",
        "DISTINCT",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "WITH",
        "WINDOW",
        "OVER",
        "FILTER",
        "FOR",
        "INTO",
        "VALUES",
        "NOW",
        "CURRENT_TIMESTAMP",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        "CLOCK_TIMESTAMP",
        "STATEMENT_TIMESTAMP",
        "TRANSACTION_TIMESTAMP",
        "TIMEOFDAY",
        "RANDOM",
    ];

    let bytes = sql.as_bytes();
    let mut in_single = false;
    let mut select_count = 0usize;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &sql[start..i];
            if word.eq_ignore_ascii_case("SELECT") {
                select_count += 1;
                if select_count > 1 {
                    return true;
                }
            }
            if FORBIDDEN.iter().any(|kw| word.eq_ignore_ascii_case(kw)) {
                return true;
            }
            continue;
        }
        i += 1;
    }

    false
}

fn split_top_level_commas(s: &str) -> Option<Vec<&str>> {
    let bytes = s.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0;
    let mut depth = 0i32;
    let mut in_single = false;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
        } else if b == b'\'' {
            in_single = true;
        } else if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth -= 1;
            if depth < 0 {
                return None;
            }
        } else if b == b',' && depth == 0 {
            let part = s[start..i].trim();
            if part.is_empty() {
                return None;
            }
            parts.push(part);
            start = i + 1;
        }
        i += 1;
    }

    if in_single || depth != 0 {
        return None;
    }
    let last = s[start..].trim();
    if last.is_empty() {
        return None;
    }
    parts.push(last);
    Some(parts)
}

fn is_simple_ident(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|&b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_simple_table_ref(s: &str) -> bool {
    if let Some((schema, table)) = s.split_once('.') {
        !table.contains('.') && is_simple_ident(schema) && is_simple_ident(table)
    } else {
        is_simple_ident(s)
    }
}

fn parse_group_select_item(item: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = item.split_whitespace().collect();
    match parts.as_slice() {
        [col] if is_simple_ident(col) => Some((col.to_string(), col.to_ascii_lowercase())),
        [col, as_kw, alias]
            if is_simple_ident(col)
                && as_kw.eq_ignore_ascii_case("AS")
                && is_simple_ident(alias) =>
        {
            Some((col.to_string(), alias.to_ascii_lowercase()))
        }
        [col, alias] if is_simple_ident(col) && is_simple_ident(alias) => {
            Some((col.to_string(), alias.to_ascii_lowercase()))
        }
        _ => None,
    }
}

fn parse_agg_select_item(item: &str) -> Option<(IvmAggKind, Option<String>, String)> {
    let open = item.find('(')?;
    let fn_name = item[..open].trim();
    let kind = if fn_name.eq_ignore_ascii_case("COUNT") {
        IvmAggKind::Count
    } else if fn_name.eq_ignore_ascii_case("SUM") {
        IvmAggKind::Sum
    } else if fn_name.eq_ignore_ascii_case("AVG") {
        IvmAggKind::Avg
    } else {
        return None;
    };

    let close = item[open + 1..].find(')')? + open + 1;
    let inner = item[open + 1..close].trim();
    let rest = item[close + 1..].trim();

    let agg_col = if inner == "*" {
        if kind != IvmAggKind::Count {
            return None;
        }
        None
    } else if is_simple_ident(inner) {
        Some(inner.to_string())
    } else {
        return None;
    };

    let alias = if rest.is_empty() {
        kind.default_col_name().to_string()
    } else {
        let rest_parts: Vec<&str> = rest.split_whitespace().collect();
        match rest_parts.as_slice() {
            [as_kw, alias] if as_kw.eq_ignore_ascii_case("AS") && is_simple_ident(alias) => {
                alias.to_ascii_lowercase()
            }
            [alias] if is_simple_ident(alias) => alias.to_ascii_lowercase(),
            _ => return None,
        }
    };

    Some((kind, agg_col, alias))
}

fn parse_order_by(
    slice: &str,
    group_col: Option<&str>,
    group_alias: Option<&str>,
    agg_alias: &str,
    agg_kind: IvmAggKind,
    agg_col: Option<&str>,
) -> Option<(IvmOrderTarget, IvmOrderDir)> {
    // Reject multi-term ORDER BY (comma).
    if slice.contains(',') {
        return None;
    }

    // Split optional trailing ASC / DESC.
    let (expr_str, dir) = {
        let trimmed = slice.trim();
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        if parts.is_empty() {
            return None;
        }
        let last = *parts.last().unwrap();
        if last.eq_ignore_ascii_case("ASC") {
            let cut = trimmed.len() - last.len();
            (trimmed[..cut].trim(), IvmOrderDir::Asc)
        } else if last.eq_ignore_ascii_case("DESC") {
            let cut = trimmed.len() - last.len();
            (trimmed[..cut].trim(), IvmOrderDir::Desc)
        } else {
            (trimmed, IvmOrderDir::Asc)
        }
    };

    if expr_str.is_empty() {
        return None;
    }

    // Match group column / alias / ordinal 1.
    if let Some(gc) = group_col {
        if expr_str.eq_ignore_ascii_case(gc)
            || group_alias
                .map(|a| expr_str.eq_ignore_ascii_case(a))
                .unwrap_or(false)
            || expr_str == "1"
        {
            return Some((IvmOrderTarget::Group, dir));
        }
    }

    // Match agg alias / ordinal (2 if grouped, 1 if ungrouped) / agg expression itself.
    let agg_ord = if group_col.is_some() { "2" } else { "1" };
    if expr_str.eq_ignore_ascii_case(agg_alias) || expr_str == agg_ord {
        return Some((IvmOrderTarget::Agg, dir));
    }
    if let Some((okind, ocol, _)) = parse_agg_select_item(expr_str) {
        let same_col = match (ocol.as_deref(), agg_col) {
            (None, None) => true,
            (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
            _ => false,
        };
        if okind == agg_kind && same_col {
            return Some((IvmOrderTarget::Agg, dir));
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_valid_ungrouped_aggregates() {
        let s1 = detect_ivm_agg("SELECT COUNT(*) FROM orders").unwrap();
        assert_eq!(s1.table, "orders");
        assert_eq!(s1.agg_kind, IvmAggKind::Count);
        assert_eq!(s1.agg_col, None);
        assert_eq!(s1.group_col, None);
        assert_eq!(s1.where_sql, None);
        assert_eq!(s1.agg_alias, "count");

        let s2 = detect_ivm_agg("select sum(amount) as total from public.orders where status = 'paid';")
            .unwrap();
        assert_eq!(s2.table, "public.orders");
        assert_eq!(s2.agg_kind, IvmAggKind::Sum);
        assert_eq!(s2.agg_col.as_deref(), Some("amount"));
        assert_eq!(s2.where_sql.as_deref(), Some("status = 'paid'"));
        assert_eq!(s2.agg_alias, "total");

        let s3 = detect_ivm_agg("SELECT AVG(score) FROM scores WHERE active = true").unwrap();
        assert_eq!(s3.agg_kind, IvmAggKind::Avg);
        assert_eq!(s3.agg_col.as_deref(), Some("score"));

        let s4 = detect_ivm_agg("SELECT COUNT(email) AS c FROM users").unwrap();
        assert_eq!(s4.agg_kind, IvmAggKind::Count);
        assert_eq!(s4.agg_col.as_deref(), Some("email"));
        assert_eq!(s4.agg_alias, "c");
    }

    #[test]
    fn detects_valid_grouped_aggregates_with_order_by() {
        let s = detect_ivm_agg(
            "SELECT region, SUM(amount) AS total FROM orders WHERE amount > 10 GROUP BY region ORDER BY total DESC",
        )
        .unwrap();
        assert_eq!(s.table, "orders");
        assert_eq!(s.group_col.as_deref(), Some("region"));
        assert_eq!(s.group_alias.as_deref(), Some("region"));
        assert_eq!(s.agg_kind, IvmAggKind::Sum);
        assert_eq!(s.agg_col.as_deref(), Some("amount"));
        assert_eq!(s.agg_alias, "total");
        assert_eq!(s.where_sql.as_deref(), Some("amount > 10"));
        assert_eq!(s.order_by, Some((IvmOrderTarget::Agg, IvmOrderDir::Desc)));

        let s2 = detect_ivm_agg(
            "SELECT dept d, COUNT(*) FROM employees GROUP BY dept ORDER BY dept ASC",
        )
        .unwrap();
        assert_eq!(s2.group_col.as_deref(), Some("dept"));
        assert_eq!(s2.group_alias.as_deref(), Some("d"));
        assert_eq!(s2.agg_kind, IvmAggKind::Count);
        assert_eq!(s2.order_by, Some((IvmOrderTarget::Group, IvmOrderDir::Asc)));

        let s3 = detect_ivm_agg(
            "SELECT category, AVG(price) FROM items GROUP BY category ORDER BY AVG(price) DESC",
        )
        .unwrap();
        assert_eq!(s3.order_by, Some((IvmOrderTarget::Agg, IvmOrderDir::Desc)));
    }

    #[test]
    fn rejects_unsupported_sql_shapes() {
        let bad_queries = [
            "SELECT * FROM orders",
            "SELECT COUNT(*) FROM orders WHERE id = $1",
            "SELECT COUNT(*), SUM(amount) FROM orders",
            "SELECT COUNT(DISTINCT user_id) FROM orders",
            "SELECT SUM(price * qty) FROM orders",
            "SELECT a.region, COUNT(*) FROM orders a GROUP BY a.region",
            "SELECT region, COUNT(*) FROM orders JOIN users ON orders.uid = users.id GROUP BY region",
            "SELECT region, COUNT(*) FROM orders, users GROUP BY region",
            "SELECT region, COUNT(*) FROM orders GROUP BY region HAVING COUNT(*) > 5",
            "SELECT region, COUNT(*) FROM orders GROUP BY region LIMIT 10",
            "SELECT COUNT(*) FROM orders WHERE id IN (SELECT id FROM other)",
            "SELECT region, COUNT(*) FROM orders GROUP BY region, status",
            "SELECT region, COUNT(*) FROM orders GROUP BY status",
            "SELECT COUNT(*) FROM orders WHERE created_at > now()",
            "SELECT SUM(*) FROM orders",
            "SELECT COUNT(*) FROM orders; SELECT 1",
            "WITH cte AS (SELECT * FROM orders) SELECT COUNT(*) FROM cte",
            "SELECT region, COUNT(*) FROM orders GROUP BY region ORDER BY region, count",
            "SELECT region, COUNT(*) FROM orders GROUP BY region ORDER BY region NULLS FIRST",
        ];

        for q in bad_queries {
            assert!(
                detect_ivm_agg(q).is_none(),
                "expected None for unsupported query: {q}"
            );
        }
    }

    #[test]
    fn converts_ivm_groups_to_sorted_watch_result() {
        // Empty ungrouped COUNT(*) -> [[Some("0")]]
        let count_spec = detect_ivm_agg("SELECT COUNT(*) FROM orders").unwrap();
        let empty = serde_json::Map::new();
        let res = ivm_groups_to_result(&count_spec, 5, &empty);
        assert_eq!(res.cols, vec![("count".to_string(), 20)]);
        assert_eq!(res.rows, vec![vec![Some("0".to_string())]]);

        // Empty ungrouped SUM(x) -> [[None]]
        let sum_spec = detect_ivm_agg("SELECT SUM(amount) FROM orders").unwrap();
        let res_sum = ivm_groups_to_result(&sum_spec, 6, &empty);
        assert_eq!(res_sum.rows, vec![vec![None]]);

        // Grouped ORDER BY total DESC with NULL group
        let grp_spec = detect_ivm_agg(
            "SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY total DESC",
        )
        .unwrap();
        let mut groups = serde_json::Map::new();
        groups.insert("west".to_string(), serde_json::json!(150));
        groups.insert("east".to_string(), serde_json::json!(300.5));
        groups.insert("\x01NULL".to_string(), serde_json::json!(50));
        let res_grp = ivm_groups_to_result(&grp_spec, 9, &groups);
        assert_eq!(
            res_grp.cols,
            vec![("region".to_string(), 25), ("total".to_string(), 701)]
        );
        assert_eq!(
            res_grp.rows,
            vec![
                vec![Some("east".to_string()), Some("300.5".to_string())],
                vec![Some("west".to_string()), Some("150".to_string())],
                vec![None, Some("50".to_string())],
            ]
        );
    }
}
