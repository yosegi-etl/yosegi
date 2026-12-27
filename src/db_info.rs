//! DB の表について調べる（ODBC の「カタログ関数」）。エディタの「新しい定義を作る」画面と、これからの更新の文で使う。
//!
//! - 表の一覧（SQLTables）
//! - 表の列と、その型（SELECT * の結果の列の説明）
//! - 主キーの列（SQLPrimaryKeys）
//! - INDEX と、その列・一意かどうか（SQLStatistics）
//!
//! 名前は、どれも UTF-16 でやり取りする（日本語の表・列の名前が、そのまま通る）。
//! SQLStatistics は、odbc-api に入口が無いので、Windows の odbc32.dll の関数をじかに呼ぶ。

use datafusion::error::{DataFusionError, Result};
use odbc_api::handles::{Statement, StatementImpl};
use odbc_api::sys::{HStmt, SqlReturn};
use odbc_api::{ConnectionOptions, Cursor, CursorImpl, ResultSetMetadata};

fn err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

#[cfg_attr(windows, link(name = "odbc32"))]
unsafe extern "system" {
    fn SQLStatisticsW(statement: HStmt, catalog: *const u16, catalog_len: i16, schema: *const u16, schema_len: i16, table: *const u16, table_len: i16, unique: u16, reserved: u16) -> SqlReturn;
}

/// 表の列: 名前・定義に書く型（str / int / float / bool / date / datetime）・DB の側の型の呼び名
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub ty: &'static str,
    pub db_type: String,
}

/// INDEX: 名前・一意か（同じ値の行が2つ無いと DB が保証しているか）・列（INDEX の中の順）
#[derive(Debug, Clone, PartialEq)]
pub struct Index {
    pub name: String,
    pub unique: bool,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct TableInfo {
    pub columns: Vec<Column>,
    /// 主キーの列（キーの中の順）。無ければ空
    pub primary_key: Vec<String>,
    pub indexes: Vec<Index>,
    /// ドライバーが、主キーの問い合わせに答えたか（答えなければ、主キーがあるかどうかは分からない）
    pub primary_key_answered: bool,
    /// ドライバーが、INDEX の問い合わせに答えたか
    pub indexes_answered: bool,
}

impl TableInfo {
    /// key の列の組で、行が1つに決まると DB が保証しているか（行を更新する文の決まり。利用者の決定 2026-12-24:
    /// 「更新は一意必須。答えない場合は更新不可」）。
    /// 保証していれば、その元（主キー / 一意の INDEX の名前）を返す。していなければ、理由を返す。
    /// key が、主キーか一意の INDEX の列をすべて含んでいればよい（列が多い分には、1つに決まることは変わらない）
    pub fn unique_by(&self, key: &[String]) -> std::result::Result<String, String> {
        let covers = |columns: &[String]| !columns.is_empty() && columns.iter().all(|c| key.iter().any(|k| crate::names::same(k, c)));
        if covers(&self.primary_key) {
            return Ok(format!("主キー（{}）", self.primary_key.join(" ＋ ")));
        }
        if let Some(index) = self.indexes.iter().find(|i| i.unique && covers(&i.columns)) {
            return Ok(format!("一意の INDEX {}（{}）", index.name, index.columns.join(" ＋ ")));
        }
        if !self.primary_key_answered && !self.indexes_answered {
            return Err("この DB のドライバーは、主キーと INDEX の問い合わせに答えないので、行が1つに決まるかを確かめられません".to_string());
        }
        let mut have: Vec<String> = Vec::new();
        if !self.primary_key.is_empty() {
            have.push(format!("主キー（{}）", self.primary_key.join(" ＋ ")));
        }
        have.extend(self.indexes.iter().filter(|i| i.unique && i.columns != self.primary_key).map(|i| format!("一意の INDEX {}（{}）", i.name, i.columns.join(" ＋ "))));
        Err(match have.is_empty() {
            true => "この表には、主キーも一意の INDEX もありません".to_string(),
            false => format!("キーの列（{}）では、行が1つに決まりません。この表で行が1つに決まるのは: {}", key.join(" "), have.join("、")),
        })
    }
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().collect()
}

/// 名前（無ければ NULL）を、ODBC に渡す形にする
fn arg(text: &Option<Vec<u16>>) -> (*const u16, i16) {
    match text {
        Some(t) => (t.as_ptr(), t.len() as i16),
        None => (std::ptr::null(), 0),
    }
}

/// カタログ関数を1つ呼び、結果の行を、文字にして返す（NULL は None）
fn catalog(connection: &odbc_api::Connection<'_>, what: &str, call: impl FnOnce(HStmt) -> SqlReturn) -> Result<Vec<Vec<Option<String>>>> {
    let fail = |e: odbc_api::Error| err(format!("{what}: {e}"));
    let statement: StatementImpl<'_> = connection.preallocate().map_err(fail)?.into_handle();
    let code = call(statement.as_sys());
    if code != SqlReturn::SUCCESS && code != SqlReturn::SUCCESS_WITH_INFO {
        return Err(err(format!("{what}（ODBC の戻り値 {}）", code.0)));
    }
    // 結果を持つ文になったので、カーソルとして読む
    let mut cursor = unsafe { CursorImpl::new(statement) };
    let width = cursor.num_result_cols().map_err(fail)? as u16;
    let mut rows = Vec::new();
    let mut text: Vec<u16> = Vec::new();
    while let Some(mut row) = cursor.next_row().map_err(fail)? {
        let mut values = Vec::with_capacity(width as usize);
        for i in 1..=width {
            values.push(row.get_wide_text(i, &mut text).map_err(fail)?.then(|| String::from_utf16_lossy(&text)));
        }
        rows.push(values);
    }
    Ok(rows)
}

fn connect(connection: &str) -> Result<odbc_api::Connection<'static>> {
    crate::db_out::environment()?
        .connect_with_connection_string(connection, ConnectionOptions::default())
        .map_err(|e| err(format!("DB につなげません（ODBC のドライバーが入っているか、接続の文字列が正しいかを確かめてください）: {e}")))
}

/// 「スキーマ.表」を分ける
fn split(table: &str) -> (Option<Vec<u16>>, Vec<u16>) {
    match table.rsplit_once('.') {
        Some((schema, name)) => (Some(wide(schema)), wide(name)),
        None => (None, wide(table)),
    }
}

/// DB にある表とビューの名前（スキーマがあれば「スキーマ.表」）
pub fn tables(connection: &str) -> Result<Vec<String>> {
    let connection = connect(connection)?;
    let rows = catalog(&connection, "表の一覧を調べられません", |statement| unsafe {
        odbc_api::sys::SQLTablesW(statement, std::ptr::null(), 0, std::ptr::null(), 0, std::ptr::null(), 0, std::ptr::null(), 0)
    })?;
    // 結果の列: 1 カタログ 2 スキーマ 3 表の名前 4 種類
    let mut names: Vec<String> = rows
        .into_iter()
        .filter(|r| r.get(3).and_then(|t| t.as_deref()).is_none_or(|t| matches!(t.to_uppercase().as_str(), "TABLE" | "VIEW" | "BASE TABLE")))
        .filter_map(|r| {
            let name = r.get(2)?.clone()?;
            Some(match r.get(1).and_then(|s| s.clone()).filter(|s| !s.is_empty()) {
                Some(schema) => format!("{schema}.{name}"),
                None => name,
            })
        })
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

/// 定義に書く型
fn def_type(ty: odbc_api::DataType) -> &'static str {
    use odbc_api::DataType as T;
    match ty {
        T::Integer | T::BigInt | T::SmallInt | T::TinyInt => "int",
        T::Numeric { scale: 0, .. } | T::Decimal { scale: 0, .. } => "int",
        T::Numeric { .. } | T::Decimal { .. } | T::Float { .. } | T::Real | T::Double => "float",
        T::Date => "date",
        T::Timestamp { .. } => "datetime",
        T::Bit => "bool",
        _ => "str",
    }
}

/// 覚えておく長さ（エディタは、打つたびに列や表の一覧を聞くので、そのたびに DB につながないようにする）
const KEEP: std::time::Duration = std::time::Duration::from_secs(15);

type Kept<T> = std::sync::Mutex<Vec<(String, std::time::Instant, std::result::Result<T, String>)>>;

/// key の答えを、覚えていれば（KEEP より新しければ）それを、無ければ ask で聞いて返す。つなげなかった答えも覚える（待ち時間が長いため）
fn kept<T: Clone>(store: &Kept<T>, key: String, ask: impl FnOnce() -> Result<T>) -> Result<T> {
    let now = std::time::Instant::now();
    {
        let mut store = store.lock().expect("DB の答えの置き場");
        store.retain(|(_, at, _)| now.duration_since(*at) < KEEP);
        if let Some((_, _, found)) = store.iter().find(|(k, _, _)| *k == key) {
            return found.clone().map_err(err);
        }
    }
    let answer = ask().map_err(|e| e.message().into_owned());
    store.lock().expect("DB の答えの置き場").push((key, now, answer.clone()));
    answer.map_err(err)
}

/// 表の列（名前と型）。少しの間、覚えておく
pub fn columns(connection: &str, table: &str) -> Result<Vec<Column>> {
    static STORE: Kept<Vec<Column>> = std::sync::Mutex::new(Vec::new());
    kept(&STORE, format!("{connection}\n{table}"), || {
        crate::db_out::check_table_name(table).map_err(err)?;
        let connection = connect(connection)?;
        let fail = |e: odbc_api::Error| err(format!("表 {table} を調べられません（表の名前を確かめてください）: {e}"));
        let mut prepared = connection.prepare(&format!("SELECT * FROM {table}")).map_err(fail)?;
        let mut columns = Vec::new();
        for i in 1..=prepared.num_result_cols().map_err(fail)? as u16 {
            let ty = prepared.col_data_type(i).map_err(fail)?;
            columns.push(Column { name: prepared.col_name(i).map_err(fail)?, ty: def_type(ty), db_type: format!("{ty:?}").split([' ', '{']).next().unwrap_or_default().to_string() });
        }
        Ok(columns)
    })
}

/// DB にある表とビューの名前（tables と同じ）。少しの間、覚えておく
pub fn tables_kept(connection: &str) -> Result<Vec<String>> {
    static STORE: Kept<Vec<String>> = std::sync::Mutex::new(Vec::new());
    kept(&STORE, connection.to_string(), || tables(connection))
}

/// 表の列・主キー・INDEX を調べる
pub fn table_info(connection: &str, table: &str) -> Result<TableInfo> {
    table_info_on(&connect(connection)?, table)
}

/// つないである接続で、表の列・主キー・INDEX を調べる
pub fn table_info_on(connection: &odbc_api::Connection<'_>, table: &str) -> Result<TableInfo> {
    crate::db_out::check_table_name(table).map_err(err)?;
    let mut info = TableInfo::default();
    // 列: SELECT * の結果の列の説明から
    {
        let fail = |e: odbc_api::Error| err(format!("表 {table} を調べられません（表の名前を確かめてください）: {e}"));
        let mut prepared = connection.prepare(&format!("SELECT * FROM {table}")).map_err(fail)?;
        for i in 1..=prepared.num_result_cols().map_err(fail)? as u16 {
            let ty = prepared.col_data_type(i).map_err(fail)?;
            info.columns.push(Column { name: prepared.col_name(i).map_err(fail)?, ty: def_type(ty), db_type: format!("{ty:?}").split([' ', '{']).next().unwrap_or_default().to_string() });
        }
    }
    let (schema, name) = split(table);
    // 主キー。結果の列: 4 列の名前 5 キーの中の順
    let rows = catalog(connection, "主キーを調べられません", |statement| unsafe {
        let (s, s_len) = arg(&schema);
        odbc_api::sys::SQLPrimaryKeysW(statement, std::ptr::null(), 0, s, s_len, name.as_ptr(), name.len() as i16)
    });
    // 主キーを答えられないドライバーもある。そのときは「答えなかった」と覚えて進む
    info.primary_key_answered = rows.is_ok();
    let rows = rows.unwrap_or_default();
    let mut keys: Vec<(i64, String)> = rows.into_iter().filter_map(|r| Some((r.get(4)?.as_deref()?.trim().parse().unwrap_or(0), r.get(3)?.clone()?))).collect();
    keys.sort();
    info.primary_key = keys.into_iter().map(|(_, c)| c).collect();
    // INDEX。結果の列: 4 一意でないか（0 なら一意）6 INDEX の名前 7 種類（0 は表そのものの統計）8 INDEX の中の順 9 列の名前
    let rows = catalog(connection, "INDEX を調べられません", |statement| unsafe {
        let (s, s_len) = arg(&schema);
        // 一意でないものも含めて、すべて（1 = SQL_INDEX_ALL）。0 = SQL_QUICK（統計を取り直さない）
        SQLStatisticsW(statement, std::ptr::null(), 0, s, s_len, name.as_ptr(), name.len() as i16, 1, 0)
    });
    info.indexes_answered = rows.is_ok();
    let rows = rows.unwrap_or_default();
    let mut parts: Vec<(String, bool, i64, String)> = rows
        .into_iter()
        .filter_map(|r| {
            let index = r.get(5)?.clone()?;
            let column = r.get(8)?.clone()?;
            let unique = r.get(3)?.as_deref()?.trim() == "0";
            Some((index, unique, r.get(7)?.as_deref()?.trim().parse().unwrap_or(0), column))
        })
        .collect();
    parts.sort_by(|a, b| (&a.0, a.2).cmp(&(&b.0, b.2)));
    for (index, unique, _, column) in parts {
        match info.indexes.last_mut() {
            Some(last) if last.name == index => last.columns.push(column),
            _ => info.indexes.push(Index { name: index, unique, columns: vec![column] }),
        }
    }
    Ok(info)
}
