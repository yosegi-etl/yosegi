//! DB の表への書き出し（ODBC のライブラリの表を出力先にした OUTPUT・APPEND・MODIFY・ERASE。リファレンス 14章）。読む側は src/db_in.rs。
//!
//! ODBC（どの DB にも同じ形でつなぐ仕組み）でつなぎ、行をバインド配列にして、まとめて INSERT する。
//! - APPEND: INSERT するだけ
//! - OUTPUT: 表の行をすべて消してから（DELETE）、INSERT する（置き換え）
//! - 1つのステップの書き込みは、1つのトランザクション。ステップが最後まで終わったら確定（COMMIT）し、
//!   途中で失敗したら取り消す（ROLLBACK）。表は、書く前の中身に戻る
//! - 値は、文字にして送る（DB の側で、表の列の型に直す）。日付は 2026-12-24、日時は 2026-12-24 10:30:00、真偽値は 1 / 0
//! - 接続は、専用のスレッドが持つ（ODBC の接続は、スレッドをまたいで使えないため）
//!
//! 相手の DB 用の ODBC ドライバーは、使う PC に入れておく（Windows の「ODBC データ ソース」に出るもの）。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, OnceLock};

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::error::{DataFusionError, Result};
use odbc_api::buffers::TextColumn;
use odbc_api::{BindParamDesc, ConnectionOptions, Environment};

use crate::parser::DbTableDef;

fn err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

/// 1回に送る行数（バインド配列の大きさ）
const BATCH_ROWS: usize = 1000;

/// 書き出し先（定義）
#[derive(Debug)]
pub struct Target {
    pub def: DbTableDef,
    /// データセットの名前（ライブラリ名.表。エラー表示用）
    pub def_file: String,
    /// APPEND 文の出力先（今ある行を残して、足す）
    pub append: bool,
    /// MODIFY 文の出力先: どの行を変更するかを決める列（key=）。MODIFY でなければ空
    pub modify_key: Vec<String>,
    /// ERASE 文の出力先（modify_key の列が合う行を消す）
    pub erase: bool,
}

/// 書き出し先の印（定義の場所から作る、ファイルではない名前）→ 定義
static TARGETS: Mutex<Option<HashMap<PathBuf, Arc<Target>>>> = Mutex::new(None);

pub fn target(path: &Path) -> Option<Arc<Target>> {
    TARGETS.lock().expect("書き出し先の表のロック").as_ref()?.get(path).cloned()
}

/// table（DB の表の印。db_in::register が返したもの）を書き出し先にして、その印を返す。DB の表でなければ None
pub fn target_for(table: &Path, append: bool) -> Result<Option<PathBuf>> {
    let Some(def) = crate::db_in::load_def(table)? else { return Ok(None) };
    let mark = table.with_extension("odbc_table");
    let def_file = def.shown.clone();
    TARGETS.lock().expect("書き出し先の表のロック").get_or_insert_with(HashMap::new).insert(mark.clone(), Arc::new(Target { def, def_file, append, modify_key: Vec::new(), erase: false }));
    Ok(Some(mark))
}

/// MODIFY・ERASE の出力先: table（DB の表の印）を書き出し先にして、キーを覚え、その印を返す。DB の表でなければ None
pub fn target_for_modify(table: &Path, key: &[String], erase: bool) -> Result<Option<PathBuf>> {
    let Some(def) = crate::db_in::load_def(table)? else { return Ok(None) };
    let mark = table.with_extension(if erase { "odbc_erase" } else { "odbc_modify" });
    let def_file = def.shown.clone();
    TARGETS.lock().expect("書き出し先の表のロック").get_or_insert_with(HashMap::new).insert(mark.clone(), Arc::new(Target { def, def_file, append: false, modify_key: key.to_vec(), erase }));
    Ok(Some(mark))
}

/// 統計に出す書き先
pub fn shown(target: &Target) -> String {
    format!("DB の表 {}（{}）", target.def.table, target.def_file)
}

/// 接続の文字列（定義にじかに書いたもの、または、環境変数から）
pub(crate) fn connection_string(def: &DbTableDef, def_file: &str) -> Result<String> {
    match (&def.connection, &def.connection_env) {
        (Some(text), _) => Ok(text.clone()),
        (None, Some(name)) => std::env::var(name).map_err(|_| err(format!("{def_file}: 環境変数「{name}」がありません（ODBC の env= に書いた名前の環境変数に、接続の文字列を入れておきます）"))),
        (None, None) => unreachable!("定義を読むときに確かめてある"),
    }
}

/// 表の名前は、SQL にそのまま書く。文を切ったり足したりできる文字が入っていたら、断る
pub fn check_table_name(table: &str) -> std::result::Result<(), String> {
    match table.chars().find(|c| c.is_whitespace() || c.is_control() || matches!(c, ';' | '\'' | '"' | '(' | ')' | ',' | '-' | '/' | '*' | '=' | '\\')) {
        Some(bad) => {
            let shown = if bad.is_whitespace() { "空白".to_string() } else { format!("「{bad}」") };
            Err(format!("表の名前に、{shown}は使えません（名前、または スキーマ.名前 の形で書きます）"))
        }
        None if table.is_empty() => Err("表の名前が空です".to_string()),
        None => Ok(()),
    }
}

/// 列の名前を、SQL に書く（" " で囲む。中の " は2つ重ねる）
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// ODBC の誤りを、人が読める文にする（接続の文字列は出さない。パスワードが入っていることがあるため）
fn odbc_err(target: &Target, what: &str, e: odbc_api::Error) -> DataFusionError {
    err(format!("{}: {what}: {e}", target.def_file))
}

pub(crate) fn environment() -> Result<&'static Environment> {
    static ENV: OnceLock<std::result::Result<Environment, String>> = OnceLock::new();
    ENV.get_or_init(|| Environment::new().map_err(|e| e.to_string())).as_ref().map_err(|e| err(format!("ODBC を使えません: {e}")))
}

/// この PC に入っている ODBC のドライバーの名前
pub fn drivers() -> Result<Vec<String>> {
    Ok(environment()?.drivers().map_err(|e| err(format!("ODBC のドライバーを調べられません: {e}")))?.into_iter().map(|d| d.description).collect())
}

/// この PC の「ODBC データ ソース」（DSN）: (名前, ドライバーの名前)。エディタの、DB のインポート設定で選ぶ
pub fn data_sources() -> Result<Vec<(String, String)>> {
    let found = environment()?.data_sources().map_err(|e| err(format!("ODBC のデータ ソースを調べられません: {e}")))?;
    Ok(found.into_iter().map(|d| (d.server_name, d.driver)).collect())
}

/// SQL を1つ実行して、結果があれば、文字にして返す（行ごとの、列の値。NULL は None）。テストと、確かめ用
pub fn query_text(connection: &str, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
    use odbc_api::buffers::TextRowSet;
    use odbc_api::{Cursor, ResultSetMetadata};
    let fail = |e: odbc_api::Error| err(format!("{sql}: {e}"));
    let conn = environment()?.connect_with_connection_string(connection, ConnectionOptions::default()).map_err(fail)?;
    let mut rows = Vec::new();
    if let Some(mut cursor) = conn.execute(sql, (), None).map_err(fail)? {
        let columns = cursor.num_result_cols().map_err(fail)? as usize;
        let buffer = TextRowSet::for_cursor(256, &mut cursor, Some(4096)).map_err(fail)?;
        let mut cursor = cursor.bind_buffer(buffer).map_err(fail)?;
        while let Some(batch) = cursor.fetch().map_err(fail)? {
            for r in 0..batch.num_rows() {
                rows.push((0..columns).map(|c| batch.at(c, r).map(|b| String::from_utf8_lossy(b).into_owned())).collect());
            }
        }
    }
    Ok(rows)
}

/// 接続を持つスレッドへの頼みごと。どれも、答えを待つ
enum Command {
    /// 行を送る（行ごとの、列の値。None は NULL）。INSERT か、MODIFY の UPDATE
    Rows(Vec<Vec<Option<String>>>),
    /// 確定する（この後、スレッドは終わる）
    Commit,
}

/// 接続を持つスレッドの仕事: つなぐ → （OUTPUT なら表を空にする）→ 頼まれた行を INSERT → 確定。
/// 確定を頼まれずに終わったら（書き出し役が捨てられた）、取り消す
fn serve(target: Arc<Target>, columns: Vec<String>, commands: Receiver<Command>, replies: SyncSender<Result<usize>>) {
    let run = || -> Result<()> {
        let env = environment()?;
        let connection = env
            .connect_with_connection_string(&connection_string(&target.def, &target.def_file)?, ConnectionOptions::default())
            .map_err(|e| odbc_err(&target, "DB につなげません（ODBC のドライバーが入っているか、接続の文字列が正しいかを確かめてください）", e))?;
        connection.set_autocommit(false).map_err(|e| odbc_err(&target, "トランザクションを始められません", e))?;
        if !target.append && target.modify_key.is_empty() {
            connection.execute(&format!("DELETE FROM {}", target.def.table), (), None).map_err(|e| odbc_err(&target, &format!("表 {} を空にできません", target.def.table), e))?;
        }
        // columns は、送る列（MODIFY では、変更する列 → キーの列 の順）
        let names: Vec<String> = columns.iter().map(|c| quoted(c)).collect();
        let sql = match target.modify_key.len() {
            0 => format!("INSERT INTO {} ({}) VALUES ({})", target.def.table, names.join(", "), vec!["?"; names.len()].join(", ")),
            keys => {
                // 行が1つに決まるキーでなければ、変更しない（利用者の決定: 更新は一意必須。ドライバーが答えないときも不可）
                let info = crate::db_info::table_info_on(&connection, &target.def.table).map_err(|e| err(format!("{}: {}", target.def_file, e.message())))?;
                if let Err(why) = info.unique_by(&target.modify_key) {
                    let word = if target.erase { "ERASE" } else { "MODIFY" };
                    return Err(err(format!(
                        "{}: {word} できません: {why}（key= には、主キーか一意の INDEX の列を、すべて書きます。1つの行のつもりの変更が、何行にも当たるのを防ぐためです）",
                        target.def_file
                    )));
                }

                let (set, key) = names.split_at(names.len() - keys);
                let set: Vec<String> = set.iter().map(|n| format!("{n} = ?")).collect();
                let key: Vec<String> = key.iter().map(|n| format!("{n} = ?")).collect();
                match target.erase {
                    // ERASE: 送る列は、キーの列だけ
                    true => format!("DELETE FROM {} WHERE {}", target.def.table, key.join(" AND ")),
                    false => format!("UPDATE {} SET {} WHERE {}", target.def.table, set.join(", "), key.join(" AND ")),
                }
            }
        };
        // 用意ができた
        let _ = replies.send(Ok(0));
        while let Ok(command) = commands.recv() {
            let done = match command {
                Command::Rows(rows) => insert(&target, &connection, &sql, &rows),
                Command::Commit => {
                    let done = connection.commit().map_err(|e| odbc_err(&target, "確定できません（書いた行は、取り消されます）", e));
                    let _ = replies.send(done.map(|_| 0));
                    return Ok(());
                }
            };
            let failed = done.is_err();
            let _ = replies.send(done);
            if failed {
                break;
            }
        }
        // 確定を頼まれなかった: 取り消す
        let _ = connection.rollback();
        Ok(())
    };
    if let Err(e) = run() {
        let _ = replies.send(Err(e));
    }
}

/// 行をバインド配列にして、1回で送る。返すのは、DB が「変えた」と答えた行の数（答えなければ、送った行の数）
fn insert(target: &Target, connection: &odbc_api::Connection<'_>, sql: &str, rows: &[Vec<Option<String>>]) -> Result<usize> {
    let columns = rows.first().map_or(0, Vec::len);
    // 文字は UTF-16 で送る（どの DB のドライバーでも、日本語がそのまま通る）
    let wide: Vec<Vec<Option<Vec<u16>>>> = rows.iter().map(|row| row.iter().map(|v| v.as_ref().map(|s| s.encode_utf16().collect())).collect()).collect();
    let lengths = (0..columns).map(|c| wide.iter().filter_map(|row| row[c].as_ref().map(Vec::len)).max().unwrap_or(0).max(1));
    let mut prepared = connection.prepare(sql).map_err(|e| odbc_err(target, &format!("送る文を用意できません（表の名前・列の名前を確かめてください: {sql}）"), e))?;
    {
        let mut inserter = prepared.column_inserter(rows.len(), lengths.map(BindParamDesc::wide_text)).map_err(|e| odbc_err(target, "送る用意ができません", e))?;
        inserter.set_num_rows(rows.len());
        for c in 0..columns {
            let mut column = inserter.column_mut(c).of::<TextColumn<u16>>().expect("文字の列として用意した");
            for (r, row) in wide.iter().enumerate() {
                column.set_cell(r, row[c].as_deref());
            }
        }
        inserter.execute().map_err(|e| odbc_err(target, &format!("表 {} に書けません（列の型に合わない値・重なったキーが無いかを確かめてください）", target.def.table), e))?;
    }
    Ok(prepared.row_count().ok().flatten().unwrap_or(rows.len()))
}

/// DB の表への書き出し役
pub struct DbOut {
    target: Arc<Target>,
    /// 行の中の、送る列の番号（INSERT は定義の順。MODIFY は、変更する列 → キーの列）
    indexes: Vec<usize>,
    /// MODIFY で、DB が「変えた」と答えた行の数の合計
    changed: usize,
    commands: Option<SyncSender<Command>>,
    replies: Receiver<Result<usize>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// まだ送っていない行
    pending: Vec<Vec<Option<String>>>,
}

impl DbOut {
    pub fn create(schema: &SchemaRef, target: Arc<Target>) -> Result<Self> {
        let def_file = &target.def_file;
        let mut indexes = Vec::new();
        let modify = !target.modify_key.is_empty();
        let is_key = |name: &str| target.modify_key.iter().any(|k| crate::names::same(k, name));
        let word = if target.erase { "ERASE" } else { "MODIFY" };
        // MODIFY のキーは、定義の列で、行にもあること
        for key in &target.modify_key {
            if !target.def.columns.iter().any(|c| crate::names::same(&c.name, key)) {
                let have = target.def.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join(" ");
                return Err(err(format!("{def_file}: {word} の key= の列「{key}」が、表 {} にありません（表の列: {have}）", target.def.table)));
            }
        }
        // 行の列は、表に無ければ書けない（黙って捨てない。書く列は keep= で選ぶ）。ERASE は、キーの列だけを送るので、ほかの列は見ない
        if !target.erase {
            if let Some(field) = schema.fields().iter().find(|f| !target.def.columns.iter().any(|c| crate::names::same(&c.name, f.name()))) {
                let have = target.def.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join(" ");
                return Err(err(format!("{def_file}: 列「{}」が、表 {} にありません（表の列: {have}。書く列は、keep=(列 列) で選びます）", field.name(), target.def.table)));
            }
        }
        // 送る列: INSERT は、表の列のうち行にあるもの（表の順。行に無い列は送らない）。MODIFY は、変更する列（表の列のうち、行にあるもの）→ キーの列
        let mut order: Vec<&crate::parser::CsvColumn> = target.def.columns.iter().filter(|c| !target.erase && (!modify || !is_key(&c.name))).collect();
        order.extend(target.def.columns.iter().filter(|c| modify && is_key(&c.name)));
        let mut columns: Vec<String> = Vec::new();
        for column in order {
            let Some((i, field)) = schema.fields().iter().enumerate().find(|(_, f)| crate::names::same(f.name(), &column.name)) else {
                // 行に無い列は、送らないだけ（INSERT では DB の側の既定の値か NULL になり、MODIFY では変更しない）。キーは要る
                if !is_key(&column.name) {
                    continue;
                }
                let have = schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(" ");
                return Err(err(format!("{def_file}: {word} の key= の列「{}」が、書き出す行にありません（ある列: {have}）", column.name)));
            };
            columns.push(column.name.clone());
            if matches!(field.data_type(), DataType::FixedSizeList(..) | DataType::List(..)) {
                return Err(err(format!("{def_file}: 列「{}」はベクトルなので、DB の表には書けません", column.name)));
            }
            indexes.push(i);
        }
        if modify && !target.erase && columns.len() == target.modify_key.len() {
            return Err(err(format!("{def_file}: MODIFY で変更する列がありません（キーのほかに、表にある列を、1つは送ります）")));
        }
        if columns.is_empty() {
            return Err(err(format!("{def_file}: 書く列がありません（表 {} の列と同じ名前の列を、1つは送ります）", target.def.table)));
        }
        let (commands, for_thread) = sync_channel::<Command>(0);
        let (reply, replies) = sync_channel::<Result<usize>>(1);
        let for_serve = target.clone();
        let thread = std::thread::Builder::new().name("odbc".into()).spawn(move || serve(for_serve, columns, for_thread, reply)).map_err(|e| err(format!("{def_file}: スレッドを作れません: {e}")))?;
        let out = Self { target, indexes, changed: 0, commands: Some(commands), replies, thread: Some(thread), pending: Vec::new() };
        // つながるまで待つ（つなげなければ、ここでエラー）
        out.reply()?;
        Ok(out)
    }

    fn reply(&self) -> Result<usize> {
        self.replies.recv().unwrap_or_else(|_| Err(err(format!("{}: DB とのやり取りが、途中で終わりました", self.target.def_file))))
    }

    fn send(&mut self, command: Command) -> Result<()> {
        // 送れなければ、スレッドが、誤りを残して終わっている
        let _ = self.commands.as_ref().is_some_and(|c| c.send(command).is_ok());
        self.changed += self.reply()?;
        Ok(())
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(self.indexes.len());
            for &i in &self.indexes {
                let column = batch.column(i);
                values.push(if column.is_null(row) {
                    None
                } else {
                    let text = array_value_to_string(column, row)?;
                    Some(match column.data_type() {
                        DataType::Boolean => if text == "true" { "1".to_string() } else { "0".to_string() },
                        DataType::Timestamp(..) => text.replace('T', " "),
                        _ => text,
                    })
                });
            }
            self.pending.push(values);
            if self.pending.len() >= BATCH_ROWS {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending);
        self.send(Command::Rows(rows))
    }

    /// 残りの行を送る（確定は、commit でする）
    pub fn finish(&mut self) -> Result<()> {
        self.flush()
    }

    /// 確定する
    pub fn commit(mut self) -> Result<()> {
        let done = self.send(Command::Commit);
        self.commands = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        done
    }

    pub fn append(&self) -> bool {
        self.target.append
    }

    pub fn modify(&self) -> bool {
        !self.target.modify_key.is_empty()
    }

    pub fn erase(&self) -> bool {
        self.target.erase
    }

    /// MODIFY の結果の説明（sent は、送った行の数）。MODIFY でなければ None
    pub fn modify_note(&self, sent: usize) -> Option<String> {
        if !self.modify() {
            return None;
        }
        let table = &self.target.def.table;
        if self.erase() {
            return Some(match sent.saturating_sub(self.changed) {
                0 => format!("DB の表 {table} の {} 行を消しました", self.changed),
                missing => format!("DB の表 {table} の {} 行を消しました。キーに合う行が無かった行が {missing} 行あります", self.changed),
            });
        }
        Some(match sent.saturating_sub(self.changed) {
            0 => format!("DB の表 {table} の {} 行を変更しました", self.changed),
            missing => format!("DB の表 {table} の {} 行を変更しました。キーに合う行が無かった行が {missing} 行あります（その行は、何も変えていません）", self.changed),
        })
    }

    pub fn table(&self) -> &str {
        &self.target.def.table
    }
}

impl Drop for DbOut {
    /// 確定せずに捨てられたら、スレッドが取り消して終わる
    fn drop(&mut self) {
        self.commands = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
