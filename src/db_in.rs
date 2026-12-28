//! DB の表を読む（ODBC のライブラリのデータセットを STREAM・LOOKUP などで読む。リファレンス 15章）。
//!
//! `SELECT 列, 列, … FROM 表 [WHERE 条件]` を1回送り、返ってきた行を、読みながら渡す（1本の流れ）。
//! - 送るのは、単一の表への SELECT だけ（結合は送らない）
//! - 読む列は、ステップが使う列だけ
//! - 列と型は、DB に聞いて決める（表の列の全部）
//! - 値は、文字（UTF-16）で受け取り、その型にエンジンで直す（CSV の取り込みと同じ直し方。
//!   直せない値は NULL にして数え、実行後に知らせる）
//!
//! where= の条件（リファレンス 15.2）: DB に送っても**結果が変わらないと言える形だけ**を、WHERE に書いて送る。
//! 送った条件も、読んだ後にエンジンでもう一度見る（DB が多めに返すのは構わない。少なく返すのは困る）。
//! 送る形（定数は、SQL の文には書かず、パラメーターで渡す）:
//! - 整数の列（DB の側も整数の型）と整数の定数の比較（= <> < <= > >=）、IN
//! - 文字列の列（DB の側も文字の型）と文字列の定数の = と IN（大小と <> は送らない: DB の照合順序が、
//!   大文字と小文字を同じと見るなどして、エンジンと違う答えになり得るため）
//! - 日付の列（DB の側も日付・日時の型。format の無いもの）と日付の定数の比較
//! - IS NOT NULL（どの列でも）、IS NULL（文字列の列だけ: ほかの型は、直せない値も NULL になるため）
//! - 上の形を and / or でつないだもの

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, StringBuilder};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::datasource::TableType;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::*;
use odbc_api::parameter::InputParameter;
use odbc_api::{ConnectionOptions, Cursor, IntoParameter, ResultSetMetadata};

use crate::csv::{CsvNotes, ParseUdf};
use crate::parser::{CsvColumn, CsvType, DbTableDef, OdbcLib};

fn err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

/// 1回に渡す行数
const BATCH_ROWS: usize = 8192;

/// DB の表の印（ファイルではない名前）→ つなぎ方と表の名前（列は、使うときに DB に聞く）
static TABLES: Mutex<Option<HashMap<PathBuf, DbTableDef>>> = Mutex::new(None);

/// ODBC のライブラリ lib（小文字にそろえた名前）の表 member を覚えて、その印を返す。shown は「ライブラリ名.表」
pub fn register(lib: &str, odbc: &OdbcLib, member: &str, shown: &str) -> Result<PathBuf> {
    crate::db_out::check_table_name(member).map_err(|m| DataFusionError::Plan(format!("データセット「{shown}」: {m}")))?;
    let table = match &odbc.schema {
        Some(schema) => format!("{schema}.{member}"),
        None => member.to_string(),
    };
    // ファイルではないが、データセットを見分ける名前として使う
    let mark = PathBuf::from(format!("<odbc>/{lib}/{}.table", member.to_lowercase()));
    let def = DbTableDef { shown: shown.to_string(), connection: odbc.connection.clone(), connection_env: odbc.env.clone(), table, columns: Vec::new() };
    TABLES.lock().expect("DB の表の置き場").get_or_insert_with(HashMap::new).insert(mark.clone(), def);
    Ok(mark)
}

/// 印が DB の表なら、つなぎ方・表の名前・列（DB に聞く）を返す。ほかなら None
pub fn load_def(path: &Path) -> Result<Option<DbTableDef>> {
    let Some(mut def) = TABLES.lock().expect("DB の表の置き場").as_ref().and_then(|t| t.get(path).cloned()) else { return Ok(None) };
    let connection = crate::db_out::connection_string(&def, &def.shown)?;
    let columns = crate::db_info::columns(&connection, &def.table).map_err(|e| err(format!("{}: {}", def.shown, e.message())))?;
    def.columns = columns.into_iter().map(|c| CsvColumn { name: c.name, ty: CsvType::from_name(c.ty).unwrap_or(CsvType::Str), format: None, line: 0 }).collect();
    Ok(Some(def))
}

/// DB に送った SELECT の文（新しいものから 32 個まで）。テストと、確かめ用
static SENT: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// DB に送った SELECT の文を取り出す（取り出したものは消える）
pub fn take_sent() -> Vec<String> {
    std::mem::take(&mut *SENT.lock().expect("送った文の記録"))
}

/// DB の側の列の型（条件を送ってよいかを決めるのに使う）
#[derive(Debug, Clone, Copy, PartialEq)]
enum DbKind {
    Integer,
    Text,
    Date,
    Other,
}

fn db_kind(ty: odbc_api::DataType) -> DbKind {
    use odbc_api::DataType as T;
    match ty {
        T::Integer | T::BigInt | T::SmallInt | T::TinyInt => DbKind::Integer,
        T::Numeric { scale: 0, .. } | T::Decimal { scale: 0, .. } => DbKind::Integer,
        T::Char { .. } | T::WChar { .. } | T::Varchar { .. } | T::WVarchar { .. } | T::LongVarchar { .. } | T::WLongVarchar { .. } => DbKind::Text,
        T::Date | T::Timestamp { .. } => DbKind::Date,
        _ => DbKind::Other,
    }
}

/// DB の表を、定義にそって読む
pub async fn read(ctx: &SessionContext, def_path: &Path, dataset: &str, notes: &Arc<CsvNotes>) -> Result<DataFrame> {
    let def = load_def(def_path)?.ok_or_else(|| DataFusionError::Plan(format!("{dataset}: DB の表ではありません")))?;
    let def_file = def.shown.clone();
    // つないで、列の型を調べる（つなげない・表や列が無い、は、ここで分かる）
    let (for_task, file) = (def.clone(), def_file.clone());
    let kinds = tokio::task::spawn_blocking(move || -> Result<Vec<DbKind>> {
        let fail = |what: &str, e: odbc_api::Error| err(format!("{file}: {what}: {e}"));
        let connection = connect(&for_task, &file)?;
        let sql = select(&for_task, &(0..for_task.columns.len()).collect::<Vec<_>>(), None);
        let what = format!("表 {} を読めません（表の名前・列の名前を確かめてください: {sql}）", for_task.table);
        let mut prepared = connection.prepare(&sql).map_err(|e| fail(&what, e))?;
        (1..=for_task.columns.len() as u16).map(|i| prepared.col_data_type(i).map(db_kind).map_err(|e| fail(&what, e))).collect()
    })
    .await
    .map_err(|e| err(format!("{def_file}: DB を調べる作業が止まりました: {e}")))??;
    let parsers: Vec<ParseUdf> = def.columns.iter().map(|c| ParseUdf::new(dataset, &c.name, c.ty, c.format.clone(), notes.clone())).collect();
    let schema: SchemaRef = Arc::new(Schema::new(def.columns.iter().zip(&parsers).map(|(c, p)| Field::new(&c.name, p.out_type(), true)).collect::<Vec<_>>()));
    let table = DbTable { notes: notes.clone(), schema, def, def_file, kinds, parsers: Arc::new(parsers) };
    ctx.read_table(Arc::new(table))
}

fn connect(def: &DbTableDef, def_file: &str) -> Result<odbc_api::Connection<'static>> {
    crate::db_out::environment()?
        .connect_with_connection_string(&crate::db_out::connection_string(def, def_file)?, ConnectionOptions::default())
        .map_err(|e| err(format!("{def_file}: DB につなげません（ODBC のドライバーが入っているか、接続の文字列が正しいかを確かめてください）: {e}")))
}

/// SELECT の文（columns は、読む列の番号）
fn select(def: &DbTableDef, columns: &[usize], condition: Option<&str>) -> String {
    let names: Vec<String> = columns.iter().map(|&i| crate::db_out::quoted(&def.columns[i].name)).collect();
    let mut sql = format!("SELECT {} FROM {}", names.join(", "), def.table);
    if let Some(condition) = condition {
        sql.push_str(" WHERE ");
        sql.push_str(condition);
    }
    sql
}

/// WHERE に渡す定数
#[derive(Debug, Clone)]
enum Param {
    Int(i64),
    Text(String),
    /// 1970-01-01 からの日数
    Date(i32),
}

impl Param {
    fn boxed(&self) -> Option<Box<dyn InputParameter>> {
        Some(match self {
            Param::Int(v) => Box::new(*v),
            Param::Text(v) => Box::new(v.clone().into_parameter()),
            Param::Date(days) => {
                use chrono::Datelike;
                let date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?.checked_add_signed(chrono::Duration::days(*days as i64))?;
                Box::new(odbc_api::sys::Date { year: i16::try_from(date.year()).ok()?, month: date.month() as u16, day: date.day() as u16 })
            }
        })
    }
}

/// 1 つの IN で DB に送る値の数の上限（Oracle は 1000 個まで）
const MAX_IN: usize = 1000;
/// 1 つの SELECT で DB に送る値の数の上限（SQL Server は 2100 個まで）
const MAX_PARAMS: usize = 2000;

/// 条件の中の、いちばん値の多い IN の、値の数
fn longest_in(e: &Expr) -> usize {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut longest = 0;
    let _ = e.apply(|e| {
        if let Expr::InList(l) = e {
            longest = longest.max(l.list.len());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    longest
}

#[derive(Debug)]
struct DbTable {
    notes: Arc<CsvNotes>,
    /// 定義の型に直した後の列
    schema: SchemaRef,
    def: DbTableDef,
    def_file: String,
    /// DB の側の列の型（定義の列の順）
    kinds: Vec<DbKind>,
    parsers: Arc<Vec<ParseUdf>>,
}

impl DbTable {
    fn column(&self, e: &Expr) -> Option<usize> {
        let Expr::Column(c) = e else { return None };
        self.def.columns.iter().position(|d| d.name == c.name)
    }

    /// 列 i と比べる定数として、DB に送れるか
    fn param(&self, i: usize, e: &Expr) -> Option<Param> {
        let Expr::Literal(value, _) = e else { return None };
        let column = &self.def.columns[i];
        match (column.ty, self.kinds[i], value) {
            (CsvType::Int, DbKind::Integer, ScalarValue::Int64(Some(v))) => Some(Param::Int(*v)),
            (CsvType::Str, DbKind::Text, ScalarValue::Utf8(Some(v)) | ScalarValue::LargeUtf8(Some(v)) | ScalarValue::Utf8View(Some(v))) => Some(Param::Text(v.clone())),
            (CsvType::Date, DbKind::Date, ScalarValue::Date32(Some(v))) if column.format.is_none() => Some(Param::Date(*v)),
            _ => None,
        }
    }

    /// 条件を、WHERE に書く形にする。送れない形なら None
    fn translate(&self, e: &Expr, params: &mut Vec<Param>) -> Option<String> {
        match e {
            Expr::BinaryExpr(BinaryExpr { left, op: op @ (Operator::And | Operator::Or), right }) => {
                let (l, r) = (self.translate(left, params)?, self.translate(right, params)?);
                Some(format!("({l} {} {r})", if *op == Operator::And { "AND" } else { "OR" }))
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                // 列 と 定数（逆向きなら、向きを直す）
                let (i, value, op) = match (self.column(left), self.column(right)) {
                    (Some(i), None) => (i, right, *op),
                    (None, Some(i)) => (i, left, op.swap()?),
                    _ => return None,
                };
                let sign = match op {
                    Operator::Eq => "=",
                    Operator::NotEq => "<>",
                    Operator::Lt => "<",
                    Operator::LtEq => "<=",
                    Operator::Gt => ">",
                    Operator::GtEq => ">=",
                    _ => return None,
                };
                let param = self.param(i, value)?;
                // 文字列は、= だけ（照合順序の違いで、大小と <> は答えが変わり得る）
                if matches!(param, Param::Text(_)) && op != Operator::Eq {
                    return None;
                }
                params.push(param);
                Some(format!("{} {sign} ?", crate::db_out::quoted(&self.def.columns[i].name)))
            }
            Expr::InList(list) if !list.list.is_empty() => {
                let i = self.column(&list.expr)?;
                let values: Vec<Param> = list.list.iter().map(|v| self.param(i, v)).collect::<Option<_>>()?;
                // 文字列の NOT IN は、送らない（<> と同じ理由）
                if list.negated && matches!(values[0], Param::Text(_)) {
                    return None;
                }
                let marks = vec!["?"; values.len()].join(", ");
                params.extend(values);
                Some(format!("{} {}IN ({marks})", crate::db_out::quoted(&self.def.columns[i].name), if list.negated { "NOT " } else { "" }))
            }
            Expr::IsNotNull(inner) => Some(format!("{} IS NOT NULL", crate::db_out::quoted(&self.def.columns[self.column(inner)?].name))),
            Expr::IsNull(inner) => {
                let i = self.column(inner)?;
                (self.def.columns[i].ty == CsvType::Str).then(|| format!("{} IS NULL", crate::db_out::quoted(&self.def.columns[i].name)))
            }
            _ => None,
        }
    }
}

#[async_trait]
impl TableProvider for DbTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// 送れる条件は「送るが、エンジンでも見る」（Inexact）。送れない条件は、エンジンだけで見る
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| match self.translate(f, &mut Vec::new()) {
                Some(_) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(&self, _: &dyn Session, projection: Option<&Vec<usize>>, filters: &[Expr], _: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.def.columns.len()).collect();
        let mut columns = projection.cloned().unwrap_or(all);
        if columns.is_empty() {
            // 行の数だけが要るとき: どれか1列を読む
            columns.push(0);
        }
        let mut sent: Vec<(usize, String, Vec<Param>)> = Vec::new();
        for (at, f) in filters.iter().enumerate() {
            let mut own = Vec::new();
            let Some(text) = self.translate(f, &mut own) else { continue };
            sent.push((at, text, own));
        }
        // 値の少ない条件から順に、DB の上限に収まる分だけを送る。送らない条件は、エンジンが見る（Inexact なので、いつも見ている）
        sent.sort_by_key(|(_, _, own)| own.len());
        let mut total = 0;
        sent.retain(|(at, _, own)| {
            let fits = longest_in(&filters[*at]) <= MAX_IN && total + own.len() <= MAX_PARAMS;
            if fits {
                total += own.len();
            } else {
                let mut columns: Vec<String> = filters[*at].column_refs().iter().map(|c| c.name.clone()).collect();
                columns.sort();
                self.notes.add_unsent(&self.def_file, format!("{} の条件（値 {} 個）", columns.join("・"), own.len()));
            }
            fits
        });
        sent.sort_by_key(|(at, _, _)| *at);
        let mut params = Vec::new();
        let mut conditions: Vec<String> = Vec::new();
        for (_, text, own) in sent {
            conditions.push(text);
            params.extend(own);
        }
        let sql = select(&self.def, &columns, (!conditions.is_empty()).then(|| conditions.join(" AND ")).as_deref());
        let schema: SchemaRef = Arc::new(self.schema.project(&columns)?);
        let wanted = projection.is_some_and(|p| p.is_empty());
        let part = TableStream { schema: schema.clone(), def: self.def.clone(), def_file: self.def_file.clone(), sql, params, columns, parsers: self.parsers.clone() };
        // 行の数だけが要るときは、読んだ1列を捨てる
        let none: Vec<usize> = Vec::new();
        let exec = StreamingTableExec::try_new(schema, vec![Arc::new(part)], wanted.then_some(&none), Vec::new(), false, None)?;
        Ok(Arc::new(exec))
    }
}

#[derive(Debug)]
struct TableStream {
    schema: SchemaRef,
    def: DbTableDef,
    def_file: String,
    sql: String,
    params: Vec<Param>,
    /// 読む列（定義の列の番号）
    columns: Vec<usize>,
    parsers: Arc<Vec<ParseUdf>>,
}

/// 日付の列に、時刻つきの値（2026-12-24 00:00:00。日付の型が日時を兼ねる DB）が来たら、日付の部分だけにする
fn date_only(text: &str) -> &str {
    match text.split_at_checked(10) {
        Some((date, rest)) if !rest.is_empty() && rest.chars().all(|c| matches!(c, ' ' | 'T' | '0' | ':' | '.')) => date,
        _ => text,
    }
}

impl PartitionStream for TableStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::physical_plan::SendableRecordBatchStream {
        let mut builder = datafusion::physical_plan::stream::RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = builder.tx();
        let (schema, def, def_file, sql) = (self.schema.clone(), self.def.clone(), self.def_file.clone(), self.sql.clone());
        let (params, read, parsers) = (self.params.clone(), self.columns.clone(), self.parsers.clone());
        builder.spawn_blocking(move || {
            let fail = |what: &str, e: odbc_api::Error| err(format!("{def_file}: {what}: {e}"));
            let connection = connect(&def, &def_file)?;
            let what = format!("表 {} を読めません（表の名前・列の名前を確かめてください: {sql}）", def.table);
            let bound: Vec<Box<dyn InputParameter>> = params.iter().map(Param::boxed).collect::<Option<_>>().ok_or_else(|| err(format!("{def_file}: 条件の値を、DB に渡す形にできません")))?;
            {
                let mut sent = SENT.lock().expect("送った文の記録");
                if sent.len() >= 32 {
                    sent.remove(0);
                }
                sent.push(sql.clone());
            }
            let Some(mut cursor) = connection.execute(&sql, &bound[..], None).map_err(|e| fail(&what, e))? else {
                return Err(err(format!("{def_file}: {what}: 結果が返りませんでした")));
            };
            let dates: Vec<bool> = read.iter().map(|&i| def.columns[i].ty == CsvType::Date && def.columns[i].format.is_none()).collect();
            let mut columns: Vec<StringBuilder> = read.iter().map(|_| StringBuilder::new()).collect();
            let mut rows = 0;
            let mut wide: Vec<u16> = Vec::new();
            // 文字の列を、定義の型に直して渡す。受け取る側が止めていたら false
            let flush = |columns: &mut Vec<StringBuilder>| -> Result<bool> {
                let arrays: Vec<ArrayRef> = columns
                    .iter_mut()
                    .zip(&read)
                    .map(|(b, &i)| {
                        let text: ArrayRef = Arc::new(b.finish());
                        if def.columns[i].ty == CsvType::Str { text } else { parsers[i].parse(&text) }
                    })
                    .collect();
                let batch = RecordBatch::try_new(schema.clone(), arrays)?;
                Ok(tx.blocking_send(Ok(batch)).is_ok())
            };
            while let Some(mut row) = cursor.next_row().map_err(|e| fail(&what, e))? {
                for (n, column) in columns.iter_mut().enumerate() {
                    if row.get_wide_text(n as u16 + 1, &mut wide).map_err(|e| fail(&what, e))? {
                        let text = String::from_utf16_lossy(&wide);
                        column.append_value(if dates[n] { date_only(&text) } else { &text });
                    } else {
                        column.append_null();
                    }
                }
                rows += 1;
                if rows == BATCH_ROWS {
                    rows = 0;
                    if !flush(&mut columns)? {
                        return Ok(());
                    }
                }
            }
            if rows > 0 {
                flush(&mut columns)?;
            }
            Ok(())
        });
        builder.build()
    }
}
