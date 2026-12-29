//! 構文木を実行する（PDV による1行ずつの処理。リファレンス 1章、並列は spec §4）。
//!
//! 1. 準備
//!    - STREAM のデータセットの並びを展開する（dataset_list.rs）
//!    - 入力・参照データのスキーマから PDV をコンパイルする（compile.rs）
//!    - LOOKUP / 内側 FOREACH: 参照データからハッシュテーブルを作る（全ワーカーで共有する）
//!    - OUTPUT: 書き出し先の Parquet を開く（列は PDV の全変数から in= を除いたもの）
//! 2. データセット（ファイル）を順に、1行ずつ PDV に展開して文を書いた順に実行する（--threads が2以上なら並列）
//!    - 1行ごとに PDV を初期化する（入力列はその行の値、それ以外は NULL。spec §3.2）
//!    - RECALL はキーごとの表から値を思い出し、行の終わりに覚え直す（spec §3.8）
//!    - OUTPUT はその時点の PDV をワーカーの出力バッファに追加し、一定行数たまったら書き出し役に送る
//!    - GROUPBY はワーカーごとに途中まで集計し、最後に合わせる
//! 3. 外に何も残さないステップ（OUTPUT が無い・出力先がすべて _NULL_）は実行しない（統計で知らせる）
//!
//! データセット名は LIB で定義したライブラリから解決する（リファレンス 4章、src/library.rs）。
//! work ライブラリは実行ごとに作成し、実行終了時（エラー終了を含む）に削除する。

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{ArrayRef, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast_with_options, concat, take, CastOptions};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr as DfExpr;
use datafusion::prelude::*;
use futures::StreamExt;

use crate::debug::{DebugRun, Debugger};
use crate::inspect::{self, TableInfo, TableSource, TableView};
use crate::names::{find, Found};
use crate::compile::{compile, drop_unused_inputs, resolve_columns, CaseNote, OutputCols, Overwrite, PIter, PStmt, Plan, RecallSpec, SourceSchema};
use crate::library::{Libraries, Member, WorkDir};
use crate::lookup::{self, GroupTable, LookupTable, ReadCache};
use crate::near::NearTable;
use crate::recall::{find_conflicts, ConflictKeys, RecallTable};
use crate::group::{AggTable, SpillConfig};
use crate::output::OutputWriter;
use crate::report::{Amount, Level, Stat, MEMORY};
use crate::bind_set::{expr_value, BindSet};
use crate::pushdown::split_where;
use crate::dataset_list;
use crate::parser::{walk_stmts, AggFunc, DatasetItem, Stream, Lookup, Output, Program, Script, Stmt, replace_today};
use crate::expr::{sum_add, truthy};
use crate::value::{ColumnBuilder, ColumnReader, Kind, SmallStr, Value};
use crate::pandora::{show_value, Pandora};
use crate::sys_ds::{resolve_sys, SysSource};
use crate::virtual_ds::{UserVds, VCall, VSource, VStats, VdsCache, DEFAULT_CACHE_ROWS, DEFAULT_ROW_LIMIT};

mod live;

/// 出力バッファがこの行数に達したら書き出す（spec §6 の出力バッファリング）
const FLUSH_ROWS: usize = 8192;

/// LIVE; の途中経過の知らせ先（1行ずつ受け取る）
pub type LiveLog = Arc<dyn Fn(&str) + Send + Sync>;

/// 実行時の設定
#[derive(Clone)]
pub struct RunOptions {
    /// work ルート（None なら OS の一時フォルダ）
    pub work_root: Option<PathBuf>,
    /// 仮想データセットの1回の呼び出しで作る行数の上限（spec §3A.4。起動引数 --vds-row-limit）
    pub vds_row_limit: usize,
    /// ユーザ仮想データセットのキャッシュに覚えておく行数の上限（ワーカーごと。spec §3A.3。起動引数 --vds-cache-rows。0 なら使わない）
    pub vds_cache_rows: usize,
    /// メモリの予算（バイト。spec §6）。GROUPBY の表がこれを超えたら中間ファイルに逃がす。
    /// 既定は物理メモリの半分。並列のときはワーカーの数で、GROUPBY が複数ならその数でも割って使う
    pub memory_budget: crate::memory::Budget,
    /// メモリの表（LOOKUP・内側 FOREACH・RECALL・GROUPBY）に持てるキー・行の数（既定は約 42 億。テストで小さくするためのもの。spec §6）
    pub table_key_limit: usize,
    /// parallel=file のときのスレッドの数の上限（spec §4。起動引数 --threads。既定は CPU のコア数）。
    /// parallel= が無ければ使わない（並びの順に1本で読む）
    pub threads: usize,
    /// today() の値（1970-01-01 からの日数。起動引数 --today）。None なら実行を始めたときのこの PC の日付
    pub today: Option<i32>,
    /// バインド変数の版の全部（最後が、ステップを始めるときの姿。デバッガが見せる）
    pub bind_versions: Arc<Vec<crate::sys_ds::BindVersion>>,
    /// 起動時に渡した 名前=値（sys.args が1行ずつ返す。リファレンス 17章）
    pub args: Vec<(String, String)>,
    /// LIVE; を止める合図（true にすると、読みかけの分を捨てて終わる。spec §3.10）。main は Ctrl+C で立てる。
    /// None なら止める手段が無い（LIVE; のテストでは必ず渡す）
    pub stop: Option<Arc<AtomicBool>>,
    /// LIVE; の途中経過の知らせ先（1行ずつ）。None なら、終わったときの統計の後ろにまとめる
    pub live_log: Option<LiveLog>,
    /// ステップ実行のデバッガ（あれば、並列にせず1スレッドで処理する。src/debug.rs）
    pub debug: Option<Arc<Debugger>>,
    /// 通すだけの列（読んだまま書き出す列）を、値に直さずに Arrow の列のまま写す（既定は true。結果は変わらない。
    /// false は、テストで今までの道と比べるためのもの）
    pub pass_through: bool,
    /// 行の処理を、読んだバッチごとに複数のスレッドに配る（既定は true。出力の行の順番は1本で処理したときと同じ。
    /// false は、テストで1本の道と比べるためのもの。スレッドの数は threads）
    pub row_parallel: bool,
    /// 進み具合を数える置き場（エディタのフローの図。無ければ数えない。src/progress.rs）
    pub progress: Option<Arc<crate::progress::Progress>>,
    /// バインド変数を、work に残っている前の実行の値から始める（既定は false ＝ 宣言の初期値から。エディタの「このステップを実行」だけ true）
    pub keep_binds: bool,
}

/// この PC の今日の日付（1970-01-01 からの日数）
pub(crate) fn local_today() -> i32 {
    use chrono::Datelike;
    let d = chrono::Local::now().date_naive();
    crate::date::from_ymd(d.year() as i64, d.month() as i64, d.day() as i64).expect("今日の日付は扱える範囲にある")
}

/// スレッドの数の既定（CPU のコア数）
pub fn default_threads() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

impl Default for RunOptions {
    fn default() -> Self {
        RunOptions {
            work_root: None,
            vds_row_limit: DEFAULT_ROW_LIMIT,
            vds_cache_rows: DEFAULT_CACHE_ROWS,
            memory_budget: crate::memory::default_budget(),
            table_key_limit: crate::group::MAX_TABLE_KEYS,
            threads: default_threads(),
            today: None,
            bind_versions: Arc::default(),
            args: Vec::new(),
            stop: None,
            live_log: None,
            debug: None,
            pass_through: true,
            row_parallel: true,
            progress: None,
            keep_binds: false,
        }
    }
}

/// 仮想データセットの実行時の状態（spec §3A.4）
struct VdsRun {
    /// この行の処理を終えた（UPDATE・DELETE を通った。残りの文は実行しない。行の初めに false に戻す）
    row_done: bool,
    /// 1回の呼び出しで作る行数の上限
    limit: usize,
    /// 参照データの番号ごとの統計（Parquet の番号の分は使わない）
    stats: Vec<VStats>,
    /// パンドラの箱（spec §1・§7）
    pandora: Pandora,
    /// RECALL の表（spec §3.8）
    recall: RecallRun,
    /// ユーザ仮想データセットのキャッシュ（spec §3A.3）
    cache: VdsCache,
    /// 参照データの番号ごとの、ディスクの索引から読んだ塊（spec §6）
    reads: Vec<ReadCache>,
    /// ステップ実行のデバッガ（.vds の本体の中には入らない）
    debug: Option<DebugRun>,
    /// ベクトルの鍵で、今のバッチの行をまとめて探した結果（参照データの番号ごと。バッチの行ごとの（近さ, 表の行の番号））
    pre: Vec<Option<Vec<Vec<(f64, usize)>>>>,
    /// 今の行の、バッチの中の番号（pre を引く）
    pre_row: usize,
}

/// ベクトルの鍵の LOOKUP / 内側 FOREACH のうち、バッチの行をまとめて探せるもの（near::nearest_many）。
/// まとめて探せるのは、鍵が入力の列そのまま（どの文も書き換えない）で、文が外側（IF・繰り返しの中ではない）にあるとき
struct PreNear {
    /// 参照データの番号
    index: usize,
    /// 等しさの鍵とベクトルの、読んだバッチの中の列の番号
    key_cols: Vec<usize>,
    vector_col: usize,
    limit: usize,
}

/// まとめて探した結果を持つ行数の上限（1行あたり）。これより多く受け取る文は、1行ずつ探す
const PRE_NEAR_LIMIT: usize = 1000;

fn pre_nears(plan: &Plan, tables: &[Table], debug: bool) -> Vec<PreNear> {
    // デバッガは止まっている所で変数を書き換えられる。where= の残りがあると、読み飛ばす行の分まで探すことになる
    if debug || plan.where_.is_some() || plan.input_vcall.is_some() {
        return Vec::new();
    }
    let mut u = SlotUse::default();
    slot_use(&plan.stmts, &mut u);
    let mut uses = vec![0usize; tables.len()];
    collect_refs(&plan.stmts, &mut |index, _| uses[index] += 1);
    let column = |slot: usize| plan.input_slots.iter().position(|&s| s == slot).filter(|_| !u.written.contains(&slot));
    let mut out = Vec::new();
    for stmt in &plan.stmts {
        let (index, key_slots, near, one) = match stmt {
            PStmt::Lookup { index, key_slots, near: Some(n), vcall: None, .. } => (*index, key_slots, n, true),
            PStmt::ForEach { index, key_slots, near: Some(n), vcall: None, .. } => (*index, key_slots, n, false),
            _ => continue,
        };
        let limit = match (&n_rows(near), one) {
            (_, true) => 1,
            (Some(n), false) => *n,
            (None, false) => continue,
        };
        let key_cols: Option<Vec<usize>> = key_slots.iter().map(|&s| column(s)).collect();
        if let (Some(key_cols), Some(vector_col), true, true) = (key_cols, column(near.slot), uses[index] == 1, limit <= PRE_NEAR_LIMIT) {
            out.push(PreNear { index, key_cols, vector_col, limit });
        }
    }
    out
}

/// FOREACH の rows= が定数なら、その数（rows= が無い・式のときは None）
fn n_rows(near: &crate::compile::Near) -> Option<usize> {
    match &near.rows {
        Some(crate::expr::CExpr::Const(Value::Int(i))) => Some((*i).max(0) as usize),
        _ => None,
    }
}

/// バインド変数の置き場（スクリプトの実行の間、ステップをまたいで値を持つ）。
/// 値の元は、work の下の bind フォルダの Parquet（バインド変数 1 つが、同じ名前の Parquet 1 つ。列は value、データセット型は dataset）。
/// 宣言のときに、初期値の行で作る（版 1）。ステップを始めるときに読んで、@名前 を解決する。
/// 値を変えるのは、bind.名前 への、ふつうの APPEND・UPDATE・DELETE（リファレンス 10章）
#[derive(Default)]
pub struct BindStore {
    vars: Vec<BindVar>,
    /// 版（1 から。版 1 は宣言の初期値、その後は、バインド変数を変えたステップが終わるたびに1つ増える）
    versions: Vec<crate::sys_ds::BindVersion>,
    /// 前の版も残すか（デバッガで動かしているときだけ。値が多いと、版ごとにメモリを使うため）
    keep_versions: bool,
}

struct BindVar {
    name: String,
    ty: crate::parser::CsvType,
    /// データセット型（値は「ライブラリ名.データセット名」の文字列）
    dataset: bool,
    /// 今の値（bind の Parquet から読んだもの。NULL と重なりは除く）
    values: Arc<BindSet>,
    /// 値を読んだときの、Parquet の大きさと更新日時（変わっていなければ、読み直さない）
    read: Option<(u64, std::time::SystemTime)>,
    /// データセット型の手本（最後に入っていた、最初のデータセット名。空になっても覚えておく。空のときの LOOKUP・FOREACH が、列の形を知るのに使う）
    template: Option<String>,
}

impl BindVar {
    fn new(d: &crate::parser::BindDecl) -> Self {
        Self { name: d.name.clone(), ty: d.ty, dataset: d.dataset, values: Arc::new(BindSet::new(&d.name, d.ty, [])), read: None, template: None }
    }
}

/// バインド変数の Parquet の、列の型
fn bind_type(ty: crate::parser::CsvType) -> DataType {
    use crate::parser::CsvType;
    match ty {
        CsvType::Str => DataType::Utf8,
        CsvType::Int => DataType::Int64,
        CsvType::Float => DataType::Float64,
        CsvType::Bool => DataType::Boolean,
        CsvType::Date => DataType::Date32,
        CsvType::DateTime => Kind::Timestamp.canonical_type(),
    }
}

/// バインド変数の Parquet を、初期値の行で作る（今あるものは、作り直す）
fn write_bind_file(path: &Path, d: &crate::parser::BindDecl) -> Result<()> {
    use crate::parser::{BinOp, CsvType, Expr};
    use datafusion::arrow::array::{BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
    let fail = |e: String| plan_err(format!("{}行目: バインド変数「{}」の置き場（{}）を作れません: {e}", d.line, d.name, path.display()));
    let array: ArrayRef = match d.ty {
        CsvType::Str => Arc::new(StringArray::from_iter(d.init.iter().map(|e| if let Expr::Str(s) = e { Some(s.as_str()) } else { None }))),
        CsvType::Int => Arc::new(Int64Array::from_iter(d.init.iter().map(|e| if let Expr::Int(i) = e { Some(*i) } else { None }))),
        CsvType::Float => Arc::new(Float64Array::from_iter(d.init.iter().map(|e| if let Expr::Float(f) = e { Some(*f) } else { None }))),
        // 真偽値は、1 = 1（真）/ 1 = 0（偽）の形で持っている
        CsvType::Bool => Arc::new(BooleanArray::from_iter(d.init.iter().map(|e| if let Expr::Binary(BinOp::Eq, _, b) = e { Some(**b == Expr::Int(1)) } else { None }))),
        CsvType::Date => Arc::new(Date32Array::from_iter(d.init.iter().map(|e| if let Expr::Date(v) = e { Some(*v) } else { None }))),
        CsvType::DateTime => {
            let raw: ArrayRef = Arc::new(Int64Array::from_iter(d.init.iter().map(|e| if let Expr::DateTime(t) = e { Some(*t) } else { None })));
            cast_with_options(&raw, &bind_type(d.ty), &CastOptions::default()).map_err(|e| fail(e.to_string()))?
        }
    };
    let column = if d.dataset { crate::parser::BIND_DATASET_COLUMN } else { crate::parser::BIND_VALUE_COLUMN };
    let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new(column, bind_type(d.ty), true)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![array]).map_err(|e| fail(e.to_string()))?;
    let file = std::fs::File::create(path).map_err(|e| fail(e.to_string()))?;
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(file, schema, None).map_err(|e| fail(e.to_string()))?;
    writer.write(&batch).map_err(|e| fail(e.to_string()))?;
    writer.close().map_err(|e| fail(e.to_string()))?;
    Ok(())
}

/// バインド変数の Parquet の今の姿（UPDATE・DELETE の更新分を重ねたもの）を読んで、値の並びにする。NULL と、重なった値は除く。
/// version があれば、その版の時点の姿（版 1 は、宣言の初期値）
async fn read_bind_file(path: &Path, var: &BindVar, version: Option<u32>) -> Result<BindSet> {
    use crate::parser::CsvType;
    use crate::value::SmallStr;
    use datafusion::arrow::array::{Array, BooleanArray, Date32Array, Float64Array, Int64Array, StringArray};
    let shown = format!("{}.{}", crate::parser::BIND_LIB, var.name);
    let fail = |e: String| plan_err(format!("バインド変数 @{}: 置き場（{}）を読めません: {e}", var.name, path.display()));
    let ctx = SessionContext::new();
    let df = match version.is_some() || has_updates(path) {
        true => crate::update::Source::open(path, version, false)?.read(&ctx, None)?.0,
        false => ctx.read_parquet(path.to_string_lossy().into_owned(), ParquetReadOptions::default()).await.map_err(|e| fail(e.to_string()))?,
    };
    let column = if var.dataset { crate::parser::BIND_DATASET_COLUMN } else { crate::parser::BIND_VALUE_COLUMN };
    let batches = df.collect().await.map_err(|e| fail(e.to_string()))?;
    let mut out: Vec<Value> = Vec::new();
    for batch in &batches {
        let Some(array) = batch.column_by_name(column) else {
            return Err(plan_err(format!("バインド変数 @{}: {shown} に、列「{column}」がありません", var.name)));
        };
        let ty = bind_type(var.ty);
        let array = cast_with_options(array, &ty, &CastOptions::default()).map_err(|e| fail(e.to_string()))?;
        // 日時は、整数（マイクロ秒）にして取り出す
        let array = if matches!(ty, DataType::Timestamp(..)) { cast_with_options(&array, &DataType::Int64, &CastOptions::default()).map_err(|e| fail(e.to_string()))? } else { array };
        for row in 0..array.len() {
            if array.is_null(row) {
                continue;
            }
            let any = array.as_any();
            let value = match var.ty {
                CsvType::Str => Value::Str(any.downcast_ref::<StringArray>().map(|a| SmallStr::from(a.value(row))).unwrap_or_else(|| SmallStr::from(""))),
                CsvType::Int => Value::Int(any.downcast_ref::<Int64Array>().map_or(0, |a| a.value(row))),
                CsvType::Float => Value::Float(any.downcast_ref::<Float64Array>().map_or(0.0, |a| a.value(row))),
                CsvType::Bool => Value::Bool(any.downcast_ref::<BooleanArray>().is_some_and(|a| a.value(row))),
                CsvType::Date => Value::Date(any.downcast_ref::<Date32Array>().map_or(0, |a| a.value(row))),
                CsvType::DateTime => Value::Timestamp(any.downcast_ref::<Int64Array>().map_or(0, |a| a.value(row))),
            };
            if let (true, Value::Str(name)) = (var.dataset, &value) {
                crate::parser::check_bind_dataset(name.as_str()).map_err(|m| plan_err(format!("バインド変数 @{}: {m}", var.name)))?;
            }
            out.push(value);
        }
    }
    Ok(BindSet::new(&var.name, var.ty, out))
}

/// bind フォルダ dir に、変数 d の、初期値の行の Parquet を作る（在れば、作り直して版 1 に戻す）
fn init_bind_file(dir: &Path, d: &crate::parser::BindDecl) -> Result<()> {
    std::fs::create_dir_all(dir).map_err(|e| plan_err(format!("バインド変数の置き場（{}）を作れません: {e}", dir.display())))?;
    let path = dir.join(format!("{}.parquet", d.name));
    // 前の実行の残り（エディタは、閉じるまで work を残す）の、更新分の書きかけを片づける
    for ext in std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path()) {
        let stale = ext.file_stem() == path.file_stem() && ext.extension().is_some_and(|e| e.to_string_lossy().starts_with("parquet_"));
        if stale {
            let _ = std::fs::remove_file(&ext);
        }
    }
    write_bind_file(&path, d)
}

/// バインド変数 name の中身を、スクリプトの宣言（BIND 型 名前 = 初期値;）の初期値に戻す（エディタのツリーの「初期化」）。前の版は無くなる
pub fn reset_bind(decls: &[crate::parser::BindDecl], name: &str, work: &WorkDir) -> Result<()> {
    let decl = decls.iter().find(|d| crate::names::same(&d.name, name));
    let decl = decl.ok_or_else(|| plan_err(format!("バインド変数「{name}」の宣言（BIND 型 {name} = 初期値;）が、今のスクリプトにありません")))?;
    init_bind_file(&bind_dir(work), decl)
}

/// 前の実行の Parquet（path）が、今の宣言 d と同じ型・同じ初期値で作られたものか（初期値は、版 1 に残っている）。無い・読めないなら false
async fn declared_same(path: &Path, d: &crate::parser::BindDecl, var: &BindVar) -> bool {
    let column = if d.dataset { crate::parser::BIND_DATASET_COLUMN } else { crate::parser::BIND_VALUE_COLUMN };
    let same_type = std::fs::File::open(path)
        .ok()
        .and_then(|f| datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f).ok())
        .is_some_and(|b| b.schema().field_with_name(column).is_ok_and(|f| *f.data_type() == bind_type(d.ty)));
    let init = BindSet::new(&d.name, d.ty, d.init.iter().filter_map(expr_value));
    same_type && read_bind_file(path, var, Some(1)).await.is_ok_and(|first| first == init)
}

/// 宣言したバインド変数の、版ごとの値（エディタの「バインドログ」）: (名前, 版 1 から順の、値の文字の並び)。
/// 版の番号は、STREAM bind.名前 version=番号; と同じ。まだ作られていない変数は、版が 0 個
pub async fn bind_history(decls: &[crate::parser::BindDecl], work: &WorkDir) -> Result<Vec<(String, Vec<Vec<String>>)>> {
    let mut out = Vec::new();
    for d in decls {
        let path = bind_dir(work).join(format!("{}.parquet", d.name));
        let var = BindVar::new(d);
        let mut versions = Vec::new();
        if path.exists() {
            let last = crate::update::list_of(&path)?.last().map_or(1, |u| u.version);
            for version in 1..=last {
                let values = read_bind_file(&path, &var, Some(version)).await?;
                versions.push(crate::sys_ds::bind_texts(&values.values));
            }
        }
        out.push((d.name.clone(), versions));
    }
    Ok(out)
}

/// スクリプトの宣言 decls に、bind フォルダの中身を合わせる（エディタが、BIND を書くたびに呼ぶ）。
/// 新しい変数と、型か初期値の宣言が変わった変数は、初期値で作り直す。宣言の無くなった変数は消す。
/// 宣言の変わっていない変数は、実行で変わった値のまま残す。何か変えたら true
pub async fn sync_binds(decls: &[crate::parser::BindDecl], work: &WorkDir) -> Result<bool> {
    let dir = bind_dir(work);
    let mut changed = false;
    for d in decls {
        let var = BindVar::new(d);
        if !declared_same(&dir.join(format!("{}.parquet", d.name)), d, &var).await {
            init_bind_file(&dir, d)?;
            changed = true;
        }
    }
    for path in std::fs::read_dir(&dir).into_iter().flatten().flatten().map(|e| e.path()) {
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
        let parquet = path.extension().is_some_and(|e| e == "parquet");
        if parquet && !decls.iter().any(|d| crate::names::same(&d.name, stem)) {
            std::fs::remove_file(&path).map_err(|e| plan_err(format!("{} を消せません: {e}", path.display())))?;
            changed = true;
        }
    }
    Ok(changed)
}

impl BindStore {
    /// 宣言を取り込む（もう在る変数はそのまま）。初めての変数は、bind フォルダ dir に、初期値の行の Parquet を作る（版 1）。
    /// keep なら、前の実行の Parquet が残っていれば、それを使う（型か初期値の宣言が変わっていたら、作り直す）
    async fn declare(&mut self, decls: &[crate::parser::BindDecl], dir: &Path, keep: bool) -> Result<()> {
        for d in decls {
            if !self.vars.iter().any(|v| crate::names::same(&v.name, &d.name)) {
                let var = BindVar::new(d);
                if !(keep && declared_same(&dir.join(format!("{}.parquet", d.name)), d, &var).await) {
                    init_bind_file(dir, d)?;
                }
                self.vars.push(var);
            }
        }
        Ok(())
    }

    /// 値を、bind フォルダの Parquet から読み直す（ステップを始めるとき・終わったとき）
    async fn load(&mut self, dir: &Path) -> Result<()> {
        for v in &mut self.vars {
            let path = dir.join(format!("{}.parquet", v.name));
            let now = std::fs::metadata(&path).ok().and_then(|m| Some((m.len(), m.modified().ok()?)));
            if now.is_some() && now == v.read {
                continue;
            }
            v.values = Arc::new(read_bind_file(&path, v, None).await?);
            v.read = now;
            if let (true, Some(crate::parser::Expr::Str(s))) = (v.dataset, v.values.exprs().next()) {
                v.template = Some(s);
            }
        }
        Ok(())
    }

    /// データセット型のバインド変数の今の値: (@名前, データセット名)
    fn aliases(&self) -> Vec<(String, Vec<String>)> {
        let names = |v: &BindVar| v.values.exprs().filter_map(|e| if let crate::parser::Expr::Str(s) = e { Some(s) } else { None }).collect();
        self.vars.iter().filter(|v| v.dataset).map(|v| (format!("@{}", v.name), names(v))).collect()
    }

    /// 版をそろえる（宣言を取り込んだ後に呼ぶ）: 最初なら版 1 を作る。後から宣言された変数は、前の版にも初期値で足す
    fn sync(&mut self) {
        let now = self.table();
        if self.versions.is_empty() {
            self.versions.push(crate::sys_ds::BindVersion { line: None, rows: Arc::new(now) });
            return;
        }
        for v in &mut self.versions {
            for row in &now {
                if !v.rows.iter().any(|r| crate::names::same(&r.name, &row.name)) {
                    Arc::make_mut(&mut v.rows).push(row.clone());
                }
            }
        }
    }

    /// バインド変数を変えるステップが終わった: 前の版から変わっていれば、新しい版を足す（line は、そのステップの STREAM の行）。
    /// 戻り値は、値が変わった変数の名前（変わっていなければ空）
    fn commit(&mut self, line: usize) -> Vec<String> {
        let now = self.table();
        let before = self.versions.last().map(|v| v.rows.clone()).unwrap_or_default();
        let changed: Vec<String> = now.iter().filter(|row| !before.iter().any(|b| b == *row)).map(|row| row.name.clone()).collect();
        if !changed.is_empty() {
            if !self.keep_versions {
                self.versions.clear();
            }
            self.versions.push(crate::sys_ds::BindVersion { line: Some(line), rows: Arc::new(now) });
        }
        changed
    }

    /// 今の姿を、表にする（版を残すのと、デバッガ用）
    fn table(&self) -> Vec<crate::sys_ds::BindRow> {
        self.vars
            .iter()
            .map(|v| crate::sys_ds::BindRow {
                name: v.name.clone(),
                data_type: bind_type(v.ty),
                dataset: v.dataset,
                values: v.values.values.clone(),
            })
            .collect()
    }

    /// ステップの中の @名前 を、今の値の定数に置き換える。
    /// 返すのは、値が2個以上あるのに、in ( ) の外で使った所（使うのは1番目の値だけ。パンドラの箱で知らせる）
    fn apply(&self, program: &mut Program) -> Result<Vec<crate::parser::BindNote>> {
        use crate::parser::{Bound, CsvType};
        crate::parser::replace_binds(program, &|name| match self.vars.iter().find(|v| crate::names::same(&v.name, name)) {
            Some(v) => Bound { ty: v.ty, values: v.values.clone(), template: v.template.clone() },
            None => Bound { ty: CsvType::Str, values: Arc::new(BindSet::new(name, CsvType::Str, [])), template: None }, // 構文で確認済みなので、ここには来ない
        })
        .map_err(plan_err)
    }
}

/// RECALL の実行時の状態: キー → keep= の値 の表と、その行で思い出したキー（spec §3.8・§6 の M-6・M-7）
#[derive(Default)]
struct RecallRun {
    tables: Vec<RecallTable>,
    pending: Vec<Option<Vec<Value>>>,
}

impl RecallRun {
    fn new(plan: &Plan, spill: &SpillConfig) -> Self {
        let tables: Vec<RecallTable> = plan
            .recalls
            .iter()
            .map(|r| {
                let kinds = |slots: &[usize]| slots.iter().map(|&s| plan.vars[s].kind.clone()).collect();
                RecallTable::new(r.line, kinds(&r.key_slots), kinds(&r.var_slots), spill.clone())
            })
            .collect();
        let pending = vec![None; tables.len()];
        RecallRun { tables, pending }
    }

    /// 行の終わり: その行で思い出したキーに、keep= の変数の値を覚え直す
    fn remember(&mut self, specs: &[RecallSpec], pdv: &[Value]) -> Result<()> {
        for (i, pending) in self.pending.iter_mut().enumerate() {
            if let Some(key) = pending.take() {
                self.tables[i].put(key, specs[i].var_slots.iter().map(|&s| pdv[s].clone()).collect())?;
            }
        }
        Ok(())
    }
}

/// ステップが書いたデータセット1つ（エディタの結果の一覧）
#[derive(Debug, Clone)]
pub struct Written {
    /// スクリプトに書いた名前
    pub name: Option<String>,
    /// OUTPUT の行（OUTPUT の無いステップなら STREAM の行）
    pub line: usize,
    pub path: PathBuf,
    pub rows: usize,
}

/// 実行結果
pub struct RunResult {
    /// 書いたデータセット（書いた順）
    pub written: Vec<Written>,
    /// 実行中の統計メッセージ（spec §7 の入口）
    pub stats: Vec<Stat>,
    /// パンドラの箱（spec §1・§7）。実行後に表示する
    pub pandora: Pandora,
}

/// STREAM の rownum= を、このステップの分として覚える（無ければ、前のステップの分を消す）。
/// 行番号を付けられるのは、CSV と Excel のライブラリのデータセットだけ
pub(crate) fn set_rownum(libs: &Libraries, fe: &crate::parser::Stream, input_names: &[String]) -> Result<()> {
    let mut slot = libs.rownum.lock().expect("rownum= の覚え");
    *slot = None;
    let Some(row) = &fe.rownum else { return Ok(()) };
    for name in input_names {
        if resolve_sys(name)?.is_some() || libs.csv_member(name)?.is_none() {
            return Err(plan_err(format!(
                "{}行目: STREAM {name}: rownum= は、Excel と CSV のライブラリのデータセットにだけ書けます",
                fe.line
            )));
        }
    }
    *slot = Some((row.clone(), input_names.to_vec()));
    Ok(())
}

async fn read_dataset(ctx: &SessionContext, libs: &Libraries, name: &str) -> Result<DataFrame> {
    read_dataset_with(ctx, libs, name, false).await
}

/// with_rows: 行番号の列を付けて読む（UPDATE 文があるステップの入力。手元の Parquet だけ）
async fn read_dataset_with(ctx: &SessionContext, libs: &Libraries, name: &str, with_rows: bool) -> Result<DataFrame> {
    // S3 のデータセット（リファレンス 12章）: 実行の初めに取った一覧で、あるかどうかを調べる
    if let Some((s3, member)) = libs.remote(name) {
        let url = s3.url(member);
        if s3.size_of(member).is_none() {
            return Err(plan_err(format!("データセット「{name}」が見つかりません（探した場所: {url}）")));
        }
        return ctx.read_parquet(url, ParquetReadOptions::default()).await;
    }
    // S3 にある、HIVE のライブラリのデータセット（リファレンス 13章）: フォルダの下の一覧を取って、分け方を調べる
    if let Some((s3, member)) = libs.hive_remote(name) {
        let url = s3.folder_url(member);
        let keys = s3.folder_keys(member);
        if keys.is_empty() {
            return Err(plan_err(format!("データセット「{name}」が見つかりません（探した場所: {url}）")));
        }
        let layout = crate::hive::scan_keys(&keys, name)?;
        return crate::hive::read_layout(ctx, url, &layout, name).await;
    }
    // CSV のライブラリの CSV（リファレンス 14章）
    if let Some((mut def, csv)) = libs.csv_member(name)? {
        // STREAM に rownum= があるステップの入力には、行番号の列を付ける
        if let Some((row, names)) = &*libs.rownum.lock().expect("rownum= の覚え") {
            if names.iter().any(|n| crate::names::same(n, name)) {
                def.rownum = Some(row.clone());
            }
        }
        return crate::csv::read(ctx, &def, &csv, name, &libs.csv_notes).await;
    }
    // HIVE のライブラリのデータセット（HIVE 形式の Parquet のフォルダ。リファレンス 13章）
    if let Some(dir) = libs.hive_member(name)? {
        return crate::hive::read(ctx, &dir, name).await;
    }
    // DB のライブラリ（ODBC）の表（リファレンス 16章）
    if let crate::library::Member::Db { def } = libs.resolve_input(name)? {
        return crate::db_in::read(ctx, &def, name, &libs.csv_notes).await;
    }
    let path = libs.resolve(name)?;
    if !path.exists() {
        return Err(plan_err(format!(
            "データセット「{name}」が見つかりません（探した場所: {}）",
            path.display()
        )));
    }
    // 足している途中の印が残っているファイルは、足す前の部分だけを読む（src/append.rs）
    let pending = crate::append::pending_len(&path);
    if let Some(len) = pending {
        let mut notes = libs.pending_notes.lock().expect("足している途中の記録");
        if !notes.iter().any(|(n, ..)| n == name) {
            notes.push((name.to_string(), len, std::fs::metadata(&path).map_or(len, |m| m.len())));
        }
    }
    // 更新分（UPDATE 文で繋いだもの）があるファイルは、重ねて読む。行番号が要るときも、同じ読み方（src/update.rs）
    if with_rows || has_updates(&path) {
        let source = crate::update::Source::open(&path, None, with_rows)?;
        note_updates(libs, name, &source);
        return Ok(source.read(ctx, None)?.0);
    }
    if let Some(len) = pending {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let (store, file) = crate::append::PrefixStore::new(&path, len)?;
        let base = format!("etlpending://f{}/", NEXT.fetch_add(1, AtomicOrdering::Relaxed));
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse(&base)?;
        ctx.register_object_store(url.as_ref(), Arc::new(store));
        return ctx.read_parquet(format!("{base}{file}"), ParquetReadOptions::default()).await;
    }
    ctx.read_parquet(path_str(&path)?, ParquetReadOptions::default())
        .await
}

fn path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| plan_err(format!("パスを文字列にできません: {}", path.display())))
}

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// 式の計算で起きた出来事（0 で割った等。spec §1）を取り出して、その文の出来事として箱に入れる
fn take_notes(pandora: &mut Pandora, line: usize, stmt: &str) {
    for (kind, count, example) in crate::expr::take_notes() {
        pandora.add_count(line, stmt, kind.what(), count, example);
    }
}

/// CSV_W ／ CSV_A のライブラリに、文字でない列を文字にして書いたことを、その文の出来事として箱に入れる（どの列を、どんな形で書いたか）
fn note_converted(pandora: &mut Pandora, line: usize, stmt: &str, path: &Path) {
    for n in crate::csv_out::take_converted(path) {
        pandora.add_count(line, stmt, &format!("列「{}」（{}）を、文字にして書きました（{}）", n.column, n.ty, n.form), n.count, n.example);
    }
}

/// 実行時エラーに、スクリプトの行番号を付ける
fn at_line(line: usize, e: DataFusionError) -> DataFusionError {
    let message = match e {
        DataFusionError::Execution(m) => m,
        other => other.to_string(),
    };
    DataFusionError::Execution(format!("{line}行目: {message}"))
}

/// 同じファイルかどうかを比べるための形（絶対パス・大文字小文字をそろえる）。
/// 別の書き方（相対パスと絶対パス、大文字と小文字）で同じファイルを指していても検出できるようにする。
fn path_identity(path: &Path) -> String {
    std::path::absolute(path)
        .unwrap_or_else(|_| path.to_path_buf())
        .to_string_lossy()
        .to_lowercase()
}

/// FOREACH の中の全ての文（IF の中も含む）を、書かれた順（前順）に並べる
fn all_stmts(program: &Program) -> Vec<&Stmt> {
    let mut out = Vec::new();
    walk_stmts(&program.stream.body, &mut out);
    out
}

/// 更新分を重ねて読んだことを、統計に出すために覚える（同じデータセットは 1 回だけ。更新分が無ければ覚えない）
fn note_updates(libs: &Libraries, name: &str, source: &crate::update::Source) {
    let (updated, deleted) = source.counts();
    if updated + deleted == 0 {
        return;
    }
    let mut notes = libs.update_notes.lock().expect("更新分の記録");
    if !notes.iter().any(|(n, ..)| n == name) {
        notes.push((name.to_string(), source.version(), updated, deleted));
    }
}

/// 更新分（UPDATE 文で繋いだもの）があるファイルか（読めないファイルは、無いとして、ふつうの読み方に任せる）
fn has_updates(path: &Path) -> bool {
    // 行を足した印（INSERT）だけなら、重ねる物は無いので、ふつうに読む
    crate::update::list_of(path).is_ok_and(|u| u.iter().any(|u| !u.inserted))
}

/// UPDATE 文があるステップか
fn has_update_stmt(program: &Program) -> bool {
    all_stmts(program).iter().any(|s| matches!(s, Stmt::Output(o) if o.update))
}

/// OUTPUT / GROUPBY の出力先を確認する。
/// 戻り値は (OUTPUT の出力先, OUTPUT 文ごとの出力先の番号, GROUPBY の出力先, 入力のファイルの識別)。
/// 出力先は最初に現れた順、GROUPBY 文と は文を前順にたどった順（コンパイルの番号と同じ）。
/// 同じ出力先に書けるのは GROUPBY の無い OUTPUT どうしだけ（リファレンス 4.5）。
/// 書き出さない出力先（_NULL_）は、文ごとに別の出力先にする。
/// 入力（STREAM・参照データ）と同じファイルにも書ける。すべての出力を一時ファイルに書き終えてから置き換える（spec §9）
#[allow(clippy::type_complexity)]
fn check_outputs<'a>(
    program: &'a Program,
    libs: &Libraries,
    input_names: &[String],
) -> Result<(Vec<(&'a str, PathBuf)>, Vec<usize>, Vec<(&'a str, PathBuf)>, Vec<String>, Vec<bool>)> {
    // 入力のファイル（仮想データセットはファイルを持たないので除く）
    let mut inputs: Vec<String> = Vec::new();
    let datasets = input_names.iter().chain(source_specs(program).into_iter().map(|(s, _)| &s.dataset));
    for name in datasets {
        if resolve_sys(name)?.is_none() {
            match libs.remote(name) {
                Some((s3, member)) => inputs.push(s3.url(member).to_lowercase()),
                None if libs.hive_remote(name).is_some() => inputs.push(path_identity(&libs.hive_stage(name))),
                // HIVE のライブラリのデータセットは、フォルダ
                None => match libs.hive_member(name)? {
                    Some(dir) => inputs.push(path_identity(&dir)),
                    None => inputs.push(path_identity(&libs.input_path(name)?.map_or_else(|| libs.resolve(name), Ok)?)),
                },
            }
        }
    }

    let (mut outs, mut out_index, mut group_outs) = (Vec::new(), Vec::new(), Vec::new());
    // 出力先のファイル（ファイルの識別, OUTPUT か, outs の番号）
    let mut out_ids: Vec<(String, bool, usize)> = Vec::new();
    // outs の番号ごとの、APPEND の出力先か
    let mut appends: Vec<bool> = Vec::new();
    // CSV ごとの、書き方
    let mut csv_defs: Vec<(String, crate::csv_out::CsvOutDef)> = Vec::new();
    // DB の表ごとの、書き方（表の定義の場所, OUTPUT / APPEND / MODIFY key=(…)）
    let mut db_modes: Vec<(String, String)> = Vec::new();
    // UPDATE 文が更新するデータセット（ファイルの識別, 文の行番号）
    let mut update_lines: Vec<(String, usize, &str)> = Vec::new();
    for stmt in all_stmts(program) {
        let (label, name, list, line) = match stmt {
            // 出力先の無い OUTPUT は、構文解析でエラーにしてある
            Stmt::Output(Output { out: None, .. }) => continue,
            Stmt::Output(Output { out: Some(out), line, delete: true, .. }) => ("DELETE", out.as_str(), &mut outs, *line),
            Stmt::Output(Output { out: Some(out), line, update: true, .. }) => ("UPDATE", out.as_str(), &mut outs, *line),
            Stmt::Output(Output { out: Some(out), line, erase: true, .. }) => ("ERASE", out.as_str(), &mut outs, *line),
            Stmt::Output(Output { out: Some(out), line, modify_key, .. }) if !modify_key.is_empty() => ("MODIFY", out.as_str(), &mut outs, *line),
            // 行を足す文（INSERT;。seed_append_step が、足す先の列の全部を足す出力の文に直している）
            Stmt::Output(Output { out: Some(out), line, append: true, .. }) => ("INSERT", out.as_str(), &mut outs, *line),
            Stmt::Output(Output { out: Some(out), line, .. }) => ("OUTPUT", out.as_str(), &mut outs, *line),
            Stmt::GroupBy(g) => ("GROUPBY", g.out.as_str(), &mut group_outs, g.line),
            _ => continue,
        };
        let append = label == "INSERT";
        // 書き出さない出力先（OUTPUT _NULL_;）は、ファイルを持たない。文ごとに別の出力先として扱う（列がそろっていなくてよい）
        if crate::parser::is_null_output(name) {
            out_index.push(outs.len());
            outs.push((name, PathBuf::new()));
            continue;
        }
        // 表示の名前（OUTPUT 名前 / GROUPBY 名前）
        let shown = match label {
            "GROUPBY" => format!("GROUPBY {name}"),
            "UPDATE" | "DELETE" => label.to_string(),
            _ => format!("{label} {name}"),
        };
        let updating = matches!(label, "UPDATE" | "DELETE");
        if updating && resolve_sys(name)?.is_some() {
            return Err(plan_err(format!("{line}行目: {label}: 更新できるのは、手元の Parquet のデータセットだけです（{name} は仮想データセットなので、更新できません）")));
        }
        // OUTPUT CSV 'ファイル' は、ライブラリを通さない
        let file = match stmt {
            Stmt::Output(o) => o.file.as_deref(),
            _ => None,
        };
        let parquet = match file {
            Some(file) => PathBuf::from(&file.path),
            None => {
                libs.check_access(name, append, &shown).map_err(|e| plan_err(format!("{line}行目: {}", e.message())))?;
                libs.resolve(name).map_err(|e| at_line(line, e))?
            }
        };
        let modify_key: &[String] = match stmt {
            Stmt::Output(o) => &o.modify_key,
            _ => &[],
        };
        let partition: &[String] = match stmt {
            Stmt::Output(o) => &o.partition,
            Stmt::GroupBy(g) => &g.partition,
            _ => &[],
        };
        let path = match modify_key.is_empty() {
            _ if file.is_some() => {
                let file = file.expect("OUTPUT CSV のファイル");
                crate::csv_out::target_for_file(file, name).map_err(|e| plan_err(format!("{line}行目: {shown}: {}", e.message())))?
            }
            true if updating => {
                let path = libs.update_path(name, label == "DELETE", match stmt { Stmt::Output(o) => &o.keep, _ => &[] }).map_err(|e| plan_err(format!("{line}行目: {label}（STREAM {name} の行の更新）: {}", e.message())))?;
                update_lines.push((path_identity(&parquet), line, label));
                path
            }
            true => libs.output_path(name, append, partition).map_err(|e| plan_err(format!("{line}行目: {}", e.message())))?,
            false => libs.modify_path(name, modify_key, label == "ERASE").map_err(|e| plan_err(format!("{line}行目: {shown}: {}", e.message())))?,
        };
        // 同じ DB の表に、MODIFY と、OUTPUT・INSERT・キーの違う MODIFY は、1つのステップで書けない（接続が2つになり、同じ表で待ち合ってしまう）
        if crate::db_out::target(&path).is_some() {
            let mode = if modify_key.is_empty() { label.to_string() } else { format!("{label} key=({})", modify_key.join(" ")) };
            let table = path_identity(&parquet);
            let by_key = |m: &str| m.starts_with("MODIFY") || m.starts_with("ERASE");
            if let Some((_, other)) = db_modes.iter().find(|(t, m)| *t == table && *m != mode && (by_key(m) || by_key(&mode))) {
                return Err(plan_err(format!("{line}行目: {shown}: 同じ DB の表に、{other} と {mode} の両方は、1つのステップでは書けません（ステップを分けます）")));
            }
            db_modes.push((table, mode));
        }
        // S3 に上げるものは、上げる先で見分ける（path は手元の work のファイル）
        let id = libs.remote(name).map_or_else(|| path_identity(&path), |(s3, member)| s3.url(member).to_lowercase());
        // 読んでいるファイルの後ろには足せない（OUTPUT は、書き終えてから置き換えるので書ける）
        if append && inputs.contains(&id) {
            return Err(plan_err(format!(
                "{line}行目: {shown}: このステップが読んでいるデータセットには、行を足せません（読みながら後ろに足すことになるためです。読む分を、先に work に書いておきます）"
            )));
        }
        // DB の表は、読みながら書けない（読む接続と書く接続が、同じ表で待ち合ってしまう）
        if crate::db_out::target(&path).is_some() && inputs.contains(&path_identity(&parquet)) {
            return Err(plan_err(format!(
                "{line}行目: {shown}: このステップが読んでいる DB の表には、書けません（いったん work に書いてから、次のステップで DB に書きます）"
            )));
        }
        if file.is_none() && path == parquet && (parquet.with_extension("vds").exists() || parquet.with_extension("ysgio").exists()) {
            return Err(plan_err(format!(
                "{line}行目: {shown}: 同じ名前の定義（.vds・.ysgio）があるので、書き出せません"
            )));
        }
        // 同じ CSV には、同じ書き方（区切り・文字コードなど）でだけ、何か所からでも書ける
        if let Some(target) = crate::csv_out::target(&path) {
            if csv_defs.iter().any(|(i, def)| *i == id && *def != target.def) {
                return Err(plan_err(format!("{line}行目: {shown}: 同じ CSV に書く OUTPUT どうしで、書き方（encoding=・delimiter= など）が違います（同じ書き方にそろえます）")));
            }
            csv_defs.push((id.clone(), target.def.clone()));
        }
        let is_output = label != "GROUPBY";
        if let Some((_, earlier_output, j)) = out_ids.iter().find(|(i, ..)| *i == id) {
            if is_output && *earlier_output {
                // 同じ出力先に、置き換える文（OUTPUT）と足す文（APPEND）は混ぜられない
                if appends.get(*j).copied() != Some(append) {
                    return Err(plan_err(format!("{line}行目: {shown}: 同じデータセットに、OUTPUT（置き換える）と INSERT（行を足す）の両方は書けません")));
                }
                out_index.push(*j);
                continue;
            }
            return Err(plan_err(format!(
                "{line}行目: {shown}: 同じ出力先が2回指定されています（同じ出力先に書けるのは、GROUPBY の無い OUTPUT どうしだけです）"
            )));
        }
        if is_output {
            out_index.push(list.len());
            appends.resize(list.len() + 1, false);
            appends[list.len()] = append;
        }
        out_ids.push((id, is_output, list.len()));
        list.push((name, path));
    }
    // 更新するデータセットを、同じステップで OUTPUT で置き換えることはできない（どちらが後かで、結果が変わってしまう）
    if let Some((_, line, label)) = update_lines.iter().find(|(id, ..)| out_ids.iter().any(|(o, ..)| o == id)) {
        return Err(plan_err(format!("{line}行目: {label}: 同じステップで、読んでいるデータセットを OUTPUT で置き換えながら、{label} はできません（どちらか一方にします）")));
    }
    appends.resize(outs.len(), false);
    Ok((outs, out_index, group_outs, inputs, appends))
}

/// 同じ出力先の OUTPUT 文をまとめる（リファレンス 4.5）。plan.outputs を出力先ごとの並びにし、
/// 文の OUTPUT の番号を出力先の番号に置き換える。keep= / drop= はどれか1つの文に書けば、同じ出力先のすべてに効く。
/// 2つ以上の文に違う指定があればエラー
fn merge_outputs(plan: &mut Plan, targets: &[(&str, PathBuf)], out_index: &[usize]) -> Result<()> {
    let mut merged: Vec<Option<OutputCols>> = vec![None; out_index.iter().max().map_or(0, |m| m + 1)];
    for (cols, &j) in plan.outputs.iter().zip(out_index) {
        match &mut merged[j] {
            slot @ None => *slot = Some(cols.clone()),
            Some(m) => match (&m.spec, &cols.spec) {
                (None, Some(_)) => *m = cols.clone(),
                (Some(a), Some(b)) if (&m.slots, &m.names) != (&cols.slots, &cols.names) => {
                    return Err(plan_err(format!(
                        "{}行目: OUTPUT{}: 列の指定（{b}）が {}行目の指定（{a}）と違います。同じ出力先の列は1通りです（keep= / drop= はどれか1つの OUTPUT に書けば、同じ出力先のすべての OUTPUT に効きます）",
                        cols.line, targets.get(j).map_or(String::new(), |t| format!(" {}", t.0)), m.line
                    )))
                }
                _ => {}
            },
        }
    }
    plan.outputs = merged.into_iter().map(|m| m.expect("出力先には OUTPUT 文が1つ以上ある")).collect();
    remap_outputs(&mut plan.stmts, out_index);
    Ok(())
}

fn remap_outputs(stmts: &mut [PStmt], out_index: &[usize]) {
    for stmt in stmts {
        match stmt {
            PStmt::Output { index, .. } => *index = out_index[*index],
            PStmt::If { then, else_, .. } => {
                remap_outputs(then, out_index);
                remap_outputs(else_, out_index);
            }
            PStmt::ForEach { body, .. } | PStmt::Iterate { body, .. } => remap_outputs(body, out_index),
            _ => {}
        }
    }
}

/// PDV の指定した変数を行として溜め、バッチにまとめる
struct RowBuffer {
    slots: Vec<usize>,
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    rows: usize,
    /// 列ごと: 通すだけの列（読んだまま書き出す列）なら、読んだバッチの中の列の番号。
    /// その列は値に直さず、書き出す行の番号だけ覚えておいて、バッチの終わりに Arrow の列からまとめて写す
    pass: Vec<Option<usize>>,
    any_pass: bool,
    /// 今読んでいるバッチの中の、今の行の番号
    row: u32,
    /// 今のバッチで書き出す行の番号（OUTPUT のたびに足す）
    picks: Vec<u32>,
    /// 通すだけの列の、写し終えた分（列ごと。バッチごとに1つ）
    pieces: Vec<Vec<ArrayRef>>,
}

/// 文が書き換える変数と、文が読む変数（スロット）。vcall は、仮想データセットを使う文があるか
#[derive(Default)]
struct SlotUse {
    written: Vec<usize>,
    read: Vec<usize>,
    vcall: bool,
}

/// ベクトルの鍵が読む変数（探すベクトルと、rows= の式の中の変数）
fn near_use(near: &Option<Box<crate::compile::Near>>, u: &mut SlotUse) {
    if let Some(n) = near {
        u.read.push(n.slot);
        if let Some(rows) = &n.rows {
            rows.slots(&mut u.read);
        }
    }
}

fn slot_use(stmts: &[PStmt], u: &mut SlotUse) {
    for stmt in stmts {
        match stmt {
            PStmt::Lookup { key_slots, var_slots, flag_slot, vcall, overwrite, near, .. } => {
                u.read.extend(key_slots);
                near_use(near, u);
                u.written.extend(var_slots);
                u.written.extend(flag_slot);
                u.vcall |= vcall.is_some();
                if let Some(ow) = overwrite {
                    u.read.extend(ow.columns.iter().map(|(s, _)| *s).chain(ow.keys.iter().map(|(s, _)| *s)));
                }
            }
            PStmt::Output { .. } | PStmt::GroupBy { .. } => {}
            PStmt::Assign { slot, expr, .. } => {
                u.written.push(*slot);
                expr.slots(&mut u.read);
            }
            PStmt::AddAssign { slot, expr, .. } => {
                u.written.push(*slot);
                u.read.push(*slot);
                expr.slots(&mut u.read);
            }
            PStmt::If { cond, then, else_, .. } => {
                cond.slots(&mut u.read);
                slot_use(then, u);
                slot_use(else_, u);
            }
            PStmt::Iterate { slot, source, body, .. } => {
                u.written.push(*slot);
                match source {
                    PIter::Range(a, b) => {
                        a.slots(&mut u.read);
                        b.slots(&mut u.read);
                    }
                    PIter::List { values, .. } => values.iter().for_each(|v| v.slots(&mut u.read)),
                }
                slot_use(body, u);
            }
            PStmt::ForEach { key_slots, var_slots, flag_slot, vcall, overwrite, near, body, .. } => {
                u.read.extend(key_slots);
                near_use(near, u);
                u.written.extend(var_slots);
                u.written.extend(flag_slot);
                u.vcall |= vcall.is_some();
                if let Some(ow) = overwrite {
                    u.read.extend(ow.columns.iter().map(|(s, _)| *s).chain(ow.keys.iter().map(|(s, _)| *s)));
                }
                slot_use(body, u);
            }
            PStmt::Recall { key_slots, var_slots, flag_slot, .. } => {
                u.read.extend(key_slots);
                u.written.extend(var_slots);
                u.written.extend(flag_slot);
            }
        }
    }
}

/// 通すだけにできる入力の列（読んだバッチの中の列の番号ごと）と、PDV に入れなくてよい列。
/// 通すだけにできる = 文が書き換えず、値に直して戻しても中身が変わらない型の列。
/// PDV に入れなくてよい = そのうえ、文も集計も RECALL も読まない列（デバッガは全部の変数を見せるので、使うときは入れる）
fn pass_columns(shared: &Shared) -> (Vec<bool>, Vec<bool>) {
    let plan = &shared.plan;
    let n = plan.input_slots.len();
    // デバッガは止まっている所で変数を書き換えられるので、通すだけにしない（書き換えた値を書き出す）
    if plan.input_vcall.is_some() || !shared.pass_through || shared.debug.is_some() {
        return (vec![false; n], vec![false; n]);
    }
    let mut u = SlotUse::default();
    slot_use(&plan.stmts, &mut u);
    for g in &plan.groups {
        u.read.extend(&g.key_slots);
        u.read.extend(g.aggs.iter().map(|a| a.slot));
    }
    for r in &plan.recalls {
        u.read.extend(&r.key_slots);
        u.read.extend(&r.var_slots);
    }
    let pass: Vec<bool> = plan
        .input_slots
        .iter()
        .map(|s| {
            let var = &plan.vars[*s];
            let same = match var.kind {
                Kind::Int | Kind::Float | Kind::Str | Kind::Bool | Kind::Vector(_) => true,
                Kind::Date => var.data_type == DataType::Date32,
                Kind::Timestamp | Kind::Other(_) => false,
            };
            same && !u.written.contains(s)
        })
        .collect();
    let all_read = u.vcall || shared.debug.is_some();
    let skip = (0..n).map(|i| pass[i] && !all_read && !u.read.contains(&plan.input_slots[i])).collect();
    (pass, skip)
}

impl RowBuffer {
    fn new(plan: &Plan, slots: Vec<usize>) -> Self {
        let schema = Arc::new(plan.schema_of(&slots));
        let builders = slots
            .iter()
            .map(|&s| ColumnBuilder::new(&plan.vars[s].name, &plan.vars[s].kind, plan.vars[s].data_type.clone()))
            .collect();
        let n = slots.len();
        Self { slots, schema, builders, rows: 0, pass: vec![None; n], any_pass: false, row: 0, picks: Vec::new(), pieces: vec![Vec::new(); n] }
    }

    /// 通すだけにできる列（pass[読んだバッチの中の列の番号]）を、値に直さずに写すようにする
    fn pass_through(&mut self, plan: &Plan, pass: &[bool]) {
        self.pass = self.slots.iter().map(|s| plan.input_slots.iter().position(|i| i == s).filter(|&i| pass[i])).collect();
        self.any_pass = self.pass.iter().any(Option::is_some);
    }

    /// 読んだバッチの行を全部処理し終えた: 通すだけの列を、書き出す行の分だけ Arrow の列から写す
    fn end_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.picks.is_empty() {
            return Ok(());
        }
        let picks = UInt32Array::from(std::mem::take(&mut self.picks));
        for (col, from) in self.pass.iter().enumerate() {
            let Some(from) = from else { continue };
            let mut array = take(batch.column(*from), &picks, None)?;
            let to = self.schema.field(col).data_type();
            if array.data_type() != to {
                array = cast_with_options(&array, to, &CastOptions { safe: false, ..CastOptions::default() })?;
            }
            self.pieces[col].push(array);
        }
        Ok(())
    }

    /// OUTPUT の列（書き出すときの列名を付ける）
    fn for_output(plan: &Plan, cols: &OutputCols) -> Self {
        let mut buffer = Self::new(plan, cols.slots.clone());
        let fields: Vec<_> = buffer.schema.fields().iter().zip(&cols.names).map(|(f, n)| f.as_ref().clone().with_name(n)).collect();
        buffer.schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));
        buffer
    }

    fn append(&mut self, pdv: &[Value]) -> Result<()> {
        if !self.any_pass {
            for (b, &s) in self.builders.iter_mut().zip(&self.slots) {
                b.append(&pdv[s])?;
            }
        } else {
            for ((b, &s), pass) in self.builders.iter_mut().zip(&self.slots).zip(&self.pass) {
                if pass.is_none() {
                    b.append(&pdv[s])?;
                }
            }
            self.picks.push(self.row);
        }
        self.rows += 1;
        Ok(())
    }

    /// 溜まった行をバッチとして取り出す（0行なら None）
    fn take_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.rows == 0 {
            return Ok(None);
        }
        debug_assert!(self.picks.is_empty(), "end_batch の後に取り出す");
        let mut columns = Vec::with_capacity(self.builders.len());
        for (col, b) in self.builders.iter_mut().enumerate() {
            columns.push(if self.pass[col].is_none() {
                b.finish()?
            } else {
                let pieces = std::mem::take(&mut self.pieces[col]);
                match pieces.as_slice() {
                    [one] => one.clone(),
                    many => concat(&many.iter().map(|a| a.as_ref()).collect::<Vec<_>>())?,
                }
            });
        }
        self.rows = 0;
        Ok(Some(RecordBatch::try_new(self.schema.clone(), columns)?))
    }
}

/// OUTPUT 1つ分の書き出し先（書き出し役が持つ。出力バッファはワーカーごとに持つ）
struct OutputSink<'a> {
    name: &'a str,
    /// keep= / drop= の指定（統計の表示用）
    spec: Option<String>,
    /// 書き出し先。OUTPUT _NULL_; なら None（行を数えるだけで、書き出さない）
    writer: Option<OutputWriter>,
    /// OUTPUT _NULL_; に来た行の数
    discarded: usize,
    /// 統計: Parquet への書き込み（列への変換・圧縮・書き出し）にかかった時間
    write_time: Duration,
    /// 進み具合（書いた行数を足す）
    progress: Option<Arc<crate::progress::Progress>>,
}

/// 参照データのハッシュテーブル（LOOKUP 用 / 内側 FOREACH 用）
enum Table {
    Lookup(LookupTable),
    Group(GroupTable),
    /// key= にベクトルの列がある LOOKUP / 内側 FOREACH（近い順に返す。リファレンス 19.5）
    Near(NearTable),
    /// 仮想データセット（その場で行を作るのでテーブルは無い）
    Virtual,
}

/// 読んだデータセットのスキーマに、ベクトルの出自（列のメタデータ。どのモデルで作ったか）を戻す。
/// DataFusion は、列のメタデータを読み飛ばす（ファイルごとに違うと、まとめて読めなくなるため）。
/// そこで、ベクトルの列があるときだけ、ファイルの目録から読み直す。読めなければ、出自は「分からない」のまま
async fn with_origins(ctx: &SessionContext, libs: &Libraries, name: &str, schema: Schema) -> Schema {
    use crate::value::Origin;
    if !schema.fields().iter().any(|f| matches!(Kind::of(f.data_type()), Kind::Vector(_))) {
        return schema;
    }
    let stored: Option<Schema> = if let Some((s3, member)) = libs.remote(name) {
        // S3: 1つのファイルなので、メタデータを残して読んでも、ぶつからない（読むのは目録だけ）
        ctx.read_parquet(s3.url(member), ParquetReadOptions::default().skip_metadata(false)).await.ok().map(|df| df.schema().as_arrow().clone())
    } else {
        libs.resolve(name).ok().filter(|path| path.is_file()).and_then(|path| {
            use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
            let reader = SerializedFileReader::new(crate::append::Readable::open(&path).ok()?).ok()?;
            let meta = reader.metadata().file_metadata();
            datafusion::parquet::arrow::parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata()).ok()
        })
    };
    let Some(stored) = stored else { return schema };
    let fields: Vec<datafusion::arrow::datatypes::Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let field = f.as_ref().clone();
            match stored.field_with_name(f.name()).ok().and_then(Origin::of_field) {
                Some(origin) if matches!(Kind::of(f.data_type()), Kind::Vector(_)) => origin.apply(field),
                _ => field,
            }
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// 開いたデータセット（STREAM の入力・参照データ）
enum Source {
    /// Parquet のデータセットとそのスキーマ
    Parquet(Box<DataFrame>, Schema),
    /// 仮想データセット（組み込み・ユーザー定義）
    Virtual(VSource),
}

impl Source {
    /// コンパイルに渡す種類と列
    fn schema(&self) -> SourceSchema<'_> {
        match self {
            Source::Parquet(_, schema) => SourceSchema::Parquet(schema),
            Source::Virtual(ds) => SourceSchema::Virtual(ds.clone()),
        }
    }
}

/// データセットを開く。仮想データセット（sys.*）はファイルを開かない
async fn open_source(ctx: &SessionContext, libs: &Libraries, name: &str, opts: &RunOptions) -> Result<Source> {
    Ok(match resolve_sys(name)? {
        Some(ds) => Source::Virtual(VSource::Sys(SysSource::at_step_start(ds, &opts.args, libs)?)),
        None => {
            if let Member::Vds(path) = libs.resolve_input(name)? {
                // Web API（.ysgio の type = "api"）
                if let Some(def) = crate::api::load_def(&path)? {
                    return Ok(Source::Virtual(VSource::Api(Arc::new(crate::api::ApiVds::new(name, def)))));
                }
                // 文の埋め込み（.ysgio の EMBEDDING）: モデルを読む（無ければ取得する）
                if let Some(def) = crate::embed::load_def(&path)? {
                    let log = |m: &str| match &opts.live_log {
                        Some(log) => log(m),
                        None => eprintln!("{m}"),
                    };
                    let embed = crate::embed::open(name, &path, &def, &log).await?;
                    return Ok(Source::Virtual(VSource::Embed(Arc::new(embed))));
                }
                // ユーザ仮想データセット（リファレンス 18章）: 定義を読んでコンパイルする
                let (_, plan) = crate::vds::load(&path)?;
                let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                return Ok(Source::Virtual(VSource::User(Arc::new(UserVds { name: name.to_string(), file, plan }))));
            }
            let df = read_dataset(ctx, libs, name).await?;
            let schema = with_origins(ctx, libs, name, df.schema().as_arrow().clone()).await;
            Source::Parquet(Box::new(df), schema)
        }
    })
}

/// 入力の列を上書きする LOOKUP / 内側 FOREACH を、文を前順にたどった順に集める（統計表示用）
fn collect_overwrites<'a>(stmts: &'a [PStmt], out: &mut Vec<(usize, &'a Overwrite)>) {
    for stmt in stmts {
        match stmt {
            PStmt::Lookup { index, overwrite: Some(ow), .. } => out.push((*index, ow)),
            PStmt::ForEach { index, overwrite, body, .. } => {
                if let Some(ow) = overwrite {
                    out.push((*index, ow));
                }
                collect_overwrites(body, out);
            }
            PStmt::If { then, else_, .. } => {
                collect_overwrites(then, out);
                collect_overwrites(else_, out);
            }
            PStmt::Iterate { body, .. } => collect_overwrites(body, out),
            _ => {}
        }
    }
}

/// 文の中に、内側の FOREACH（データセットの行を回すもの）があるか
fn has_inner_loop(stmts: &[PStmt]) -> bool {
    stmts.iter().any(|stmt| match stmt {
        PStmt::ForEach { .. } => true,
        // ベクトルの鍵の LOOKUP は、1行ごとに参照データの行を全部比べる
        PStmt::Lookup { near: Some(_), .. } => true,
        PStmt::If { then, else_, .. } => has_inner_loop(then) || has_inner_loop(else_),
        PStmt::Iterate { body, .. } => has_inner_loop(body),
        _ => false,
    })
}

/// 仮想データセットを使う LOOKUP / 内側 FOREACH を、文を前順にたどった順に集める（統計表示用）。
/// 値は (参照データの番号, 呼び出し)
fn collect_vcalls<'a>(stmts: &'a [PStmt], out: &mut Vec<(usize, &'a VCall)>) {
    for stmt in stmts {
        match stmt {
            PStmt::Lookup { index, vcall: Some(vc), .. } => out.push((*index, vc)),
            PStmt::ForEach { index, vcall, body, .. } => {
                if let Some(vc) = vcall {
                    out.push((*index, vc));
                }
                collect_vcalls(body, out);
            }
            PStmt::If { then, else_, .. } => {
                collect_vcalls(then, out);
                collect_vcalls(else_, out);
            }
            PStmt::Iterate { body, .. } => collect_vcalls(body, out),
            _ => {}
        }
    }
}


/// 参照データを使う文（LOOKUP / 内側 FOREACH）の指定を、文を前順にたどった順に並べる。
/// 2つ目の値は内側 FOREACH なら true。compile の番号付けと同じ順。
/// 大文字小文字だけ違う列のあるデータセットを読んだことを、パンドラの箱に入れる（spec §3.2）
fn note_cases(notes: &[CaseNote], pandora: &mut Pandora) {
    for n in notes {
        pandora.add(n.line, &n.stmt, crate::compile::CASE_NOTE, || n.detail.clone());
    }
}

fn source_specs(program: &Program) -> Vec<(&Lookup, bool)> {
    all_stmts(program)
        .into_iter()
        .filter_map(|s| match s {
            Stmt::Lookup(l) => Some((l, false)),
            Stmt::ForEach(f) => Some((&f.spec, true)),
            _ => None,
        })
        .collect()
}

/// where= をどう処理したかの統計（spec §7: 学習・チューニング支援）
fn where_stat(line: usize, label: &str, pushed: Option<&DfExpr>, residual: bool, where_: Option<&crate::parser::Expr>) -> Stat {
    let pushed = pushed.map_or("なし".to_string(), crate::pushdown::shown);
    let mut sets = Vec::new();
    if let Some(w) = where_ {
        crate::compile::bind_sets(w, &mut sets);
    }
    let sets: Vec<String> = sets.iter().map(|s| format!("@{} の {} 個の値は、ハッシュテーブルで引きます", s.name, s.len())).collect();
    let residual = match (residual, sets.is_empty()) {
        (false, _) => "なし".to_string(),
        (true, true) => "あり".to_string(),
        (true, false) => format!("あり（{}）", sets.join("。")),
    };
    Stat::new(line, label, format!("{label} の where=: DataFusion に渡した条件: {pushed} ／ エンジン内で評価する条件: {residual}"))
}

/// データセットのファイルの大きさ（仮想データセットや、調べられないものは None）
fn file_size(libs: &Libraries, name: &str) -> Option<u64> {
    if let Some((s3, member)) = libs.remote(name) {
        return s3.size_of(member);
    }
    Some(std::fs::metadata(libs.input_path(name).ok()??).ok()?.len())
}

/// 参照データをディスクの索引にしたときの統計（spec §6）
fn disk_stat(line: usize, label: &str, runs: usize, by_count: bool, budget: &crate::memory::Budget) -> Stat {
    let why = if by_count { "キーまたは行が 42 億件を超えたため".to_string() } else { format!("メモリの予算を超えたため（{}）", budget.note()) };
    Stat::new(line, label, format!("{label}: {why}、参照データを並べ替えてディスクに置き（中間ファイル {runs} 個）、そこから引きます")).count("中間ファイル", runs as u64, "個")
}

/// PDV からキーの値を取り出す（NULL を含むなら None: どの行ともヒットさせない）。
/// キーが1列なら PDV の値をそのまま参照する（コピーもメモリ確保もしない）。
fn key_of<'a>(pdv: &'a [Value], key_slots: &[usize]) -> Option<Cow<'a, [Value]>> {
    let key: Cow<[Value]> = match key_slots {
        [s] => Cow::Borrowed(std::slice::from_ref(&pdv[*s])),
        _ => Cow::Owned(key_slots.iter().map(|&s| pdv[s].clone()).collect()),
    };
    (!key.iter().any(Value::is_null)).then_some(key)
}

/// OUTPUT の行き先
enum Outputs<'a> {
    /// スクリプトの OUTPUT ...（ワーカーの出力バッファに溜める）
    Buffers(&'a mut [RowBuffer]),
    /// .vds の本体の OUTPUT;（slots の値を1行として rows に集める）
    Collect { slots: &'a [usize], rows: &'a mut Vec<Vec<Value>> },
}

/// ユーザ仮想データセット（.vds）の本体を、増分（_STEP_）1つについて実行し、OUTPUT; の行を rows に集める（リファレンス 18章）。
/// 本体の PDV は呼ばれるごとに NULL に戻し、引数と _STEP_ の値を入れる。
/// 本体の中の仮想データセットの統計は捨て、パンドラの箱は呼び出し側と共有する。
/// エラーには定義ファイルの名前と、その時の引数・増分の値を付ける。
pub(crate) fn run_vds_body(
    u: &UserVds,
    args: &[Value],
    step: i64,
    limit: usize,
    pandora: &mut Pandora,
    rows: &mut Vec<Vec<Value>>,
) -> Result<()> {
    let plan = &u.plan;
    let mut pdv = vec![Value::Null; plan.vars.len()];
    for (c, a) in plan.columns.iter().zip(args) {
        pdv[c.slot] = a.clone();
    }
    pdv[plan.step_slot] = Value::Int(step);
    // 本体の中で呼べるのは組み込みだけなので、キャッシュは使わない
    let mut vds = VdsRun {
            row_done: false,
        limit,
        stats: vec![VStats::default(); plan.sources.len()],
        pandora: Pandora::default(),
        recall: RecallRun::default(),
        reads: (0..plan.sources.len()).map(|_| ReadCache::default()).collect(),
        cache: VdsCache::new(0),
        debug: None,
        pre: Vec::new(),
        pre_row: 0,
    };
    let slots: Vec<usize> = plan.columns.iter().map(|c| c.slot).collect();
    let result = run_stmts(&plan.stmts, &mut pdv, &[], &mut Outputs::Collect { slots: &slots, rows }, &mut [], &mut vds);
    // 本体の中の出来事は、行番号が .vds の中の行なので、ファイル名を付ける
    pandora.merge_prefixed(vds.pandora, &u.file);
    result.map_err(|e| {
        let values = plan.columns[..plan.n_keys]
            .iter()
            .map(|c| format!("{} = {}", c.name, show_value(&pdv[c.slot])))
            .chain([format!("{} = {step}", crate::parser::STEP_VAR)])
            .collect::<Vec<_>>()
            .join(", ");
        plan_err(format!("{}: {}（{values}）", u.file, e.message()))
    })
}

/// LOOKUP / 内側 FOREACH が外周の入力の列を上書きするとき: 見つかれば回数を数え（統計）、
/// 見つからずに入力の値を NULL にするなら箱に入れる（NULL のままなら何も失われないので入れない）
fn note_overwrite(ow: &Overwrite, hit: bool, pdv: &[Value], stats: &mut VStats, pandora: &mut Pandora) {
    if hit {
        stats.overwritten += 1;
        return;
    }
    for (slot, what) in &ow.columns {
        if !pdv[*slot].is_null() {
            pandora.add(ow.line, &ow.label, what, || {
                ow.keys.iter().map(|(s, name)| format!("{name} = {}", show_value(&pdv[*s]))).collect::<Vec<_>>().join(", ")
            });
        }
    }
}

/// 1行分の PDV に対して文の並びを実行する（IF・内側 FOREACH の中は再帰的に実行する）
fn run_stmts(
    stmts: &[PStmt],
    pdv: &mut [Value],
    tables: &[Table],
    outputs: &mut Outputs<'_>,
    groups: &mut [AggTable],
    vds: &mut VdsRun,
) -> Result<()> {
    for stmt in stmts {
        // UPDATE・DELETE を通った行は、そこで終わり（繰り返しの中でも、残りは何もしない）
        if vds.row_done {
            return Ok(());
        }
        if let Some(d) = &vds.debug {
            let recall = &mut vds.recall;
            let reads = &mut vds.reads;
            d.before(stmt, pdv, &mut |t, filter, pdv| inspect_table(t, filter, pdv, tables, groups, recall, reads))?;
        }
        match stmt {
            PStmt::Lookup { index, key_slots, var_slots, flag_slot, vcall, overwrite, near, .. } => {
                // 仮想データセットはその場で行を作り、where= に合う先頭の1件を取る（リファレンス 17章）
                let generated: Option<Vec<Value>>;
                let found: Option<std::borrow::Cow<[Value]>>;
                let hit = match (vcall, near) {
                    (Some(vc), _) => {
                        generated = vc.first(pdv, vds.limit, &mut vds.cache, &mut vds.stats[*index], &mut vds.pandora)?;
                        take_notes(&mut vds.pandora, vc.line, &vc.label);
                        generated.as_deref()
                    }
                    // ベクトルの鍵: 等しさの鍵で絞った中の、いちばん近い1行（リファレンス 19.5）
                    (None, Some(n)) => {
                        let Table::Near(table) = &tables[*index] else {
                            unreachable!("ベクトルの鍵の LOOKUP には、近い順に返すテーブルがある")
                        };
                        let stats = &mut vds.stats[*index];
                        stats.lookups += 1;
                        generated = match (key_of(pdv, key_slots), &pdv[n.slot]) {
                            (Some(key), Value::Vector(q)) => match vds.pre.get(*index).and_then(Option::as_ref) {
                                Some(pre) => pre[vds.pre_row].first().map(|&x| table.hit(x).into_row(n.cosine)),
                                None => table.nearest(&key, q, 1, &mut vds.reads[*index])?.pop().map(|h| h.into_row(n.cosine)),
                            },
                            _ => {
                                stats.null_keys += 1;
                                None
                            }
                        };
                        stats.missed += generated.is_none() as u64;
                        generated.as_deref()
                    }
                    (None, None) => {
                        let Table::Lookup(table) = &tables[*index] else {
                            unreachable!("LOOKUP の番号には LOOKUP 用のテーブルがある")
                        };
                        let stats = &mut vds.stats[*index];
                        stats.lookups += 1;
                        found = match key_of(pdv, key_slots) {
                            Some(key) => table.get(&key, &mut vds.reads[*index])?,
                            None => {
                                stats.null_keys += 1;
                                None
                            }
                        };
                        stats.missed += found.is_none() as u64;
                        found.as_deref()
                    }
                };
                if let Some(ow) = overwrite {
                    note_overwrite(ow, hit.is_some(), pdv, &mut vds.stats[*index], &mut vds.pandora);
                }
                match hit {
                    Some(values) => {
                        for (&s, v) in var_slots.iter().zip(values) {
                            pdv[s] = v.clone();
                        }
                    }
                    None => {
                        for &s in var_slots {
                            pdv[s] = Value::Null;
                        }
                    }
                }
                if let Some(f) = flag_slot {
                    pdv[*f] = Value::Int(hit.is_some() as i64);
                }
            }
            PStmt::Output { index, line, end_row } => match outputs {
                Outputs::Buffers(buffers) => {
                    buffers[*index].append(pdv).map_err(|e| at_line(*line, e))?;
                    take_notes(&mut vds.pandora, *line, "OUTPUT");
                    // UPDATE・DELETE: この行は、ここで終わり
                    if *end_row {
                        vds.row_done = true;
                        return Ok(());
                    }
                }
                // .vds の本体の OUTPUT;: 結果の列の値を1行として集める（リファレンス 18章）
                Outputs::Collect { slots, rows } => rows.push(slots.iter().map(|&s| pdv[s].clone()).collect()),
            },
            PStmt::Assign { slot, expr, to_float, line } => {
                let v = expr.eval(pdv).map_err(|e| at_line(*line, e))?;
                take_notes(&mut vds.pandora, *line, "代入");
                pdv[*slot] = match v {
                    Value::Int(i) if *to_float => Value::Float(i as f64),
                    v => v,
                };
            }
            PStmt::AddAssign { slot, expr, target_float, line } => {
                let add = expr.eval(pdv).map_err(|e| at_line(*line, e))?;
                take_notes(&mut vds.pandora, *line, "加算");
                pdv[*slot] = sum_add(&pdv[*slot], &add, *target_float).map_err(|e| at_line(*line, e))?;
            }
            PStmt::If { cond, then, else_, line } => {
                // 条件が NULL の場合は偽（spec §3.2）なので ELSE 側を実行する
                let c = truthy(&cond.eval(pdv)?);
                take_notes(&mut vds.pandora, *line, "IF");
                if c {
                    run_stmts(then, pdv, tables, outputs, groups, vds)?;
                } else {
                    run_stmts(else_, pdv, tables, outputs, groups, vds)?;
                }
            }
            PStmt::Iterate { slot, source, body, line, var } => {
                // 値の並びは繰り返しの開始時に1回だけ計算する（リファレンス 23.1）
                match source {
                    PIter::Range(from, to) => {
                        let (from, to) = (from.eval(pdv)?, to.eval(pdv)?);
                        take_notes(&mut vds.pandora, *line, &format!("FOREACH {var} in"));
                        // 端が NULL なら0回（パンドラの箱に入れる）
                        let (lo, hi, is_date) = match (&from, &to) {
                            (Value::Int(a), Value::Int(b)) => (*a, *b, false),
                            (Value::Date(a), Value::Date(b)) => (*a as i64, *b as i64, true),
                            _ => {
                                vds.pandora.add(*line, &format!("FOREACH {var} in"), "範囲の端の値が NULL のため、0回としました", || {
                                    format!("{} .. {}", show_value(&from), show_value(&to))
                                });
                                continue;
                            }
                        };
                        let count = (hi as i128 - lo as i128 + 1).max(0);
                        if count > vds.limit as i128 {
                            return Err(plan_err(format!(
                                "{line}行目: FOREACH {var} in: 繰り返しの回数（{count} 回）が上限（{} 回）を超えました。範囲を確認してください（上限は起動引数 --vds-row-limit=回数 で変えられます）",
                                vds.limit
                            )));
                        }
                        for n in lo..=hi {
                            pdv[*slot] = if is_date { Value::Date(n as i32) } else { Value::Int(n) };
                            run_stmts(body, pdv, tables, outputs, groups, vds)?;
                        }
                    }
                    PIter::List { values, to_float } => {
                        let values = values.iter().map(|v| v.eval(pdv)).collect::<Result<Vec<_>>>()?;
                        take_notes(&mut vds.pandora, *line, &format!("FOREACH {var} in"));
                        for v in values {
                            pdv[*slot] = match v {
                                Value::Int(i) if *to_float => Value::Float(i as f64),
                                other => other,
                            };
                            run_stmts(body, pdv, tables, outputs, groups, vds)?;
                        }
                    }
                }
            }
            PStmt::ForEach { index, key_slots, var_slots, flag_slot, vcall, overwrite, near, body, .. } => {
                // 見つかったか（in= と上書きの確認はループの前に決める。spec §3.2）
                let begin = |hit: bool, pdv: &mut [Value], vds: &mut VdsRun| {
                    if let Some(ow) = overwrite {
                        note_overwrite(ow, hit, pdv, &mut vds.stats[*index], &mut vds.pandora);
                    }
                    if let Some(f) = flag_slot {
                        pdv[*f] = Value::Int(hit as i64);
                    }
                    if !hit {
                        // 0件なら本体を実行せず、keep= は NULL
                        for &s in var_slots {
                            pdv[s] = Value::Null;
                        }
                    }
                };
                // レコードごとに keep= を入れて本体を実行する。
                // ループ後の keep= は最後のレコードの値のまま（1行の中では値が残る）
                match (vcall, near) {
                    (Some(vc), _) => {
                        // 仮想データセットは1行ずつ作って本体に渡す（spec §3A.2）。見つかったかを知るため、先頭の1行は先に作る
                        let mut rows = vc.start(pdv, &mut vds.pandora)?;
                        let mut next = rows.next(vds.limit, &mut vds.cache, &mut vds.pandora)?;
                        take_notes(&mut vds.pandora, vc.line, &vc.label);
                        begin(next.is_some(), pdv, vds);
                        while let Some(values) = next {
                            for (&s, v) in var_slots.iter().zip(values) {
                                pdv[s] = v;
                            }
                            run_stmts(body, pdv, tables, outputs, groups, vds)?;
                            next = rows.next(vds.limit, &mut vds.cache, &mut vds.pandora)?;
                            take_notes(&mut vds.pandora, vc.line, &vc.label);
                        }
                        rows.finish(&mut vds.stats[*index]);
                    }
                    // ベクトルの鍵: 等しさの鍵で絞った中を、近い順に rows= 行まで回す（リファレンス 19.5）
                    (None, Some(n)) => {
                        let Table::Near(table) = &tables[*index] else {
                            unreachable!("ベクトルの鍵の FOREACH には、近い順に返すテーブルがある")
                        };
                        let limit = match &n.rows {
                            None => usize::MAX,
                            Some(e) => match e.eval(pdv)? {
                                Value::Int(i) => i.max(0) as usize,
                                _ => 0,
                            },
                        };
                        let records = match (key_of(pdv, key_slots), &pdv[n.slot]) {
                            (Some(key), Value::Vector(q)) => match vds.pre.get(*index).and_then(Option::as_ref) {
                                Some(pre) => pre[vds.pre_row].iter().map(|&x| table.hit(x)).collect(),
                                None => table.nearest(&key, q, limit, &mut vds.reads[*index])?,
                            },
                            _ => Vec::new(),
                        };
                        begin(!records.is_empty(), pdv, vds);
                        for hit in records {
                            for (&s, v) in var_slots.iter().zip(hit.into_row(n.cosine)) {
                                pdv[s] = v;
                            }
                            run_stmts(body, pdv, tables, outputs, groups, vds)?;
                        }
                    }
                    (None, None) => {
                        let Table::Group(table) = &tables[*index] else {
                            unreachable!("内側 FOREACH の番号には内側 FOREACH 用のテーブルがある")
                        };
                        let records = match key_of(pdv, key_slots) {
                            Some(key) => table.get(&key, &mut vds.reads[*index])?,
                            None => Vec::new(),
                        };
                        begin(!records.is_empty(), pdv, vds);
                        for values in records {
                            for (&s, v) in var_slots.iter().zip(values.iter()) {
                                pdv[s] = v.clone();
                            }
                            run_stmts(body, pdv, tables, outputs, groups, vds)?;
                        }
                    }
                }
            }
            PStmt::Recall { index, key_slots, var_slots, flag_slot, .. } => {
                // キーで表を引いて keep= に入れる。行の終わりに、このキーに覚え直す（spec §3.8）
                let key: Vec<Value> = key_slots.iter().map(|&s| pdv[s].clone()).collect();
                let hit = vds.recall.tables[*index].get(&key)?;
                let found = hit.is_some();
                match hit {
                    Some(values) => {
                        for (&s, v) in var_slots.iter().zip(values.iter()) {
                            pdv[s] = v.clone();
                        }
                    }
                    None => {
                        for &s in var_slots {
                            pdv[s] = Value::Null;
                        }
                    }
                }
                if let Some(f) = flag_slot {
                    pdv[*f] = Value::Int(found as i64);
                }
                vds.recall.pending[*index] = Some(key);
            }
            PStmt::GroupBy { index, line } => {
                groups[*index].add(pdv).map_err(|e| at_line(*line, e))?;
            }
        }
    }
    Ok(())
}

/// デバッガで中身を見られる表の一覧（文の行の順）
fn table_infos(plan: &Plan, specs: &[(&Lookup, bool)], tables: &[Table], group_names: &[&str]) -> Vec<TableInfo> {
    let names = |slots: &[usize]| slots.iter().map(|&s| plan.vars[s].name.clone()).collect::<Vec<_>>();
    let mut out = Vec::new();
    collect_refs(&plan.stmts, &mut |index, key_slots| {
        let (spec, is_group) = specs[index];
        // ベクトルの鍵の表は、等しさの鍵 → 行（keep= から cosine を除いたもの）の形で見せる
        let near = match &tables[index] {
            Table::Near(n) => Some(n),
            _ => None,
        };
        let source = match &tables[index] {
            Table::Lookup(_) => TableSource::Lookup(index),
            Table::Group(_) | Table::Near(_) => TableSource::ForEach(index),
            Table::Virtual => return, // その場で行を作るので、表は無い
        };
        // 変数の並びの繰り返し（FOREACH v in (of ...)）では、同じ文が並ぶ
        if out.iter().any(|t: &TableInfo| t.source == source) {
            return;
        }
        out.push(TableInfo {
            source,
            line: spec.line,
            label: format!("{} {}", if is_group { "FOREACH" } else { "LOOKUP" }, spec.dataset),
            keys: near.map_or(spec, |n| &n.spec).key.iter().map(|k| k.column.clone()).collect(),
            key_vars: names(key_slots),
            key_slots: key_slots.to_vec(),
            values: near.map_or_else(|| spec.var.clone(), |n| n.columns()),
            filtered: spec.where_.is_some(),
        });
    });
    for (i, r) in plan.recalls.iter().enumerate() {
        out.push(TableInfo {
            source: TableSource::Recall(i),
            line: r.line,
            label: format!("RECALL {}", names(&r.var_slots).join(" ")),
            keys: names(&r.key_slots),
            key_vars: names(&r.key_slots),
            key_slots: r.key_slots.clone(),
            values: names(&r.var_slots),
            filtered: false,
        });
    }
    for (i, (g, name)) in plan.groups.iter().zip(group_names).enumerate() {
        out.push(TableInfo {
            source: TableSource::GroupBy(i),
            line: g.line,
            label: format!("GROUPBY {name}"),
            keys: names(&g.key_slots),
            key_vars: names(&g.key_slots),
            key_slots: g.key_slots.clone(),
            values: g.aggs.iter().map(|a| a.name.clone()).collect(),
            filtered: false,
        });
    }
    out.sort_by_key(|t| t.line);
    out
}

/// LOOKUP・内側 FOREACH の番号と key= のスロット
fn collect_refs(stmts: &[PStmt], f: &mut dyn FnMut(usize, &[usize])) {
    for s in stmts {
        match s {
            PStmt::Lookup { index, key_slots, .. } => f(*index, key_slots),
            PStmt::ForEach { index, key_slots, body, .. } => {
                f(*index, key_slots);
                collect_refs(body, f);
            }
            PStmt::If { then, else_, .. } => {
                collect_refs(then, f);
                collect_refs(else_, f);
            }
            PStmt::Iterate { body, .. } => collect_refs(body, f),
            _ => {}
        }
    }
}

/// デバッガで止まっている間に、表の中身を見る（src/inspect.rs）
fn inspect_table(
    info: &TableInfo,
    filter: &str,
    pdv: &[Value],
    tables: &[Table],
    groups: &[AggTable],
    recall: &mut RecallRun,
    reads: &mut [ReadCache],
) -> Result<TableView> {
    let key: Vec<Value> = info.key_slots.iter().map(|&s| pdv[s].clone()).collect();
    let null = key.iter().any(Value::is_null);
    let one = |row: Option<Vec<Value>>| row.into_iter().collect::<Vec<_>>();
    match info.source {
        TableSource::Lookup(i) => {
            let Table::Lookup(t) = &tables[i] else { unreachable!("LOOKUP の番号には LOOKUP 用のテーブルがある") };
            let found = if null { None } else { t.get(&key, &mut reads[i])?.map(Cow::into_owned) };
            inspect::view(t.len(), &key, one(found), filter, |v| t.scan(v))
        }
        TableSource::ForEach(i) => {
            let t = match &tables[i] {
                Table::Group(t) => t,
                Table::Near(n) => &n.group,
                _ => unreachable!("内側 FOREACH の番号には内側 FOREACH 用のテーブルがある"),
            };
            let found = if null { Vec::new() } else { t.get(&key, &mut reads[i])?.into_iter().map(Cow::into_owned).collect() };
            inspect::view(t.len(), &key, found, filter, |v| t.scan(v))
        }
        TableSource::Recall(i) => {
            let t = &mut recall.tables[i];
            let found = one(t.peek(&key)?);
            let mut view = inspect::view(t.keys, &key, found, filter, |v| t.scan(v))?;
            if t.spills > 0 {
                view.notes.insert(0, "予算を超えた分はディスクに書き出しました。下の一覧は、その後にメモリにあるものだけです（「今の値で引くと」は、ディスクの分も調べます）".into());
            }
            Ok(view)
        }
        TableSource::GroupBy(i) => {
            let t = &groups[i];
            let mut view = inspect::view(t.len(), &key, one(t.peek(&key)), filter, |v| t.scan(v))?;
            if t.spills > 0 {
                view.notes.insert(0, "予算を超えた分は途中の集計をディスクに書き出しました。ここに出るのは、その後に加わった分だけです（最後に合わせます）".into());
            }
            Ok(view)
        }
    }
}

/// 外周の入力1つ分（パーティション。spec §4）
enum PartInput {
    /// Parquet のファイル（DataFusion で読む）
    Parquet(Box<DataFrame>),
    /// 外周の仮想データセット（行はワーカーの中で1行ずつ作って流す。spec §6 の M-5）
    Virtual,
}

/// パーティション1つ（データセット名と入力）
/// parallel=rowgroup で、1つのファイルの Row Group を読むための共通の部品
#[derive(Clone)]
struct RowGroupScan {
    /// Row Group の数
    count: usize,
    /// where= の受け渡し・列の選択を済ませた、ファイル全体を1つのパーティションで読む DataFrame。
    /// 実行計画は Row Group ごとに作り直す（読み飛ばした数などの統計を Row Group ごとに数えるため）
    df: DataFrame,
    /// 更新分を重ねて読むファイル（src/update.rs）: df は、もうその Row Group だけを読む。中身は、読み飛ばした数の入れ物
    updated: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

struct Part {
    name: String,
    /// 並列の領域の番号（_PARALLEL_ID_。1 から。並列でなければ 1）
    region: i64,
    /// 外周の入力のデータセットの番号（input_names の番号。統計のまとめ用）
    dataset: usize,
    /// parallel=rowgroup のとき、読む Row Group（0 から）と、ファイルの共通の部品
    row_group: Option<(usize, RowGroupScan)>,
    input: PartInput,
}

/// 全ワーカーが読むだけのもの（ハッシュテーブルなど。spec §4.2）
struct Shared {
    plan: Plan,
    tables: Vec<Table>,
    vds_limit: usize,
    vds_cache_rows: usize,
    /// GROUPBY の表1つ（ワーカーごと）のスピルの設定（spec §6）
    group_spill: SpillConfig,
    /// RECALL の表の予算（ワーカーごと、RECALL ごと。spec §6 の M-7）
    recall_spill: SpillConfig,
    n_sources: usize,
    fe_line: usize,
    /// STREAM の where= の箱の文の説明
    where_label: String,
    /// 読み込みの出来事をパンドラの箱に書くときの文の説明（FOREACH データセット名）
    read_label: String,
    /// エラーの説明に、処理中のデータセット名を付ける（データセットの並びのとき）
    name_in_errors: bool,
    /// 同時に外周の入力を読むワーカーの数（先読みでためておける量を分けるため）
    readers: usize,
    /// どこかのワーカーでエラーが起きたら、ほかのワーカーも止める
    cancel: AtomicBool,
    /// RECALL の値を、次の読み込みに持ち越す（LIVE; で並列でないとき。spec §3.10）
    keep_recall: bool,
    /// 持ち越した RECALL の値（keep_recall のとき、ワーカーが終わるときに入れ、次のワーカーが始めるときに取る）
    recall_carry: Mutex<Option<RecallRun>>,
    /// デバッガと、RUN; の行と、中身を見られる表
    debug: Option<(Arc<Debugger>, usize, Arc<Vec<TableInfo>>)>,
    /// 通すだけの列を、値に直さずに写す（RunOptions::pass_through）
    pass_through: bool,
    /// ベクトルの鍵の文のうち、バッチの行をまとめて探すもの
    pre_near: Vec<PreNear>,
    /// 進み具合を数える置き場（エディタのフローの図）
    progress: Option<Arc<crate::progress::Progress>>,
    /// 行の処理を配るスレッドの数（1 なら配らない。spec の「速さの調べ直し」の案 C）。
    /// 行どうしが無関係なとき（RECALL が無い）だけ 2 以上にする
    row_threads: usize,
}

/// パーティション1つ分の結果
#[derive(Default)]
struct PartResult {
    /// 外周の入力のデータセットの番号
    dataset: usize,
    rows_read: usize,
    /// ファイルから実際に読んだバイト数
    bytes_read: u64,
    /// Row Group を、where= と Row Group の統計で読み飛ばした数（parallel=rowgroup のとき）
    pruned: usize,
    rows: usize,
    read_time: Duration,
    loop_time: Duration,
    /// 読み始めてから、最初の行のまとまりが届くまでの時間（1 回だけ測る。1 行も届かなければ None）
    first_response: Option<Duration>,
    pandora: Pandora,
    /// 外周の仮想データセットの統計（PartInput::Virtual のとき）
    input_vstats: Option<VStats>,
}

/// ワーカー1つ分の結果
struct WorkerResult {
    parts: Vec<(usize, PartResult)>,
    groups: Vec<AggTable>,
    /// 行の処理を配った先（Hand）ごとの、GROUPBY の途中の集計
    hand_groups: Vec<Vec<AggTable>>,
    vstats: Vec<VStats>,
    /// RECALL ごとのキーの数
    recall_keys: Vec<usize>,
    /// RECALL ごとの、ディスクへ書き出した回数
    recall_spills: Vec<usize>,
    /// RECALL ごとの、使ったメモリの見積もり
    recall_memory: Vec<usize>,
    /// RECALL ごとの、キーの数（42 億件）で書き出したことがあるか
    recall_by_count: Vec<bool>,
    /// RECALL のキーを並べたもの（conflict= のある RECALL だけ。ほかは None。実行後にぶつかりを調べる）
    recall_tables: Vec<Option<ConflictKeys>>,
}

/// ワーカーから書き出し役へ送るもの
enum Sent {
    /// OUTPUT の行（OUTPUT の番号、外周の入力のデータセットの番号、バッチ）
    Rows(usize, usize, RecordBatch),
}
type BatchSender = tokio::sync::mpsc::Sender<Sent>;

/// 書き出し役: ワーカーから送られた OUTPUT の行を書く
trait RowSink {
    fn rows(&mut self, output: usize, dataset: usize, batch: &RecordBatch) -> Result<()>;
}

/// ふだんの書き出し役: OUTPUT ごとに1つのファイルに書く（どのデータセットの行かは使わない）
impl RowSink for [OutputSink<'_>] {
    fn rows(&mut self, output: usize, _dataset: usize, batch: &RecordBatch) -> Result<()> {
        let started = Instant::now();
        let result = match &mut self[output].writer {
            Some(writer) => writer.write(batch),
            None => {
                self[output].discarded += batch.num_rows();
                Ok(())
            }
        };
        self[output].write_time += started.elapsed();
        if let (Ok(()), Some(p)) = (&result, &self[output].progress) {
            p.add_output(output, batch.num_rows());
        }
        result
    }
}
type PartQueue = Arc<Mutex<std::vec::IntoIter<(usize, Part)>>>;

/// 出力バッファのうち FLUSH_ROWS 行以上たまったもの（all なら全部）を、書き出し役に送る
async fn send_outputs(outputs: &mut [RowBuffer], tx: &BatchSender, all: bool, dataset: usize) -> Result<()> {
    for (i, buffer) in outputs.iter_mut().enumerate() {
        if buffer.rows < FLUSH_ROWS && !(all && buffer.rows > 0) {
            continue;
        }
        if let Some(batch) = buffer.take_batch()? {
            tx.send(Sent::Rows(i, dataset, batch)).await.map_err(|_| plan_err("出力の書き出しが止まりました".into()))?;
        }
    }
    Ok(())
}

/// エラーに、処理中のデータセット名を付ける
fn with_dataset(e: DataFusionError, name: &str) -> DataFusionError {
    let message = match e {
        DataFusionError::Execution(m) | DataFusionError::Plan(m) => m,
        other => other.to_string(),
    };
    DataFusionError::Execution(format!("{message}（データセット {name} の処理中）"))
}

/// ワーカー: パーティションを1つずつ取り出して処理する（spec §4.2）。
/// PDV・出力バッファ・GROUPBY の途中の集計・仮想データセットの統計はワーカーごとに持ち、
/// ハッシュテーブルは全ワーカーで共有する（読むだけ）
async fn run_worker(shared: Arc<Shared>, queue: PartQueue, tx: BatchSender) -> Result<WorkerResult> {
    let plan = &shared.plan;
    let mut outputs: Vec<RowBuffer> = plan.outputs.iter().map(|cols| RowBuffer::for_output(plan, cols)).collect();
    let (pass, skip) = pass_columns(&shared);
    outputs.iter_mut().for_each(|b| b.pass_through(plan, &pass));
    let mut groups: Vec<AggTable> = plan
        .groups
        .iter()
        .map(|g| {
            let key_kinds = g.key_slots.iter().map(|&s| plan.vars[s].kind.clone()).collect();
            AggTable::new(g.clone(), key_kinds, shared.group_spill.clone())
        })
        .collect();
    let mut vds = VdsRun {
            row_done: false,
        limit: shared.vds_limit,
        cache: VdsCache::new(shared.vds_cache_rows),
        stats: vec![VStats::default(); shared.n_sources],
        pandora: Pandora::default(),
        recall: shared.recall_carry.lock().expect("RECALL の持ち越し").take().unwrap_or_else(|| RecallRun::new(plan, &shared.recall_spill)),
        reads: (0..shared.n_sources).map(|_| ReadCache::default()).collect(),
        pre: Vec::new(),
        pre_row: 0,
        debug: shared.debug.as_ref().map(|(d, end_line, tables)| DebugRun { debugger: d.clone(), vars: plan.vars.clone(), end_line: *end_line, tables: tables.clone() }),
    };
    let mut pdv = vec![Value::Null; plan.vars.len()];
    let mut parts = Vec::new();
    // 行の処理を配る先（配るときだけ、最初のパーティションで作る。集計の途中を持つので、パーティションをまたいで使い続ける）
    let mut hands: Vec<Hand> = Vec::new();
    while !shared.cancel.load(AtomicOrdering::Relaxed) {
        let next = queue.lock().expect("パーティションの待ち行列").next();
        let Some((index, part)) = next else { break };
        let name = part.name.clone();
        match run_part(&shared, part, &mut pdv, &mut outputs, &mut groups, &mut vds, &tx, &skip, &mut hands).await {
            Ok(mut r) => {
                r.pandora = std::mem::take(&mut vds.pandora);
                parts.push((index, r));
            }
            Err(e) => {
                shared.cancel.store(true, AtomicOrdering::Relaxed);
                return Err(if shared.name_in_errors { with_dataset(e, &name) } else { e });
            }
        }
    }
    send_outputs(&mut outputs, &tx, true, 0).await?;
    let recall_keys = vds.recall.tables.iter().map(|t| t.keys).collect();
    let recall_spills = vds.recall.tables.iter().map(|t| t.spills).collect();
    let recall_memory = vds.recall.tables.iter().map(|t| t.peak).collect();
    let recall_by_count = vds.recall.tables.iter().map(|t| t.spilled_by_count).collect();
    let mut recall_tables = Vec::new();
    for (t, r) in vds.recall.tables.iter_mut().zip(&shared.plan.recalls) {
        recall_tables.push(if r.conflict.is_some() { Some(t.conflict_keys()?) } else { None });
    }
    if shared.keep_recall {
        *shared.recall_carry.lock().expect("RECALL の持ち越し") = Some(vds.recall);
    }
    let mut hand_groups = Vec::new();
    for hand in hands {
        for (s, other) in vds.stats.iter_mut().zip(&hand.vds.stats) {
            s.merge(other);
        }
        hand_groups.push(hand.groups);
    }
    Ok(WorkerResult { parts, groups, hand_groups, vstats: vds.stats, recall_keys, recall_spills, recall_memory, recall_by_count, recall_tables })
}

/// 行の処理を配る先1つ分の持ち物（PDV・出力バッファ・GROUPBY の途中の集計・仮想データセットなどの状態）。
/// 読んだバッチを1つ受け取るたびに、その行を処理して、OUTPUT の行をバッチにして返す
struct Hand {
    pdv: Vec<Value>,
    outputs: Vec<RowBuffer>,
    groups: Vec<AggTable>,
    vds: VdsRun,
    row_values: Vec<Value>,
    skip: Vec<bool>,
}

/// 配った先から戻ってくるもの（バッチ1つ分）
struct HandDone {
    /// バッチの通し番号（読んだ順。0 から）
    seq: usize,
    /// 処理した行の数と、OUTPUT の行（OUTPUT の番号, バッチ）
    result: Result<(usize, Vec<(usize, RecordBatch)>)>,
    /// このバッチで起きた出来事（番号順に合わせると、「最初の例」が1本で処理したときと同じになる）
    pandora: Pandora,
    rows_read: usize,
    time: Duration,
}

impl Hand {
    fn new(shared: &Shared) -> Self {
        let plan = &shared.plan;
        let mut outputs: Vec<RowBuffer> = plan.outputs.iter().map(|cols| RowBuffer::for_output(plan, cols)).collect();
        let (pass, skip) = pass_columns(shared);
        outputs.iter_mut().for_each(|b| b.pass_through(plan, &pass));
        let groups = plan
            .groups
            .iter()
            .map(|g| {
                let key_kinds = g.key_slots.iter().map(|&s| plan.vars[s].kind.clone()).collect();
                AggTable::new(g.clone(), key_kinds, shared.group_spill.clone())
            })
            .collect();
        let vds = VdsRun {
            row_done: false,
            limit: shared.vds_limit,
            cache: VdsCache::new(shared.vds_cache_rows),
            stats: vec![VStats::default(); shared.n_sources],
            pandora: Pandora::default(),
            recall: RecallRun::new(plan, &shared.recall_spill),
            reads: (0..shared.n_sources).map(|_| ReadCache::default()).collect(),
            debug: None,
                pre: Vec::new(),
            pre_row: 0,
        };
        Hand { pdv: vec![Value::Null; plan.vars.len()], outputs, groups, vds, row_values: vec![Value::Null; plan.read_columns.len()], skip }
    }

    /// バッチ1つ分の行を処理して、OUTPUT の行を取り出す
    fn run(&mut self, shared: &Shared, name: &str, start: &RowStart, batch: &RecordBatch) -> Result<(usize, Vec<(usize, RecordBatch)>)> {
        let rows = process_batch(shared, name, 0, start, batch, &mut self.row_values, &mut self.pdv, &mut self.outputs, &mut self.groups, &mut self.vds, &self.skip)?;
        let mut out = Vec::new();
        for (i, buffer) in self.outputs.iter_mut().enumerate() {
            if let Some(batch) = buffer.take_batch()? {
                out.push((i, batch));
            }
        }
        Ok((rows, out))
    }
}

/// 読んだバッチを、複数のスレッド（Hand）に配って処理する（spec の「速さの調べ直し」の案 C）。
/// 毎行 PDV を初期化するので、RECALL が無ければ行どうしは無関係で、どのスレッドで処理しても結果は同じ。
/// バッチに読んだ順の通し番号を付け、OUTPUT の行・パンドラの箱・エラーを番号順に合わせるので、
/// 出力の行の順番も、パンドラの箱の「最初の例」も、最初に出るエラーも、1本で処理したときと同じになる
/// （GROUPBY の実数の sum= / mean= の最後の桁だけは、足す順番が変わるので変わりうる）
#[allow(clippy::too_many_arguments)]
async fn run_batches_parallel(
    shared: &Arc<Shared>,
    name: &str,
    start: RowStart,
    mut stream: futures::stream::BoxStream<'static, Result<RecordBatch>>,
    hands: &mut Vec<Hand>,
    tx: &BatchSender,
    dataset: usize,
    pandora: &mut Pandora,
    r: &mut PartResult,
) -> Result<()> {
    let n = shared.row_threads;
    while hands.len() < n {
        hands.push(Hand::new(shared));
    }
    // 内側の FOREACH があるステップは、1行の処理が重いことがある（key= の無い FOREACH は、行ごとに参照データの全部を回す）。
    // 読んだバッチのままでは、行の少ない入力が1つか2つのバッチになって1〜2スレッドでしか動かないので、小さく切って配る
    if has_inner_loop(&shared.plan.stmts) {
        stream = stream
            .flat_map(move |batch| {
                futures::stream::iter(match batch {
                    Ok(batch) => {
                        let size = (batch.num_rows() / (n * 4)).max(16);
                        (0..batch.num_rows()).step_by(size).map(|at| Ok(batch.slice(at, size.min(batch.num_rows() - at)))).collect::<Vec<_>>()
                    }
                    Err(e) => vec![Err(e)],
                })
            })
            .boxed();
    }
    let internal = |what: &str| DataFusionError::Internal(format!("行の処理のスレッドが止まりました（{what}）"));
    let start = Arc::new(start);
    let name: Arc<str> = Arc::from(name);
    let (job_tx, job_rx) = tokio::sync::mpsc::channel::<(usize, RecordBatch)>(n * 2);
    let job_rx = Arc::new(Mutex::new(job_rx));
    let (done_tx, mut done_rx) = tokio::sync::mpsc::channel::<HandDone>(n * 2);
    let handles: Vec<_> = hands
        .drain(..)
        .map(|mut hand| {
            let (shared, name, start, job_rx, done_tx) = (shared.clone(), name.clone(), start.clone(), job_rx.clone(), done_tx.clone());
            tokio::task::spawn_blocking(move || {
                loop {
                    // 待ち行列は1つを皆で分け合う（手の空いたスレッドが次のバッチを取る）
                    let job = job_rx.lock().expect("バッチの待ち行列").blocking_recv();
                    let Some((seq, batch)) = job else { break };
                    let started = Instant::now();
                    let result = hand.run(&shared, &name, &start, &batch);
                    let done = HandDone { seq, result, pandora: std::mem::take(&mut hand.vds.pandora), rows_read: batch.num_rows(), time: started.elapsed() };
                    if done_tx.blocking_send(done).is_err() {
                        break;
                    }
                }
                hand
            })
        })
        .collect();
    drop(done_tx);

    // 同時に抱えるバッチの数（処理中・番号順を待っているものを合わせて）。1つのバッチが遅くても、後ろのバッチをため込まない
    let limit = n * 4;
    let (mut next_seq, mut forward_seq, mut in_flight) = (0usize, 0usize, 0usize);
    let mut waiting: std::collections::BTreeMap<usize, HandDone> = std::collections::BTreeMap::new();
    let mut stream_done = false;
    let mut error: Option<DataFusionError> = None;
    while !(stream_done && in_flight == 0) {
        if shared.cancel.load(AtomicOrdering::Relaxed) {
            stream_done = true;
            if in_flight == 0 {
                break;
            }
        }
        let wait_started = Instant::now();
        tokio::select! {
            batch = stream.next(), if !stream_done && in_flight < limit => {
                r.read_time += wait_started.elapsed();
                // 最初の行のまとまりが届いた（ここまでの read_time が、読み始めてからの待ち）
                if r.first_response.is_none() && matches!(batch, Some(Ok(_))) {
                    r.first_response = Some(r.read_time);
                }
                match batch {
                    None => stream_done = true,
                    // 読み込みのエラーも、番号順に並べる（それより前のバッチの出力とエラーを先に出す）
                    Some(Err(e)) => {
                        waiting.insert(next_seq, HandDone { seq: next_seq, result: Err(e), pandora: Pandora::default(), rows_read: 0, time: Duration::ZERO });
                        next_seq += 1;
                        in_flight += 1;
                        stream_done = true;
                    }
                    Some(Ok(batch)) => {
                        job_tx.send((next_seq, batch)).await.map_err(|_| internal("バッチを渡せません"))?;
                        next_seq += 1;
                        in_flight += 1;
                    }
                }
            }
            done = done_rx.recv(), if in_flight > waiting.len() => {
                let done = done.ok_or_else(|| internal("結果が届きません"))?;
                waiting.insert(done.seq, done);
            }
        }
        // 番号順に、OUTPUT の行を書き出し役へ送る
        while let Some(done) = waiting.remove(&forward_seq) {
            forward_seq += 1;
            in_flight -= 1;
            if error.is_some() {
                continue; // エラーより後ろのバッチは捨てる
            }
            pandora.merge(done.pandora);
            r.loop_time += done.time;
            match done.result {
                Ok((rows, out)) => {
                    r.rows += rows;
                    r.rows_read += done.rows_read;
                    for (output, batch) in out {
                        tx.send(Sent::Rows(output, dataset, batch)).await.map_err(|_| plan_err("出力の書き出しが止まりました".into()))?;
                    }
                }
                Err(e) => {
                    error = Some(e);
                    stream_done = true;
                    shared.cancel.store(true, AtomicOrdering::Relaxed);
                }
            }
        }
    }
    drop(job_tx);
    for handle in handles {
        hands.push(handle.await.map_err(|_| internal("終わりを待てません"))?);
    }
    match error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// 1行ごとの初期化: 入力の列以外を NULL に戻し、filename= の変数にデータセット名を、_PARALLEL_ID_ に領域の番号を入れる
/// （入力の列はすぐにその行の値で上書きするので、戻さない）。
/// データセット名と領域の番号はパーティションの中で変わらないので、NULL に戻さず、文で書き換えられたときだけ入れ直す
/// （毎行コピーすると、長いデータセット名では文字列の確保が毎行起きて目立つため）
struct RowStart {
    reset: Vec<usize>,
    fixed: Vec<(usize, Value)>,
}

impl RowStart {
    fn new(plan: &Plan, name: &str, region: i64) -> Self {
        let fixed: Vec<(usize, Value)> = plan
            .filename_slot
            .map(|slot| (slot, Value::Str(SmallStr::from(name))))
            .into_iter()
            .chain(plan.parallel_id_slot.map(|slot| (slot, Value::Int(region))))
            .collect();
        let reset = (0..plan.vars.len()).filter(|s| !plan.input_slots.contains(s) && !fixed.iter().any(|(f, _)| f == s)).collect();
        Self { reset, fixed }
    }

    #[inline]
    fn row(&self, pdv: &mut [Value]) {
        for &s in &self.reset {
            pdv[s] = Value::Null;
        }
        for (slot, v) in &self.fixed {
            if pdv[*slot] != *v {
                pdv[*slot] = v.clone();
            }
        }
    }
}

/// 読んだバッチ1つ分の行を、1行ずつ PDV に展開して文を実行する（処理した行の数を返す）。
/// 待ちの入らない関数にしてある（バッチごとに、別のスレッドで呼べるように。spec の「速さの調べ直し」の案 C）。
/// name はデータセット名、rows_before はこのパーティションでここまでに処理した行の数（どちらもデバッガの表示用）、
/// row_values は読み込んだ1行（read_columns の並び。where= の評価に使う）の置き場
#[allow(clippy::too_many_arguments)]
fn process_batch(
    shared: &Shared,
    name: &str,
    rows_before: usize,
    start: &RowStart,
    batch: &RecordBatch,
    row_values: &mut [Value],
    pdv: &mut [Value],
    outputs: &mut [RowBuffer],
    groups: &mut [AggTable],
    vds: &mut VdsRun,
    skip: &[bool],
) -> Result<usize> {
    if let Some(p) = &shared.progress {
        p.add_input(batch.num_rows());
    }
    let plan = &shared.plan;
    let readers = batch
        .columns()
        .iter()
        .zip(&plan.read_kinds)
        .map(|(a, k)| ColumnReader::new(a, k))
        .collect::<Result<Vec<_>>>()?;
    // ナノ秒の日時の列があれば、読んで切り捨てた細かい部分をパンドラの箱に入れる（spec §3.9）
    let fine = readers.iter().any(ColumnReader::drops_fine);
    let passing = outputs.iter().any(|b| b.any_pass);
    // ベクトルの鍵: このバッチの行をまとめて探しておく（1行ずつ探すより、メモリの読み直しが少ない）
    vds.pre.clear();
    for p in &shared.pre_near {
        let Table::Near(table) = &shared.tables[p.index] else { continue };
        if p.key_cols.iter().chain([&p.vector_col]).any(|&c| skip[c]) {
            continue;
        }
        let mut queries = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let key = p.key_cols.iter().map(|&c| readers[c].value(row)).collect::<Result<Vec<Value>>>()?;
            queries.push(match readers[p.vector_col].value(row)? {
                Value::Vector(v) if !key.iter().any(Value::is_null) => Some((key, v)),
                _ => None,
            });
        }
        if let Some(found) = table.nearest_many(&queries, p.limit) {
            vds.pre.resize_with(shared.tables.len(), || None);
            vds.pre[p.index] = Some(found);
        }
    }
    let mut rows = 0;
    for row in 0..batch.num_rows() {
        vds.pre_row = row;
        if passing {
            outputs.iter_mut().for_each(|b| b.row = row as u32);
        }
        // 1行の処理が重い（内側の繰り返しが多い）こともあるので、行ごとに見る
        if shared.cancel.load(AtomicOrdering::Relaxed) {
            break;
        }
        match &plan.where_ {
            // where= の残りが無ければ、読んだ値をそのまま PDV に入れる（いったん別の場所に置いて写す手間を省く）
            None => {
                start.row(pdv);
                for ((reader, &slot), skip) in readers.iter().zip(&plan.input_slots).zip(skip) {
                    if !skip {
                        pdv[slot] = reader.value(row)?;
                    }
                }
                if fine {
                    take_notes(&mut vds.pandora, shared.fe_line, &shared.read_label);
                }
            }
            // where=: 条件が偽・NULL の行は PDV に入れずに読み飛ばす（SQL 方式。不明も対象外）
            Some(w) => {
                for (v, reader) in row_values.iter_mut().zip(&readers) {
                    *v = reader.value(row)?;
                }
                if fine {
                    take_notes(&mut vds.pandora, shared.fe_line, &shared.read_label);
                }
                let keep = truthy(&w.eval(row_values).map_err(|e| at_line(shared.fe_line, e))?);
                take_notes(&mut vds.pandora, shared.fe_line, &shared.where_label);
                if !keep {
                    continue;
                }
                start.row(pdv);
                for (v, &slot) in row_values.iter().zip(&plan.input_slots) {
                    pdv[slot] = v.clone();
                }
            }
        }
        if let Some(d) = &vds.debug {
            d.start_row(name, rows_before + rows + 1);
        }
        vds.row_done = false;
        run_stmts(&plan.stmts, pdv, &shared.tables, &mut Outputs::Buffers(outputs), groups, vds)?;
        if let Some(d) = &vds.debug {
            d.end_row(pdv, &mut |t, filter, pdv| inspect_table(t, filter, pdv, &shared.tables, groups, &mut vds.recall, &mut vds.reads))?;
        }
        vds.recall.remember(&plan.recalls, pdv)?;
        rows += 1;
    }
    // 通すだけの列を、書き出す行の分だけ Arrow の列から写す
    if passing {
        outputs.iter_mut().try_for_each(|b| b.end_batch(batch))?;
    }
    tell_groups(shared, groups, &mut vds.recall.tables);
    Ok(rows)
}

/// 進み具合に、GROUPBY の表の大きさを知らせる（バッチごとに1回。仮想データセットの入力は PROGRESS_ROWS 行ごと）
fn tell_groups(shared: &Shared, groups: &mut [AggTable], recalls: &mut [RecallTable]) {
    if let Some(p) = &shared.progress {
        for (i, table) in groups.iter_mut().enumerate() {
            let (n, bytes, spilled) = table.changed();
            p.change_group(i, n, bytes, spilled);
        }
        for table in recalls {
            let (n, bytes, spilled) = table.changed();
            p.change_recall(n, bytes, spilled);
        }
    }
}

/// 仮想データセットの入力（1行ずつ作る）で、進み具合を知らせる間の行数
const PROGRESS_ROWS: usize = 4096;

/// パーティション1つを処理する: 1行ずつ PDV に展開して文を実行する。
/// 1行ごとに PDV を初期化し（spec §3.2）、行の終わりに RECALL の値を覚え直す（spec §3.8）
#[allow(clippy::too_many_arguments)]
async fn run_part(
    shared: &Arc<Shared>,
    part: Part,
    pdv: &mut [Value],
    outputs: &mut [RowBuffer],
    groups: &mut [AggTable],
    vds: &mut VdsRun,
    tx: &BatchSender,
    skip: &[bool],
    hands: &mut Vec<Hand>,
) -> Result<PartResult> {
    let plan = &shared.plan;
    let mut r = PartResult { dataset: part.dataset, ..PartResult::default() };
    let dataset = part.dataset;
    let start = RowStart::new(plan, &part.name, part.region);
    match part.input {
        PartInput::Virtual => {
            // 仮想データセット: 行を1行ずつ作り（keep= の値）、PDV に入れて文を実行する（全部をためない。spec §6 の M-5）
            let started = Instant::now();
            let vc = plan.input_vcall.as_ref().expect("仮想データセットの外周 FOREACH には呼び出しがある");
            // key= / where= は定数だけなので、空の PDV で評価する
            let empty = vec![Value::Null; plan.vars.len()];
            let mut cache = VdsCache::new(shared.vds_cache_rows);
            let mut generated = vc.start(&empty, &mut vds.pandora)?;
            take_notes(&mut vds.pandora, vc.line, &vc.label);
            while let Some(values) = generated.next(shared.vds_limit, &mut cache, &mut vds.pandora)? {
                if shared.cancel.load(AtomicOrdering::Relaxed) {
                    break;
                }
                take_notes(&mut vds.pandora, vc.line, &vc.label);
                start.row(pdv);
                for (v, &slot) in values.into_iter().zip(&plan.input_slots) {
                    pdv[slot] = v;
                }
                if let Some(d) = &vds.debug {
                    d.start_row(&part.name, r.rows + 1);
                }
                vds.row_done = false;
        run_stmts(&plan.stmts, pdv, &shared.tables, &mut Outputs::Buffers(outputs), groups, vds)?;
                if let Some(d) = &vds.debug {
                    d.end_row(pdv, &mut |t, filter, pdv| inspect_table(t, filter, pdv, &shared.tables, groups, &mut vds.recall, &mut vds.reads))?;
                }
                vds.recall.remember(&plan.recalls, pdv)?;
                r.rows += 1;
                send_outputs(outputs, tx, false, dataset).await?;
                if r.rows % PROGRESS_ROWS == 0 {
                    if let Some(p) = &shared.progress {
                        p.add_input(PROGRESS_ROWS);
                    }
                    tell_groups(shared, groups, &mut vds.recall.tables);
                }
            }
            if let Some(p) = &shared.progress {
                p.add_input(r.rows % PROGRESS_ROWS);
            }
            tell_groups(shared, groups, &mut vds.recall.tables);
            let mut vstats = VStats::default();
            generated.finish(&mut vstats);
            r.input_vstats = Some(vstats);
            r.rows_read = r.rows;
            r.loop_time += started.elapsed();
        }
        PartInput::Parquet(df) => {
            // 必要な列（keep= と where= で使う列）だけを読む。
            // where= のうち変形できた部分は DataFusion に渡し、読み込み時に絞り込む（プルーニング）
            let started = Instant::now();
            let read_columns: Vec<&str> = plan.read_columns.iter().map(String::as_str).collect();
            let df = match &plan.pushed_where {
                Some(e) => df.filter(e.clone())?,
                None => *df,
            };
            let df = df.select_columns(&read_columns)?;
            // parallel=rowgroup: ファイルの実行計画のまま、読む Row Group だけを1つに絞る（spec §4）
            let scan = match &part.row_group {
                None => None,
                Some((_, s)) if s.updated.is_some() => Some((s.df.clone().create_physical_plan().await?, Arc::new(s.df.task_ctx()))),
                Some((rg, s)) => Some((only_row_group(s.df.clone().create_physical_plan().await?, *rg, s.count)?, Arc::new(s.df.task_ctx()))),
            };
            let (mut stream, physical) = match &scan {
                // 行の順番どおりに、範囲を先読みしながら読む
                None => ordered_stream(df, shared.readers).await?,
                Some((p, task_ctx)) => (datafusion::physical_plan::execute_stream(p.clone(), task_ctx.clone())?.boxed(), p.clone()),
            };
            r.read_time += started.elapsed();
            // 行どうしが無関係なら、読んだバッチを複数のスレッドに配って処理する
            if shared.row_threads > 1 {
                run_batches_parallel(shared, &part.name, start, stream, hands, tx, dataset, &mut vds.pandora, &mut r).await?;
                r.bytes_read = bytes_scanned(&physical);
                if let Some((p, _)) = &scan {
                    r.pruned = part_pruned(&part.row_group, p);
                }
                return Ok(r);
            }
            // 読み込んだ1行（read_columns の並び）。where= の評価に使う
            let mut row_values: Vec<Value> = vec![Value::Null; plan.read_columns.len()];
            loop {
                // 読み込み（Parquet の読み込み・展開・DataFusion の where=）にかかった時間
                let started = Instant::now();
                let Some(batch) = stream.next().await else { break };
                r.read_time += started.elapsed();
                // 最初の行のまとまりが届いた（ここまでの read_time が、読み始めてからの待ち）
                if r.first_response.is_none() && batch.is_ok() {
                    r.first_response = Some(r.read_time);
                }
                let started = Instant::now();
                let batch = batch?;
                r.rows += process_batch(shared, &part.name, r.rows, &start, &batch, &mut row_values, pdv, outputs, groups, vds, skip)?;
                r.rows_read += batch.num_rows();
                send_outputs(outputs, tx, false, dataset).await?;
                r.loop_time += started.elapsed();
                if shared.cancel.load(AtomicOrdering::Relaxed) {
                    break;
                }
            }
            r.bytes_read = bytes_scanned(&physical);
            if let Some((p, _)) = &scan {
                r.pruned = part_pruned(&part.row_group, p);
            }
        }
    }
    Ok(r)
}

/// DataFusion の設定: 手の空いた範囲が、ほかの範囲のファイルを先に取って読む（止めると、ファイルは決めた範囲のまま読む）
const STEALING: &str = "datafusion.execution.enable_file_stream_work_stealing";

/// 先読みでためておけるデータの量の、全体の上限（バイト。読み込んで展開した後の大きさ）
const PREFETCH_BUDGET: usize = 512 * 1024 * 1024;
/// 分けた範囲1つでためておける量の下限（範囲やスレッドが多くても、これだけはためられる）
const PREFETCH_MIN_PER_RANGE: usize = 8 * 1024 * 1024;

/// ファイルを行の順番どおりに読むストリーム（1本読み・parallel=file のファイル・LOOKUP の参照データ）。
/// DataFusion は大きいファイルをバイトの範囲で前から順に分けて読む（範囲の中は Row Group の順）。
/// そのまま execute_stream で読むと、範囲の読み込みが届いた順に混ざって行の順番が崩れるので、
/// 範囲ごとに別のタスクで同時に読ませ（先読み。S3 では取りに行く本数が増える）、受け取るのは範囲の順にする。
/// 後ろの範囲は、ためておける量まで先に読み進める（量はバイトで数える。バッチの数で数えると、
/// 後ろの範囲が最初の Row Group で止まり、途中から1本ずつ取りに行くことになって遅いため）。
/// ためておける量は、範囲ごとに PREFETCH_BUDGET ÷（範囲の数 × 同時に読むストリームの数 readers）。
/// 範囲ごとに別の上限なので、待ち合って止まることはない。
/// バッチを範囲に配り直す最適化（round robin）は、順番が崩れるので止める。
/// 手の空いた範囲が、ほかの範囲のファイルを先に取って読む仕組み（work stealing。DataFusion 54 から）も止める。
/// PC が混んでいるときに、後ろの範囲が前の範囲のファイルを取り、行の順番が入れ替わるため（HIVE 形式のフォルダで実際に起きた）
/// 実行計画も返す（読み終わった後に、読込サイズを調べるため。bytes_scanned）
pub(crate) async fn ordered_stream(df: DataFrame, readers: usize) -> Result<(futures::stream::BoxStream<'static, Result<RecordBatch>>, Arc<dyn datafusion::physical_plan::ExecutionPlan>)> {
    use tokio::sync::Semaphore;
    let (state, plan) = df.into_parts();
    let config = state.config().clone().set_bool("datafusion.optimizer.enable_round_robin_repartition", false).set_bool(STEALING, false);
    let state = datafusion::execution::SessionStateBuilder::new_from_existing(state).with_config(config).build();
    let df = DataFrame::new(state, plan);
    let task_ctx = Arc::new(df.task_ctx());
    let physical = df.create_physical_plan().await?;
    let mut streams = datafusion::physical_plan::execute_stream_partitioned(physical.clone(), task_ctx)?;
    if streams.len() == 1 {
        return Ok((streams.pop().expect("範囲は1つ").boxed(), physical));
    }
    let per_range = (PREFETCH_BUDGET / (streams.len() * readers.max(1))).max(PREFETCH_MIN_PER_RANGE);
    let receivers: Vec<_> = streams
        .into_iter()
        .map(|mut stream| {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(Result<RecordBatch>, u32)>();
            let budget = Arc::new(Semaphore::new(per_range));
            let producer_budget = budget.clone();
            tokio::spawn(async move {
                while let Some(batch) = stream.next().await {
                    let failed = batch.is_err();
                    // 1つのバッチが上限より大きくても、ためているものが無ければ渡せるように、上限で頭打ちにする
                    let size = batch.as_ref().map(|b| b.get_array_memory_size()).unwrap_or(0).min(per_range) as u32;
                    let Ok(permit) = producer_budget.acquire_many(size).await else { break };
                    permit.forget(); // 受け取った側が使い終わったら戻す
                    // 受け取る側が終わった（エラー・中止）ら、読むのをやめる
                    if tx.send((batch, size)).is_err() || failed {
                        break;
                    }
                }
            });
            (rx, budget)
        })
        .collect();
    let stream = futures::stream::iter(receivers)
        .flat_map(|state| {
            futures::stream::unfold(state, |(mut rx, budget)| async move {
                let (batch, size) = rx.recv().await?;
                budget.add_permits(size as usize);
                Some((batch, (rx, budget)))
            })
        })
        .boxed();
    Ok((stream, physical))
}

/// 1つのパーティションで読む DataFrame にする（ファイルをバイトの範囲で分けて複数のパーティションにしない）。
/// parallel=rowgroup では Row Group ごとに別のスレッドで読むので、その中ではさらに分けない
fn single_partition(df: DataFrame) -> DataFrame {
    let (state, plan) = df.into_parts();
    let config = state.config().clone().with_target_partitions(1).with_repartition_file_scans(false);
    let state = datafusion::execution::SessionStateBuilder::new_from_existing(state).with_config(config).build();
    DataFrame::new(state, plan)
}

/// 実行計画の Parquet の読み込みを、指定した Row Group だけを読むようにする（spec §4。parallel=rowgroup）。
/// where= の受け渡し・列の選択・Row Group の統計での読み飛ばしは、元の実行計画のまま
fn only_row_group(plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>, rg: usize, n: usize) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::datasource::physical_plan::parquet::ParquetAccessPlan;
    use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig, FileScanConfigBuilder};
    use datafusion::datasource::source::DataSourceExec;
    let mut access = ParquetAccessPlan::new_none(n);
    access.scan(rg);
    let mut found = false;
    let plan = plan
        .transform_down(|node| {
            let Some(exec) = node.downcast_ref::<DataSourceExec>() else { return Ok(Transformed::no(node)) };
            let source: &dyn std::any::Any = exec.data_source().as_ref();
            let Some(config) = source.downcast_ref::<FileScanConfig>() else { return Ok(Transformed::no(node)) };
            let groups = config
                .file_groups
                .iter()
                .map(|g| FileGroup::new(g.iter().map(|f| f.clone().with_extension(access.clone())).collect()))
                .collect();
            found = true;
            let config = FileScanConfigBuilder::from(config.clone()).with_file_groups(groups).build();
            Ok(Transformed::yes(DataSourceExec::from_data_source(config) as Arc<dyn datafusion::physical_plan::ExecutionPlan>))
        })?
        .data;
    if !found {
        return Err(DataFusionError::Internal("parallel=rowgroup: Parquet の読み込みが実行計画に見つかりません".into()));
    }
    Ok(plan)
}

/// parallel=rowgroup のパーティションで、読み飛ばした Row Group の数（更新分を重ねて読むファイルは、自前の数）
fn part_pruned(row_group: &Option<(usize, RowGroupScan)>, plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
    match row_group.as_ref().and_then(|(_, s)| s.updated.as_ref()) {
        Some(pruned) => pruned.load(AtomicOrdering::Relaxed),
        None => row_groups_pruned(plan),
    }
}

/// 実行した計画で、Row Group の統計（最小値・最大値）と where= から読み飛ばした Row Group の数
fn row_groups_pruned(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> usize {
    use datafusion::physical_plan::metrics::MetricValue;
    let mut pruned = 0;
    let mut stack = vec![plan.clone()];
    while let Some(p) = stack.pop() {
        if let Some(metrics) = p.metrics() {
            for m in metrics.iter() {
                if let MetricValue::PruningMetrics { name, pruning_metrics } = m.value()
                    && name == "row_groups_pruned_statistics"
                {
                    pruned += pruning_metrics.pruned();
                }
            }
        }
        stack.extend(p.children().into_iter().cloned());
    }
    pruned
}

/// 実行した計画で、ファイルから実際に読んだバイト数（列を選び、Row Group を読み飛ばした後の量。分からなければ 0）
pub(crate) fn bytes_scanned(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> u64 {
    let own = plan.metrics().and_then(|m| m.sum_by_name("bytes_scanned")).map_or(0, |v| v.as_usize() as u64);
    own + plan.children().into_iter().map(bytes_scanned).sum::<u64>()
}

/// バイト数を MB（1,048,576 バイト）で表す（統計用。小さい値は小数1桁）
fn megabytes(bytes: u64) -> String {
    let mb = bytes as f64 / 1_048_576.0;
    if mb < 10.0 { format!("{mb:.1} MB") } else { format!("{mb:.0} MB") }
}

/// S3 の Parquet ファイルの Row Group の数（ファイルの終わりのメタデータだけを読む）
async fn remote_row_group_count(s3: &crate::remote::S3Lib, member: &str) -> Result<usize> {
    use datafusion::parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
    let store: Arc<dyn object_store::ObjectStore> = s3.store.clone();
    let mut reader = ParquetObjectReader::new(store, s3.key(member).into());
    if let Some(size) = s3.size_of(member) {
        reader = reader.with_file_size(size);
    }
    let metadata = reader.get_metadata(None).await?;
    Ok(metadata.num_row_groups())
}

/// Parquet ファイルの Row Group の数（ファイルの終わりのメタデータだけを読む）
fn row_group_count(path: &Path) -> Result<usize> {
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    let file = crate::append::Readable::open(path).map_err(|e| plan_err(format!("{} を開けません: {e}", path.display())))?;
    let reader = SerializedFileReader::new(file)?;
    Ok(reader.metadata().num_row_groups())
}

/// conflict= のある RECALL で、同じキーが2つ以上の並列の領域に出てきたかを調べる（spec §4）。
/// 表のキーの先頭は _PARALLEL_ID_（コンパイルで加えたもの）。error ならエラー、box ならパンドラの箱で知らせる
fn check_recall_conflicts(
    specs: &[RecallSpec],
    tables: Vec<Vec<Option<ConflictKeys>>>,
    spill: &SpillConfig,
    region_labels: &[String],
    pandora: &mut Pandora,
    stats: &mut Vec<Stat>,
    budget: &crate::memory::Budget,
) -> Result<()> {
    use crate::parser::Conflict;
    // tables[ワーカー][RECALL の番号] を、RECALL ごとに分ける
    let mut by_recall: Vec<Vec<ConflictKeys>> = specs.iter().map(|_| Vec::new()).collect();
    for worker in tables {
        for (i, keys) in worker.into_iter().enumerate() {
            if let Some(k) = keys {
                by_recall[i].push(k);
            }
        }
    }
    for (spec, lists) in specs.iter().zip(by_recall) {
        let Some(conflict) = spec.conflict else { continue };
        // キーを（利用者のキー, 領域）の順に並べ、隣り合う同じキーの領域を見る（メモリに収まらなければ中間ファイル。spec §6）
        if lists.iter().any(|l| l.spilled()) {
            stats.push(Stat::new(spec.line, "RECALL", format!("RECALL（{}行目）: conflict= の確かめで、キーがメモリの予算を超えたため（{}）、並べ替えて中間ファイルに置きました", spec.line, budget.note())));
        }
        let user_names = &spec.key_names;
        let found = find_conflicts(lists, spill, |k| show_key(user_names, k))?;
        let Some((a, b, key)) = found.example else { continue };
        let hits = found.count;
        let key = key.as_slice();
        let label = |r: i64| region_labels[r as usize - 1].clone();
        let example = format!("{}（{} と {}）", show_key(user_names, key), label(a), label(b));
        match conflict {
            Conflict::Error => {
                let more = if hits > 1 { format!("。ほかに {} 個", hits - 1) } else { String::new() };
                return Err(plan_err(format!(
                    "{}行目: RECALL: conflict=error: 同じキーが2つの並列の領域に出てきました（{example}{more}）。領域ごとに数えるなら key= に {} を含め、全体で続けるなら parallel= を外してください",
                    spec.line,
                    crate::compile::PARALLEL_ID_COLUMN
                )));
            }
            Conflict::Box => pandora.add_count(
                spec.line,
                "RECALL",
                "同じキーが2つ以上の並列の領域に出てきました（値は領域ごとに数えたものです）",
                hits as u64,
                example,
            ),
        }
    }
    Ok(())
}

/// キーの表示（顧客ID = C001, 店 = A）
fn show_key(names: &[String], key: &[Value]) -> String {
    names.iter().zip(key).map(|(n, v)| format!("{n} = {}", show_value(v))).collect::<Vec<_>>().join(", ")
}

/// ワーカーごとの GROUPBY の途中の集計を、GROUPBY の文ごとに1つに合わせる（spec §4.2）。
/// 文ごとに、キーのハッシュで threads 個の分に分けて、分ごとに別のスレッドで合わせる（AggTable::merge_all）
fn merge_groups(lists: Vec<Vec<AggTable>>, threads: usize) -> Result<Vec<AggTable>> {
    // by_stmt[GROUPBY の番号][ワーカー]
    let mut by_stmt: Vec<Vec<AggTable>> = Vec::new();
    for list in lists {
        for (i, table) in list.into_iter().enumerate() {
            if by_stmt.len() <= i {
                by_stmt.push(Vec::new());
            }
            by_stmt[i].push(table);
        }
    }
    by_stmt
        .into_iter()
        .map(|tables| {
            let line = tables[0].line();
            AggTable::merge_all(tables, threads).map_err(|e| at_line(line, e))
        })
        .collect()
}

/// STREAM の、2つ目以降のデータセットの列が1つ目とそろっているかを確かめる（spec §4.1）。
/// 型の種類が同じで Arrow の型だけが違う列（Int32 と Int64 など）は、書き出すときの型を広い方にそろえる
/// （1つ目の型のまま書き出すと、収まらない値が NULL になるため）
fn check_same_columns(plan: &mut Plan, fe: &Stream, first: &str, name: &str, schema: &Schema) -> Result<()> {
    check_kinds(plan, fe, first, name, schema)?;
    for (i, column) in plan.read_columns.iter().enumerate() {
        let Some(field) = find_field(schema, column) else { continue };
        if let Some(&slot) = plan.input_slots.get(i) {
            let var = &mut plan.vars[slot];
            if &var.data_type != field.data_type() {
                widen(var);
            }
        }
    }
    Ok(())
}

/// 変数の Arrow の型を、型の種類の中でいちばん広いものにする（Int32 → Int64 など）
fn widen(var: &mut crate::compile::Var) {
    match var.kind {
        Kind::Int => var.data_type = DataType::Int64,
        Kind::Float => var.data_type = DataType::Float64,
        Kind::Str => var.data_type = DataType::Utf8,
        _ => {}
    }
}

/// 入力の列の変数の型を、すべて広い方にそろえる（LIVE; では、後から来るデータセットの型が前もって分からないため。spec §3.10）
fn widen_inputs(plan: &mut Plan) {
    for &slot in &plan.input_slots {
        widen(&mut plan.vars[slot]);
    }
}

/// データセットに、1つ目と同じ列が同じ型の種類であるかを確かめる（型を広げることはしない）
fn check_kinds(plan: &Plan, fe: &Stream, first: &str, name: &str, schema: &Schema) -> Result<()> {
    let cols: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    for (column, kind) in &plan.source_columns {
        if let Found::Ambiguous(hits) = find(&cols, column) {
            return Err(plan_err(format!(
                "{}行目: STREAM {}: データセット「{name}」には、列「{column}」と大文字小文字だけ違う列が{}あり、どれを読むか決まりません",
                fe.line,
                fe.dataset,
                hits.iter().map(|c| format!("「{c}」")).collect::<String>()
            )));
        }
        let field = find_field(schema, column).ok_or_else(|| {
            plan_err(format!(
                "{}行目: STREAM {}: データセット「{name}」に列「{column}」がありません（{first} にはあります）",
                fe.line, fe.dataset
            ))
        })?;
        let other = Kind::of(field.data_type());
        if &other != kind {
            return Err(plan_err(format!(
                "{}行目: STREAM {}: 列「{column}」の型がデータセットによって違います（{first}: {}、{name}: {}）",
                fe.line,
                fe.dataset,
                kind.label(),
                other.label()
            )));
        }
    }
    Ok(())
}

/// 列を大文字小文字を区別せずに探す（書いたとおりの列が先。決まらなければ None。spec §3.2）
fn find_field<'a>(schema: &'a Schema, name: &str) -> Option<&'a datafusion::arrow::datatypes::Field> {
    let cols: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    match find(&cols, name) {
        Found::One(c) => schema.field_with_name(c).ok(),
        _ => None,
    }
}

/// 2つ目以降のデータセットの列名を、1つ目の書き方にそろえる（大文字小文字だけ違う書き方のとき。spec §3.2）。
/// 読む列と、DataFusion に渡した where= の列が対象。そろえる列が無ければそのまま返す
fn align_columns(df: DataFrame, plan: &Plan) -> Result<DataFrame> {
    let schema = df.schema().as_arrow().clone();
    let cols: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut wanted: Vec<String> = plan.read_columns.clone();
    if let Some(e) = &plan.pushed_where {
        for c in e.column_refs() {
            if !wanted.contains(&c.name) {
                wanted.push(c.name.clone());
            }
        }
    }
    let mut renames: Vec<(&str, &str)> = Vec::new();
    for w in &wanted {
        if let Found::One(actual) = find(&cols, w)
            && actual != w
        {
            renames.push((actual, w));
        }
    }
    if renames.is_empty() {
        return Ok(df);
    }
    let exprs: Vec<DfExpr> = cols
        .iter()
        .map(|c| match renames.iter().find(|(from, _)| from == c) {
            Some((_, to)) => ident(*c).alias(*to),
            None => ident(*c),
        })
        .collect();
    df.select(exprs)
}

/// 2つ目以降のデータセットに大文字小文字だけ違う列があれば、パンドラの箱で知らせる（spec §3.2）
fn note_file_cases(fe: &Stream, name: &str, schema: &Schema, pandora: &mut Pandora) {
    let cols: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let groups = crate::names::case_groups(&cols);
    if groups.is_empty() {
        return;
    }
    let detail = groups.iter().map(|g| g.join("、")).collect::<Vec<_>>().join(" ／ ");
    pandora.add(fe.line, &format!("STREAM {}", fe.dataset), crate::compile::CASE_NOTE, || format!("{name}: {detail}"));
}

/// 参照データ（LOOKUP・内側 FOREACH）のハッシュテーブルを作る（spec §3.4）。統計とパンドラの箱に書く
async fn build_tables(
    source_specs: &[(&Lookup, bool)],
    sources: Vec<Source>,
    table_spill: &SpillConfig,
    opts: &RunOptions,
    stats: &mut Vec<Stat>,
    pandora: &mut Pandora,
) -> Result<Vec<Table>> {
    // 参照データを値に直す作業を配るスレッドの数（行の処理を配らない設定なら1本）
    let threads = if opts.row_parallel { opts.threads.max(1) } else { 1 };
    let mut tables: Vec<Table> = Vec::new();
    for ((spec, is_group), source) in source_specs.iter().zip(sources) {
        let (source, schema) = match source {
            Source::Parquet(df, schema) => (*df, schema),
            Source::Virtual(_) => {
                // 仮想データセットは実行時にその場で行を作るので、ハッシュテーブルは作らない（番号をそろえるための空き）
                tables.push(Table::Virtual);
                continue;
            }
        };
        if let Some(w) = &spec.where_ {
            let split = split_where(w, &schema);
            let label = if *is_group { "FOREACH" } else { "LOOKUP" };
            stats.push(where_stat(
                spec.line,
                &format!("{label} {}", spec.dataset),
                split.pushed.as_ref(),
                split.residual.is_some(),
                spec.where_.as_ref(),
            ));
        }
        if let Some(stored) = crate::near::stored_spec(spec, &schema) {
            let label = format!("{} {}", if *is_group { "FOREACH" } else { "LOOKUP" }, spec.dataset);
            let shadowed = spec.var.iter().any(|v| crate::near::is_cosine(v)) && schema.fields().iter().any(|f| crate::near::is_cosine(f.name()));
            let build = crate::near::build(source, stored, &schema, table_spill, threads);
            let table = match &opts.progress {
                Some(p) => p.table(spec.line, if *is_group { "FOREACH" } else { "LOOKUP" }, &spec.dataset, table_spill.budget, build).await?,
                None => build.await?,
            };
            take_notes(pandora, spec.line, &label);
            let mut text = format!(
                "{label}: {} 行読み込み、キー {} 件、1キーあたり最大 {} 件。key= のベクトル（長さ {}）は、近い順に探します",
                table.group.rows_read,
                table.group.len(),
                table.group.max_group,
                table.dim
            );
            if table.ann_info.is_none() {
                text.push_str("（キーの中を全部比べます）");
            }
            if table.null_rows > 0 {
                text.push_str(&format!("。ベクトルが NULL の {} 行は、比べる相手にしません", table.null_rows));
            }
            if shadowed {
                text.push_str("。keep= の cosine は近さです（参照データの列「cosine」は読みません）");
            }
            // search=approx: どのキーを近似で探すことにしたか
            if let Some(a) = &table.ann_info {
                let min = crate::near::ANN_MIN_ROWS;
                if a.indexes == 0 {
                    text.push_str(&format!("。search=approx ですが、どのキーも {min} 行より少ないので、全部比べます（正確です）"));
                } else {
                    text.push_str(&format!(
                        "。search=approx: 行の多いキー {} 件（{} 行）は近似で探します（HNSW。索引の作成 {:.1}秒。いちばん近い行を逃すことがあり、実行ごとに結果が変わることがあります）",
                        a.indexes, a.rows, a.secs
                    ));
                    if a.small_keys > 0 {
                        text.push_str(&format!("。{min} 行より少ないキー {} 件は、全部比べます", a.small_keys));
                    }
                }
            }
            let g = &table.group;
            stats.push(
                Stat::new(spec.line, &label, text)
                    .count("参照データの行", g.rows_read as u64, "行")
                    .bytes("読込サイズ", g.bytes_read)
                    .count("キー", g.len() as u64, "件")
                    .count("1キーあたり最大", g.max_group as u64, "件")
                    .memory(g.memory as u64, table_spill.budget as u64, g.memory as f64 / table_spill.budget.max(1) as f64, g.disk_runs.is_some()),
            );
            if let Some(n) = g.disk_runs {
                stats.push(disk_stat(spec.line, &label, n, g.disk_by_count, &opts.memory_budget));
            }
            tables.push(Table::Near(table));
        } else if *is_group {
            let build = lookup::build_group(source, spec, table_spill, threads);
            let table = match &opts.progress {
                Some(p) => p.table(spec.line, "FOREACH", &spec.dataset, table_spill.budget, build).await?,
                None => build.await?,
            };
            take_notes(pandora, spec.line, &format!("FOREACH {}", spec.dataset));
            // sortkey= の値まで同じ行があり、どちらを先に回すか決まらなかったキー
            if let Some(values) = &table.tie_example {
                let columns = spec.key.iter().map(|k| &k.column).chain(&spec.order);
                let example = columns.zip(values).map(|(c, v)| format!("{c} = {}", show_value(v))).collect::<Vec<_>>().join(", ");
                pandora.add_count(spec.line, &format!("FOREACH {}", spec.dataset), "sortkey= の値まで同じ行が複数あるため、その行どうしの順番は決まっていません", table.ties as u64, example);
            }
            // 番号が文字列のまま入っていて、文字の順（'10' が '2' より前）で回す列
            for d in &table.digit_orders {
                let column = &spec.order[d.column];
                let what = format!("sortkey= の列「{column}」は文字列なので、文字の順で回します（数の順とは違います。番号なら、先に int() で数値にした列を使います）");
                let mut example: String = spec.key.iter().zip(&d.key).map(|(k, v)| format!("{} = {}, ", k.column, show_value(v))).collect();
                example.push_str(&format!("{column} = '{}' の次に '{}'", d.before, d.after));
                pandora.add_count(spec.line, &format!("FOREACH {}", spec.dataset), &what, d.keys as u64, example);
            }
            let title = format!("FOREACH {}", spec.dataset);
            let text = format!("{title}: {} 行読み込み、キー {} 件、1キーあたり最大 {} 件", table.rows_read, table.len(), table.max_group);
            stats.push(
                Stat::new(spec.line, title, text)
                    .count("参照データの行", table.rows_read as u64, "行")
                    .bytes("読込サイズ", table.bytes_read)
                    .count("キー", table.len() as u64, "件")
                    .count("1キーあたり最大", table.max_group as u64, "件")
                    .memory(table.memory as u64, table_spill.budget as u64, table.memory as f64 / table_spill.budget.max(1) as f64, table.disk_runs.is_some()),
            );
            if let Some(n) = table.disk_runs {
                stats.push(disk_stat(spec.line, &format!("FOREACH {}", spec.dataset), n, table.disk_by_count, &opts.memory_budget));
            }
            tables.push(Table::Group(table));
        } else {
            let build = lookup::build(source, spec, table_spill, threads);
            let table = match &opts.progress {
                Some(p) => p.table(spec.line, "LOOKUP", &spec.dataset, table_spill.budget, build).await?,
                None => build.await?,
            };
            take_notes(pandora, spec.line, &format!("LOOKUP {}", spec.dataset));
            // 同じキーの行が複数あり、最初に読んだ1件を選んだキー（ANY。spec §1・§3.4）
            // 見つかったかどうかだけを使う（keep= が無い）なら、どの1件でも同じなので、知らせない
            if let (Some(key), false) = (&table.tie_example, spec.var.is_empty()) {
                let what = "同じキーの行が複数あるため、最初に読んだ1件を選びました";
                let example = spec.key.iter().zip(key).map(|(k, v)| format!("{} = {}", k.column, show_value(v))).collect::<Vec<_>>().join(", ");
                pandora.add_count(spec.line, &format!("LOOKUP {}", spec.dataset), what, table.ties as u64, example);
            }
            let title = format!("LOOKUP {}", spec.dataset);
            let text = format!(
                "{title}: {} 行読み込み、キー {} 件、同キー再出現 {} 行",
                table.rows_read,
                table.len(),
                table.duplicates
            );
            stats.push(
                Stat::new(spec.line, title, text)
                    .count("参照データの行", table.rows_read as u64, "行")
                    .bytes("読込サイズ", table.bytes_read)
                    .count("キー", table.len() as u64, "件")
                    .count("同じキーの再出現", table.duplicates as u64, "行")
                    .memory(table.memory as u64, table_spill.budget as u64, table.memory as f64 / table_spill.budget.max(1) as f64, table.disk_runs.is_some()),
            );
            if let Some(n) = table.disk_runs {
                stats.push(disk_stat(spec.line, &format!("LOOKUP {}", spec.dataset), n, table.disk_by_count, &opts.memory_budget));
            }
            tables.push(Table::Lookup(table));
        }
    }
    Ok(tables)
}

/// Parquet のデータセットを、並列の領域（パーティション）に分けて parts に足す（spec §4）。
/// first は最初のデータセットの番号（統計のまとめ用）。領域の番号は呼ぶ側で付け直す
#[allow(clippy::too_many_arguments)]
async fn parquet_parts(
    libs: &Libraries,
    plan: &Plan,
    rowgroup: bool,
    first: usize,
    items: Vec<(String, Box<DataFrame>)>,
    parts: &mut Vec<Part>,
    n_row_groups: &mut usize,
    single_rg: &mut Vec<String>,
) -> Result<()> {
    for (i, (name, df)) in items.into_iter().enumerate() {
        let i = first + i;
        let name = &name;
        if !rowgroup {
            parts.push(Part { name: name.clone(), region: 1, dataset: i, row_group: None, input: PartInput::Parquet(df) });
            continue;
        }
        // parallel=rowgroup: Row Group ごとのパーティション（ファイルの順、ファイルの中は Row Group の順。spec §4）
        let count = match libs.remote(name) {
            Some((s3, member)) => remote_row_group_count(s3, member).await?,
            // CSV は Row Group を持たないので、分けずに読む
            None if libs.csv_member(name)?.is_some() => 1,
            None => row_group_count(&libs.resolve(name)?)?,
        };
        *n_row_groups += count;
        // Row Group が 1 個以下のファイルは分けられないので、通常の読み方で読む
        // （1つの Row Group に絞ると、DataFusion がファイルを手分けして読む工夫まで止まり、かえって遅くなるため）
        if count <= 1 {
            single_rg.push(name.clone());
            parts.push(Part { name: name.clone(), region: 1, dataset: i, row_group: None, input: PartInput::Parquet(df) });
            continue;
        }
        let read_columns: Vec<&str> = plan.read_columns.iter().map(String::as_str).collect();
        let narrowed = |df: DataFrame| -> Result<DataFrame> {
            let df = match &plan.pushed_where {
                Some(e) => df.filter(e.clone())?,
                None => df,
            };
            Ok(single_partition(df.select_columns(&read_columns)?))
        };
        // 更新分を重ねて読むファイル: Row Group ごとに、その Row Group だけを重ねて読む（更新分は、1度だけメモリに展開する）
        let with_rows = df.schema().has_column_with_unqualified_name(crate::update::ROW_COLUMN);
        let local = libs.remote(name).is_none();
        if local && (with_rows || has_updates(&libs.resolve(name)?)) {
            let source = crate::update::Source::open(&libs.resolve(name)?, None, with_rows)?;
            let ctx = SessionContext::new_with_state(df.clone().into_parts().0);
            for rg in 0..count {
                let (one, pruned) = source.read(&ctx, Some(vec![rg]))?;
                let scan = RowGroupScan { count, df: narrowed(one)?, updated: Some(pruned) };
                parts.push(Part { name: name.clone(), region: 1, dataset: i, row_group: Some((rg, scan)), input: PartInput::Parquet(df.clone()) });
            }
            continue;
        }
        let scan = RowGroupScan { count, df: narrowed((*df).clone())?, updated: None };
        for rg in 0..count {
            parts.push(Part { name: name.clone(), region: 1, dataset: i, row_group: Some((rg, scan.clone())), input: PartInput::Parquet(df.clone()) });
        }
    }
    Ok(())
}

/// パーティションを、ワーカーで並列に処理する（spec §4.2）。OUTPUT の行は、ワーカーから送られた順に sinks に書く。
/// どこかでエラーが起きたら、ほかのワーカーも止めて、最初のエラーを返す
async fn run_workers<S: RowSink + ?Sized>(shared: &Arc<Shared>, parts: Vec<Part>, n_workers: usize, sink: &mut S) -> Result<Vec<WorkerResult>> {
    // 実行が途中で捨てられたら（Ctrl+C・エディタの停止ボタン）、ワーカーに止まる合図を出す。
    // ワーカーは別のタスクなので、待つ側が捨てられただけでは、読み終わるまで動き続けるため
    struct StopOnDrop(Arc<Shared>, bool);
    impl Drop for StopOnDrop {
        fn drop(&mut self) {
            if !self.1 {
                self.0.cancel.store(true, AtomicOrdering::Relaxed);
            }
        }
    }
    let mut guard = StopOnDrop(shared.clone(), false);
    let queue: PartQueue = Arc::new(Mutex::new(parts.into_iter().enumerate().collect::<Vec<_>>().into_iter()));
    let (tx, mut rx) = tokio::sync::mpsc::channel(n_workers * 4);
    let handles: Vec<_> = (0..n_workers)
        .map(|_| tokio::spawn(run_worker(shared.clone(), queue.clone(), tx.clone())))
        .collect();
    drop(tx);
    let mut write_error = None;
    while let Some(sent) = rx.recv().await {
        // 書き出しでエラーが起きた後も、ワーカーが止まるまで受け取り続ける（送る側を待たせないため）
        if write_error.is_some() {
            continue;
        }
        let result = match &sent {
            Sent::Rows(output, dataset, batch) => sink.rows(*output, *dataset, batch),
        };
        if let Err(e) = result {
            shared.cancel.store(true, AtomicOrdering::Relaxed);
            write_error = Some(e);
        }
    }
    let mut workers = Vec::new();
    let mut worker_error = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(w)) => workers.push(w),
            Ok(Err(e)) => {
                worker_error.get_or_insert(e);
            }
            Err(e) => {
                worker_error.get_or_insert(plan_err(format!("内部エラー（ワーカーが止まりました）: {e}")));
            }
        }
    }
    guard.1 = true; // 最後まで待った
    match worker_error.or(write_error) {
        Some(e) => Err(e),
        None => Ok(workers),
    }
}

/// 1ステップだけのスクリプトを実行する。
/// work はこの関数を抜けるとき（エラー時も含む）に削除される（出力ファイルはその前に閉じられている）
pub async fn run(program: &Program, opts: &RunOptions) -> Result<RunResult> {
    let work = WorkDir::create(opts.work_root.as_deref())?;
    let mut binds = BindStore::default();
    let mut result = run_step(program, opts, &work, &mut binds).await?;
    result.stats.insert(0, Stat::whole(work_note(&work)));
    Ok(result)
}

/// run_script の途中経過
pub enum StepEvent<'a> {
    /// ステップを始める（番号は 1 から）
    Start(usize, &'a Program),
    /// ステップを終えた
    Done(usize, RunResult),
}

/// スクリプトのステップを上から順に実行する（spec §3.1）。work は全部のステップで共有し、最後に削除する。
/// 1つでもエラーになれば、そこで止める（終わったステップの OUTPUT は残る）
pub async fn run_script(script: &Script, opts: &RunOptions, on_event: &mut (dyn FnMut(StepEvent<'_>) + Send)) -> Result<()> {
    let work = WorkDir::create(opts.work_root.as_deref())?;
    let mut note = Some(Stat::whole(work_note(&work)));
    run_script_in(script, opts, &work, &mut |event| {
        on_event(match event {
            StepEvent::Done(n, mut result) => {
                // WORK の行は最初のステップにだけ出す
                if let Some(note) = note.take() {
                    result.stats.insert(0, note);
                }
                StepEvent::Done(n, result)
            }
            start => start,
        })
    })
    .await
}

/// 用意された work の中で、スクリプトのステップを上から順に実行する（work は消さない。エディタは開いている間 work を残す）
pub async fn run_script_in(script: &Script, opts: &RunOptions, work: &WorkDir, on_event: &mut (dyn FnMut(StepEvent<'_>) + Send)) -> Result<()> {
    clean_spills(work.path()); // 前の実行を途中で止めた残り
    // 後のステップの LIB の誤り（フォルダが無いなど）も、始める前に見つける
    if let Some(last) = script.steps.last() {
        Libraries::new(&last.libnames, work.path())?;
    }
    // today() はすべてのステップで同じ日付にする（日をまたいでも変わらない）
    let opts = RunOptions { today: Some(opts.today.unwrap_or_else(local_today)), ..opts.clone() };
    let many = script.steps.len() > 1;
    let mut binds = BindStore::default();
    for (i, step) in script.steps.iter().enumerate() {
        let n = i + 1;
        if let Some(p) = &opts.progress {
            p.reset();
        }
        on_event(StepEvent::Start(n, step));
        let result = run_step(step, &opts, work, &mut binds).await.map_err(|e| {
            let message = e.message();
            // 「3行目: …」の形なら場所は分かるので、ステップの番号だけを足す
            let has_line = message.trim_start_matches(|c: char| c.is_ascii_digit()).starts_with("行目") && !message.starts_with("行目");
            match (many, has_line) {
                (false, _) => e,
                (true, true) => plan_err(format!("ステップ {n}: {message}")),
                (true, false) => plan_err(format!("ステップ {n}（{}行目の STREAM {}）: {message}", step.stream.line, step.stream.dataset)),
            }
        })?;
        // 参照データの表などをディスクに置いたファイルは、もう使わないので次のステップの前に消す
        clean_spills(work.path());
        on_event(StepEvent::Done(n, result));
    }
    Ok(())
}

/// work の中の、ステップが終わって使わなくなった中間ファイル（lookup::disk_path の _spill_*.arrow）を消す
fn clean_spills(work: &Path) {
    let Ok(entries) = std::fs::read_dir(work) else { return };
    for path in entries.flatten().map(|e| e.path()) {
        let is_spill = path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("_spill_") && n.ends_with(".arrow"));
        if is_spill {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// 統計の WORK の行
fn work_note(work: &WorkDir) -> String {
    match work.cleaned() {
        0 => format!("WORK: {}（実行終了時に削除）", work.path().display()),
        n => format!("WORK: {}（実行終了時に削除。前の実行の残りの作業フォルダ {n} 個を消しました）", work.path().display()),
    }
}

/// バインド変数の置き場（work の下の bind フォルダ）
pub(crate) fn bind_dir(work: &WorkDir) -> PathBuf {
    work.path().join(crate::parser::BIND_LIB)
}

/// 1ステップを、用意された work の中で実行する
async fn run_step(program: &Program, opts: &RunOptions, work: &WorkDir, binds: &mut BindStore) -> Result<RunResult> {
    // Box::pin: ステップの実行の中身は大きいので、スタックに置かない（呼ぶ側のスタックを使い切らないように）
    let mut result = Box::pin(run_step_bound(program, opts, work, binds)).await;
    if program.stream.append {
        // 行を足すステップ: 「空の 1 行」の置き場を片づけ、統計の「STREAM 置き場」を、書いたとおりの「APPEND 足す先」に直す
        let (seed, file) = append_seed(program, work);
        let _ = std::fs::remove_file(file);
        if let Ok(r) = &mut result {
            let (from, to) = (format!("STREAM {seed}"), format!("APPEND {}", program.stream.dataset));
            // 「空の 1 行を 1 行処理」は、出さない（足した行の数は、INSERT の統計に出る）
            let once = format!("{from}: 1 行処理");
            r.stats.retain(|s| s.text != once);
            for s in &mut r.stats {
                s.title = s.title.replace(&from, &to);
                s.text = s.text.replace(&from, &to);
            }
        }
    }
    let mut result = result?;
    // ステップが bind.名前 を変えたかもしれないので、読み直す。変わっていれば、どの変数が変わったかを統計で知らせる
    binds.load(&bind_dir(work)).await?;
    for name in binds.commit(program.stream.line) {
        result.stats.push(Stat::new(program.stream.line, "bind", format!("バインド変数 @{name} の値が変わりました（今の値は、STREAM bind.{name}; で読めます）")));
    }
    Ok(result)
}

/// 行を足すステップの「空の 1 行」の置き場: (work のデータセットの名前, そのファイル)
fn append_seed(program: &Program, work: &WorkDir) -> (String, PathBuf) {
    let member = format!("_append_{}", program.stream.line);
    (format!("{}.{member}", crate::library::WORK), work.path().join(format!("{member}.parquet")))
}

/// 行を足すステップ（APPEND データセット; で始めたステップ。リファレンス 6章）を、ふつうのステップの形にする:
/// - 入力は、足す先と同じ列の、どの列も NULL の 1 行（work に置く。ステップは 1 回だけ回る）
/// - INSERT; は、足す先の列の全部を、足す先に足す文。足した後、足す先の列を NULL に戻す（次の空の行に移る）
async fn seed_append_step(program: &Program, libs: &Libraries, work: &WorkDir) -> Result<Program> {
    let fe = &program.stream;
    let at = |m: String| plan_err(format!("{}行目: APPEND {}: {m}", fe.line, fe.dataset));
    const ONLY: &str = "行を足せるのは、Parquet のデータセット（手元と S3。HIVE のライブラリのものも）・CSV・DB の表だけです";
    // DB の表に足すか（値を入れなかった列は、送らない）
    let mut db = false;
    const NOT_YET: &str = "行を足せるのは、今あるデータセットだけです（列の形を、足す先から決めます）。初めは OUTPUT で作ります";
    if resolve_sys(&fe.dataset)?.is_some() {
        return Err(at(ONLY.to_string()));
    }
    // 読むだけのライブラリには、足せない（足す先を調べる前に断る。DB なら、つなぐ前）
    libs.check_access(&fe.dataset, true, &format!("APPEND {}", fe.dataset)).map_err(|e| plan_err(format!("{}行目: {}", fe.line, e.message())))?;
    // HIVE のライブラリのデータセット: ファイルの列（Parquet のファイル 1 つから）の後ろに、分ける列（フォルダの名前から）。
    // 分ける列は、文字列にする（フォルダの名前に書く文字そのもの。01 と 1 を取り違えない）
    let with_partitions = |file: &Schema, layout: &crate::hive::Layout| -> SchemaRef {
        let mut fields: Vec<datafusion::arrow::datatypes::Field> = file.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.retain(|f| !layout.partitions.iter().any(|(name, _)| crate::names::same(name, f.name())));
        fields.extend(layout.partitions.iter().map(|(name, _)| datafusion::arrow::datatypes::Field::new(name, DataType::Utf8, true)));
        Arc::new(Schema::new(fields))
    };
    let hive_lib = fe.dataset.split_once('.').is_some_and(|(lib, _)| libs.is_hive(lib));
    // CSV のライブラリのデータセット（ファイルが無ければ、エラーが返る）
    let csv_target = match libs.csv_member(&fe.dataset) {
        Ok(found) => found,
        Err(_) => return Err(at(format!("データセットが、まだありません。{NOT_YET}"))),
    };
    // 足す先の列（ファイルに書いてある形のまま）
    let target: SchemaRef = if let Some((def, csv)) = csv_target {
        // CSV: 今ある見出しの列（見出しの無い書き方なら 列1・列2…）。どの列も文字列（CSV_W・CSV_A で読むときと同じ）
        let names = crate::csv::header_columns(&csv, &def).map_err(&at)?;
        Arc::new(Schema::new(names.iter().map(|n| datafusion::arrow::datatypes::Field::new(n, DataType::Utf8, true)).collect::<Vec<_>>()))
    } else if let Some((s3, member)) = libs.hive_remote(&fe.dataset) {
        // S3 の HIVE: 一覧から分け方を調べ、ファイル 1 つの目次だけを読む
        let keys = s3.folder_keys(member);
        let not_yet = || at(format!("データセットが、まだありません（探した場所: {}）。{NOT_YET}", s3.folder_url(member)));
        let Some(sample) = crate::hive::sample_key(&keys) else { return Err(not_yet()) };
        let layout = crate::hive::scan_keys(&keys, &fe.dataset)?;
        let Some(existing) = s3.existing(&format!("{}{sample}", s3.folder_key(member))).await? else { return Err(not_yet()) };
        let meta = existing.metadata.file_metadata();
        let file = datafusion::parquet::arrow::parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata()).map_err(|e| at(e.to_string()))?;
        if let Ok(folder) = libs.check_access(&fe.dataset, true, "").and_then(|_| libs.output_path(&fe.dataset, true, &[])) {
            crate::partition_out::like_for(&folder, Arc::new(file.clone()));
        }
        with_partitions(&file, &layout)
    } else if hive_lib {
        let layout = match libs.hive_member(&fe.dataset) {
            Ok(Some(dir)) => crate::hive::scan(&dir, &fe.dataset)?,
            _ => return Err(at(format!("データセットが、まだありません。{NOT_YET}"))),
        };
        let Some(sample) = &layout.sample else { return Err(at(format!("データセットが、まだありません。{NOT_YET}"))) };
        let file = std::fs::File::open(sample).map_err(|e| at(format!("{} を開けません: {e}", sample.display())))?;
        let file = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| at(e.to_string()))?.schema().clone();
        if let Ok(folder) = libs.check_access(&fe.dataset, true, "").and_then(|_| libs.output_path(&fe.dataset, true, &[])) {
            crate::partition_out::like_for(&folder, file.clone());
        }
        with_partitions(&file, &layout)
    } else if let Some((s3, member)) = libs.remote(&fe.dataset) {
        // S3 のオブジェクト: 目次だけを読む（中身は降ろさない）
        let Some(existing) = s3.existing(&s3.key(member)).await? else {
            return Err(at(format!("データセットが、まだありません（探した場所: {}）。{NOT_YET}", s3.url(member))));
        };
        let meta = existing.metadata.file_metadata();
        Arc::new(datafusion::parquet::arrow::parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata()).map_err(|e| at(e.to_string()))?)
    } else if let Member::Db { def } = libs.resolve_input(&fe.dataset)? {
        // DB の表: 列の名前と型を、DB に聞く（読むときと同じ型）
        let Some(def) = crate::db_in::load_def(&def)? else { return Err(at(ONLY.to_string())) };
        db = true;
        Arc::new(Schema::new(def.columns.iter().map(|c| datafusion::arrow::datatypes::Field::new(&c.name, bind_type(c.ty), true)).collect::<Vec<_>>()))
    } else {
        let path = match libs.resolve_input(&fe.dataset)? {
            Member::Parquet(path) if path.exists() => path,
            Member::Parquet(path) => return Err(at(format!("データセットが、まだありません（探した場所: {}）。{NOT_YET}", path.display()))),
            _ => return Err(at(ONLY.to_string())),
        };
        let file = std::fs::File::open(&path).map_err(|e| at(format!("{} を開けません: {e}", path.display())))?;
        datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| at(e.to_string()))?.schema().clone()
    };
    let fields: Vec<datafusion::arrow::datatypes::Field> = target.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect();
    let columns: Vec<String> = fields.iter().map(|f| f.name().clone()).collect();
    let arrays: Vec<ArrayRef> = fields.iter().map(|f| datafusion::arrow::array::new_null_array(f.data_type(), 1)).collect();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|e| at(e.to_string()))?;
    let (seed, seed_file) = append_seed(program, work);
    let out = std::fs::File::create(&seed_file).map_err(|e| at(format!("{} を作れません: {e}", seed_file.display())))?;
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(out, schema, None).map_err(|e| at(e.to_string()))?;
    writer.write(&batch).map_err(|e| at(e.to_string()))?;
    writer.close().map_err(|e| at(e.to_string()))?;

    fn rewrite(stmts: &mut Vec<Stmt>, columns: &[String]) {
        let mut i = 0;
        while i < stmts.len() {
            match &mut stmts[i] {
                Stmt::If(s) => {
                    rewrite(&mut s.then, columns);
                    rewrite(&mut s.else_, columns);
                }
                Stmt::ForEach(f) => rewrite(&mut f.body, columns),
                Stmt::Iterate(it) => rewrite(&mut it.body, columns),
                Stmt::Output(o) if o.insert => {
                    o.keep = columns.to_vec();
                    o.names = columns.to_vec();
                }
                _ => {}
            }
            i += 1;
        }
    }
    // DB の表: ステップの中で 1 度も値を入れていない列は、送らない（DB の側の既定の値・自動の番号になる）。
    // 列 = null; と書いた列は、NULL を送る
    let columns = if db {
        let mut names = Vec::new();
        assigned(&program.stream.body, &mut names);
        let sent: Vec<String> = columns.into_iter().filter(|c| names.iter().any(|n| crate::names::same(n, c))).collect();
        if sent.is_empty() {
            return Err(at("値を入れた列がありません（表の列に、1つは値を入れてから INSERT; します）".to_string()));
        }
        sent
    } else {
        columns
    };
    let mut p = program.clone();
    p.stream.dataset = seed.clone();
    p.stream.datasets = vec![crate::parser::DatasetItem::Name(seed)];
    rewrite(&mut p.stream.body, &columns);
    Ok(p)
}

/// ステップの中で値を入れている変数の名前（代入・LOOKUP・FOREACH・RECALL など。何度も出てくることがある）
fn assigned(stmts: &[Stmt], out: &mut Vec<String>) {
    for stmt in stmts {
        match stmt {
            Stmt::Assign(a) | Stmt::AddAssign(a) => out.push(a.target.clone()),
            Stmt::Increment(i) => out.push(i.target.clone()),
            Stmt::Lookup(l) => out.extend(l.var_names.iter().cloned().chain(l.in_flag.clone())),
            Stmt::Recall(r) => out.extend(r.var.iter().cloned().chain(r.in_flag.clone())),
            Stmt::If(s) => {
                assigned(&s.then, out);
                assigned(&s.else_, out);
            }
            Stmt::ForEach(f) => {
                out.extend(f.spec.var_names.iter().cloned().chain(f.spec.in_flag.clone()));
                assigned(&f.body, out);
            }
            Stmt::Iterate(it) => {
                out.push(it.var.clone());
                assigned(&it.body, out);
            }
            Stmt::Output(_) | Stmt::GroupBy(_) => {}
        }
    }
}

/// UPDATE 文の変える列を決める（リファレンス 7.1）: ステップの中で値を入れた変数のうち、データセットの列のもの。drop= の列は除く。
/// 値を入れていない列は、今の値のままなので、書かない（全部の列を書いても、結果は同じ）。
/// 更新できないデータセット（CSV・DB・S3 など）なら何もしない（この後の、出力先の確かめが知らせる）
fn set_update_columns(program: &Program, libs: &Libraries) -> Result<Program> {
    use crate::names::same;
    let mut p = program.clone();
    let fe = &program.stream;
    if resolve_sys(&fe.dataset)?.is_some() || libs.remote(&fe.dataset).is_some() {
        return Ok(p);
    }
    let path = match libs.resolve_input(&fe.dataset) {
        Ok(Member::Parquet(path)) if path.exists() => path,
        _ => return Ok(p),
    };
    let file = std::fs::File::open(&path).map_err(|e| plan_err(format!("{} を開けません: {e}", path.display())))?;
    let schema = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)?.schema().clone();
    let columns: Vec<&String> = schema.fields().iter().map(|f| f.name()).collect();
    let mut names = Vec::new();
    assigned(&fe.body, &mut names);
    // 値を入れた列: (変数, 列)。列ごとの変数は、STREAM の keep=(列 -> 変数) で付けた名前。無ければ列と同じ名前
    let mut changed: Vec<(String, String)> = Vec::new();
    let mut unread: Vec<&String> = Vec::new();
    for column in &columns {
        let read = fe.var.iter().position(|c| same(c, column));
        let var = read.map_or(*column, |i| &fe.var_names[i]);
        if names.iter().any(|n| same(n, var)) {
            changed.push((var.clone(), column.to_string()));
            if (!fe.var.is_empty() && read.is_none()) || fe.drop.iter().any(|c| same(c, column)) {
                unread.push(column);
            }
        }
    }
    fn each(stmts: &mut [Stmt], f: &mut dyn FnMut(&mut Output) -> Result<()>) -> Result<()> {
        for stmt in stmts {
            match stmt {
                Stmt::If(s) => {
                    each(&mut s.then, f)?;
                    each(&mut s.else_, f)?;
                }
                Stmt::ForEach(s) => each(&mut s.body, f)?,
                Stmt::Iterate(s) => each(&mut s.body, f)?,
                Stmt::Output(o) if o.update && !o.delete => f(o)?,
                _ => {}
            }
        }
        Ok(())
    }
    let list = || columns.iter().map(|c| c.as_str()).collect::<Vec<_>>().join(", ");
    each(&mut p.stream.body, &mut |o| {
        let line = o.line;
        let dropped = std::mem::take(&mut o.drop);
        // drop= に書くのは、列の名前（STREAM の keep= で付け替えた列は、変数の名前でもよい）
        for name in &dropped {
            if !columns.iter().any(|c| same(c, name)) && !fe.var_names.iter().any(|v| same(v, name)) {
                return Err(plan_err(format!("{line}行目: UPDATE の drop=: 列「{name}」が、データセットにありません（ある列: {}）", list())));
            }
        }
        let kept: Vec<&(String, String)> = changed.iter().filter(|(v, c)| !dropped.iter().any(|d| same(d, c) || same(d, v))).collect();
        if kept.is_empty() {
            return Err(plan_err(format!("{line}行目: UPDATE: 変える列がありません（ステップの中で、データセットの列に値を入れてから UPDATE; と書きます。ある列: {}）", list())));
        }
        // 読んでいない列は、値を入れなかった行で NULL になってしまうので、止める
        if let Some((_, c)) = kept.iter().find(|(_, c)| unread.iter().any(|u| *u == c)) {
            return Err(plan_err(format!(
                "{line}行目: UPDATE: 列「{c}」に値を入れていますが、STREAM で読んでいません（値を入れなかった行が NULL になってしまいます。STREAM の keep= / drop= を直して読むか、更新しないなら UPDATE drop={c}; と書きます）"
            )));
        }
        let row = crate::update::ROW_COLUMN.to_string();
        o.keep = kept.iter().map(|(v, _)| v.clone()).chain([row.clone()]).collect();
        o.names = kept.iter().map(|(_, c)| c.clone()).chain([row]).collect();
        Ok(())
    })?;
    Ok(p)
}

async fn run_step_bound(program: &Program, opts: &RunOptions, work: &WorkDir, binds: &mut BindStore) -> Result<RunResult> {
    // バインド変数（@名前）は、ステップを始めるときの値の定数に置き換える（where= の絞り込みも、定数と同じに効く）
    binds.keep_versions = opts.debug.is_some();
    binds.declare(&program.binds, &bind_dir(work), opts.keep_binds).await?;
    binds.load(&bind_dir(work)).await?;
    binds.sync();
    let opts = &RunOptions { bind_versions: Arc::new(binds.versions.clone()), ..opts.clone() };
    let mut bound = program.clone();
    let bind_notes = binds.apply(&mut bound)?;
    if let Some(p) = &opts.progress {
        p.set_aliases(binds.aliases());
    }
    if let Some(live) = &bound.stream.live {
        // LIVE; のステップ: 読むデータセットがまだ無くても、置かれるのを待つ
        if opts.debug.is_some() {
            return Err(plan_err(format!("{}行目: LIVE; のステップはデバッグできません（RUN; に変えると、今あるデータで試せます）", program.stream.end_line)));
        }
        return live::run_live(&bound, opts, live, work, live::LiveInput { reader: program, binds }).await;
    }
    if bound.stream.datasets.is_empty() {
        // STREAM のデータセットが、空のバインド変数だけだった: 読む物が無いので実行しない（バインド変数は、変わらない）
        let fe = &program.stream;
        let title = format!("STREAM {}", fe.dataset);
        let stats = vec![Stat::new(fe.line, &title, format!("{title}: バインド変数が空で、読むデータセットが無いので、このステップは実行しませんでした"))];
        return Ok(RunResult { written: Vec::new(), stats, pandora: Pandora::default() });
    }
    let program = &bound;
    // today() は実行を始めたときの日付で固定する（全行で同じ値。リファレンス 9章）
    let today = opts.today.unwrap_or_else(local_today);
    let mut owned = program.clone();
    let uses_today = replace_today(&mut owned, today);
    let program = &owned;
    let started = Instant::now();
    let libs = Libraries::open(&program.libnames, work.path()).await?;
    // 行を足すステップ（APPEND データセット; … INSERT; … RUN;）: 足す先と同じ列の、空の 1 行を入力にする
    let seeded;
    let program = if program.stream.append {
        seeded = seed_append_step(program, &libs, work).await?;
        &seeded
    } else {
        program
    };
    // 名前の頭で選んだステップ（STREAM ライブラリ.名前の頭:）: 統計の見出しは、読むデータセットの名前にする（バインド変数のときと同じ）
    let named;
    let program = if program.stream.live.is_none() && program.stream.datasets.iter().any(|d| matches!(d, DatasetItem::Prefix { .. })) {
        let mut p = program.clone();
        let names = dataset_list::expand(&p.stream.datasets, &libs, p.stream.line, &mut Pandora::default())?;
        if !names.is_empty() {
            p.stream.dataset = names.join(" ");
        }
        named = p;
        &named
    } else {
        program
    };
    // UPDATE 文: 変える列を決める
    let updated;
    let program = if has_update_stmt(program) {
        updated = set_update_columns(program, &libs)?;
        &updated
    } else {
        program
    };
    let fe = &program.stream;
    let mut pandora = Pandora::default();
    // 値が2個以上あるバインド変数を、in ( ) の外で使った: 使うのは1番目の値だけなので、知らせる
    for n in bind_notes {
        let what = if n.dataset {
            format!("バインド変数 @{0} にはデータセットが {1} 個入っていますが、ここで書き出す先は 1 番目のデータセットだけです（何個も続けて使えるのは、STREAM ライブラリ名.@{0}; で読むときだけです）", n.name, n.count)
        } else {
            format!("バインド変数 @{0} には値が {1} 個ありますが、ここで使うのは 1 番目の値だけです（全部の値と比べるなら in (@{0}) と書きます）", n.name, n.count)
        };
        pandora.add(n.line, &n.stmt, &what, || format!("1 番目の{}は {}", if n.dataset { "データセット" } else { "値" }, n.first));
    }
    crate::expr::take_notes(); // 前の実行の残り（エラーで止まった場合）を捨てる

    // 外周の入力のデータセット名（spec §4.1）。何個も並べたときと、バインド変数から来た名前に無いものがあるときは、読むものを決める
    let single = match fe.datasets.as_slice() {
        [DatasetItem::Name(_)] => true,
        [DatasetItem::Bound { name, .. }] => dataset_list::exists(&libs, name)?,
        _ => false,
    };
    let input_names: Vec<String> = if single {
        vec![fe.dataset.clone()]
    } else {
        dataset_list::expand(&fe.datasets, &libs, fe.line, &mut pandora)?
    };
    set_rownum(&libs, fe, &input_names)?;
    if input_names.is_empty() {
        // バインド変数に入っている名前・前方一致に合う名前のデータセットが、1つも無かった: 読む物が無いので実行しない
        // （バインド変数の、飛ばした名前は、パンドラの箱に入っている）
        let title = format!("STREAM {}", fe.dataset);
        let stats = vec![Stat::new(fe.line, &title, format!("{}: 読むデータセットが 1 つも在りません（名前の合うデータセットが、まだ置かれていません）。このステップは実行しませんでした", title.trim_end_matches(':')))];
        return Ok(RunResult { written: Vec::new(), stats, pandora });
    }
    // バインド変数に 2 個以上入っているとき（構文の段階では、何個か分からない）: 直す・版を選ぶのは、1 つのデータセットだけ
    if fe.datasets.len() > 1 && (has_update_stmt(program) || fe.version.is_some()) {
        let what = if fe.version.is_some() { "version= で版を選べる" } else { "UPDATE・DELETE で直せる" };
        return Err(plan_err(format!("{}行目: STREAM {}: {what}のは、STREAM で読むデータセットが 1 つのときだけです（バインド変数に {} 個入っています）", fe.line, fe.dataset, fe.datasets.len())));
    }
    let (out_targets, out_index, group_targets, input_ids, out_appends) = check_outputs(program, &libs, &input_names)?;
    // 入力と同じファイルに書き出すなら、統計に添える（spec §9）
    let replaced = |path: &Path| if input_ids.contains(&path_identity(path)) { "（入力を置き換えました）" } else { "" };
    // 統計に出す書き先（S3 に上げるものは、上げる先）
    let shown_target = |path: &Path| {
        if let Some(db) = crate::db_out::target(path) {
            return crate::db_out::shown(&db);
        }
        if let Some(real) = crate::update::target(path) {
            return real.0.display().to_string();
        }
        libs.staged_target(path).unwrap_or_else(|| path.display().to_string())
    };

    // ファイルは、決めた範囲のまま読む（行の順番を、実行のたびに同じにする。ordered_stream の説明）
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false)
        .set_bool(STEALING, false);
    let ctx = SessionContext::new_with_config(config);
    // S3 のライブラリ: 数える係を通した接続を、バケットごとに DataFusion に登録する
    for s3 in libs.remotes() {
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse(s3.bucket_url())?;
        ctx.register_object_store(url.as_ref(), s3.store.clone());
    }
    let mut stats = Vec::new();
    if uses_today {
        stats.push(Stat::whole(format!("today() = {}", crate::date::format_ymd(today))));
    }

    // 1. 準備: 入力・参照データを開き、PDV をコンパイルする。
    //    仮想データセット（sys.*）はファイルを開かず、Parquet は開いてスキーマを読む
    // UPDATE 文があるステップ: 入力を、行番号つきで読む（どの行を更新するかを覚えるため。出力先の確かめで、手元の Parquet と分かっている）
    let updating = has_update_stmt(program);
    let with_row_number;
    let program = if updating && !program.stream.var.is_empty() {
        // STREAM に keep= があっても、行番号は読む
        let mut p = program.clone();
        p.stream.var.push(crate::update::ROW_COLUMN.to_string());
        p.stream.var_names.push(crate::update::ROW_COLUMN.to_string());
        with_row_number = p;
        &with_row_number
    } else if let (Some(row), false) = (&program.stream.rownum, program.stream.var.is_empty()) {
        // STREAM に keep= があっても、rownum= の変数は読む
        let mut p = program.clone();
        p.stream.var.push(row.clone());
        p.stream.var_names.push(row.clone());
        with_row_number = p;
        &with_row_number
    } else {
        program
    };
    let fe = &program.stream;
    if let (true, Some(v)) = (updating, fe.version) {
        return Err(plan_err(format!("{}行目: STREAM {}: version={v} で前の版を読みながら、UPDATE・DELETE はできません（更新は、最新の姿に対して行います）", fe.line, fe.dataset)));
    }
    let input = if updating {
        let df = read_dataset_with(&ctx, &libs, &fe.dataset, true).await?;
        let schema = with_origins(&ctx, &libs, &fe.dataset, df.schema().as_arrow().clone()).await;
        Source::Parquet(Box::new(df), schema)
    } else if let Some(version) = fe.version {
        // version=: その版の時点の姿を読む（手元の Parquet だけ。リファレンス 7章）
        let at = |m: String| plan_err(format!("{}行目: STREAM {} の version=: {m}", fe.line, fe.dataset));
        const ONLY: &str = "版を選んで読めるのは、手元の Parquet のデータセットだけです";
        if resolve_sys(&fe.dataset)?.is_some() || libs.remote(&fe.dataset).is_some() {
            return Err(at(ONLY.to_string()));
        }
        let path = match libs.resolve_input(&fe.dataset)? {
            Member::Parquet(path) if path.exists() => path,
            Member::Parquet(path) => return Err(plan_err(format!("データセット「{}」が見つかりません（探した場所: {}）", fe.dataset, path.display()))),
            _ => return Err(at(ONLY.to_string())),
        };
        let source = crate::update::Source::open(&path, Some(version), false).map_err(|e| at(e.message().to_string()))?;
        note_updates(&libs, &fe.dataset, &source);
        let df = source.read(&ctx, None)?.0;
        let schema = with_origins(&ctx, &libs, &fe.dataset, df.schema().as_arrow().clone()).await;
        Source::Parquet(Box::new(df), schema)
    } else if single {
        open_source(&ctx, &libs, &fe.dataset, opts).await?
    } else {
        let df = read_dataset(&ctx, &libs, &input_names[0]).await?;
        let schema = with_origins(&ctx, &libs, &input_names[0], df.schema().as_arrow().clone()).await;
        Source::Parquet(Box::new(df), schema)
    };
    let source_specs = source_specs(program);
    let mut sources: Vec<Source> = Vec::new();
    for (spec, _) in &source_specs {
        sources.push(open_source(&ctx, &libs, &spec.dataset, opts).await?);
    }
    let source_schemas: Vec<SourceSchema> = sources.iter().map(Source::schema).collect();
    // 列名を、大文字小文字を区別せずに本当の列名に直す（spec §3.2）。以降はこのスクリプトを使う
    let (resolved, case_notes) = resolve_columns(program, &input.schema(), &source_schemas)?;
    note_cases(&case_notes, &mut pandora);
    let program = &resolved;
    let fe = &program.stream;
    let source_specs = self::source_specs(program);
    let mut plan = compile(program, input.schema(), &source_schemas)?;
    // コンパイルのときに分かった注意（ベクトルの出自が分からないまま比べている、など）
    for (line, text) in &plan.notes {
        stats.push(Stat::new(*line, "ベクトルの出自", text.clone()));
    }
    merge_outputs(&mut plan, &out_targets, &out_index)?;

    // 外に何も残さないステップ（OUTPUT が無い、または出力先がすべて _NULL_）は、動かしても何も変わらないので動かさない。
    // 書き方の確かめ（ここまでのコンパイル）は済ませてある。動かさなかったことは、統計で必ず知らせる
    if group_targets.is_empty() && out_targets.iter().all(|(name, _)| crate::parser::is_null_output(name)) {
        let why = if fe.append && out_targets.is_empty() {
            "INSERT がありません"
        } else if out_targets.is_empty() {
            "OUTPUT がありません"
        } else {
            "出力先がすべて _NULL_ です"
        };
        let title = format!("STREAM {}", fe.dataset);
        stats.push(Stat::new(fe.line, &title, format!("{title}: このステップは、外に残すものが無いので実行しませんでした（{why}）")));
        return Ok(RunResult { written: Vec::new(), stats, pandora });
    }

    // 外周の入力: Parquet はファイルごとのパーティション、仮想データセットは最初に作った行（リファレンス 17章）
    let mut input_vstats = VStats::default();
    let read_started = Instant::now();
    let mut parts: Vec<Part> = Vec::new();
    let mut n_row_groups = 0usize;
    let mut total_columns = 0usize; // 入力の列の数
    // parallel=rowgroup で、Row Group が 1 個以下のため分けずに読んだデータセット
    let mut single_rg: Vec<String> = Vec::new();
    match input {
        Source::Parquet(df, _) => {
            let mut dfs = vec![df];
            for name in &input_names[1..] {
                let df = read_dataset(&ctx, &libs, name).await?;
                check_same_columns(&mut plan, fe, &input_names[0], name, df.schema().as_arrow())?;
                note_file_cases(fe, name, df.schema().as_arrow(), &mut pandora);
                dfs.push(Box::new(align_columns(df, &plan)?));
            }
            // 使わない列は読まない（デバッグでは、止まったときに全部の値を見られるように、全部読む）
            total_columns = dfs[0].schema().fields().len();
            if opts.debug.is_none() {
                drop_unused_inputs(&mut plan, &fe.body);
            }
            // 進み具合に出す、入力の全体の行数（ファイルの終わりの目録から。where= があると読む行が減るので、出さない）
            if let Some(p) = opts.progress.as_ref().filter(|_| fe.where_.is_none()) {
                let rows = |name: &String| match libs.resolve_input(name) {
                    Ok(crate::library::Member::Parquet(path)) => crate::catalog::parquet_size(&path).map(|(_, rows)| rows.max(0) as u64),
                    _ => None,
                };
                if let Some(total) = input_names.iter().map(rows).sum::<Option<u64>>() {
                    p.set_input_total(total);
                }
            }
            let items = input_names.iter().cloned().zip(dfs).collect();
            // 版を選んで読むときは、Row Group ごとには分けない（重ねる読み方は、分けられない）
            parquet_parts(&libs, &plan, fe.rowgroup && fe.version.is_none(), 0, items, &mut parts, &mut n_row_groups, &mut single_rg).await?;
        }
        Source::Virtual(_) => {
            parts.push(Part { name: input_names[0].clone(), region: 1, dataset: 0, row_group: None, input: PartInput::Virtual });
        }
    }
    // 並列の領域: 待ち行列の順（データセットの順、ファイルの中は Row Group の順）に 1 から番号を付ける（spec §4）
    let region_labels: Vec<String> = parts
        .iter()
        .map(|p| match &p.row_group {
            Some((rg, _)) => format!("{} の Row Group {}", p.name, rg + 1),
            None => p.name.clone(),
        })
        .collect();
    if plan.parallel {
        for (i, p) in parts.iter_mut().enumerate() {
            p.region = i as i64 + 1;
        }
    }
    let generate_time = read_started.elapsed();

    let build_started = Instant::now();
    // メモリの予算は、参照データの表と GROUPBY で分け合う（GROUPBY はさらにワーカーの数で割る。spec §6）
    let n_tables = sources.iter().filter(|s| matches!(s, Source::Parquet(..))).count();
    let consumers = (n_tables + plan.groups.len() + plan.recalls.len()).max(1);
    let table_spill = SpillConfig { dir: work.path().to_path_buf(), budget: opts.memory_budget.bytes / consumers, max_keys: opts.table_key_limit };
    let tables = build_tables(&source_specs, sources, &table_spill, opts, &mut stats, &mut pandora).await?;
    if let Some(p) = &opts.progress {
        p.rows();
    }
    let build_time = build_started.elapsed();

    let mut sinks: Vec<OutputSink> = Vec::new();
    for (((name, path), cols), append) in out_targets.into_iter().zip(&plan.outputs).zip(out_appends) {
        let schema = RowBuffer::for_output(&plan, cols).schema;
        let open = if append { OutputWriter::append_or_create } else { OutputWriter::create };
        let writer = if crate::parser::is_null_output(name) {
            None
        } else {
            // S3 の今あるオブジェクトに足すときは、足す分だけを手元に書く
            let remote = if append { Box::pin(libs.open_remote_append(&path, &schema)).await.map_err(|e| at_line(cols.line, e))? } else { None };
            let mut writer = match remote {
                Some(writer) => writer,
                None => open(path, schema).map_err(|e| at_line(cols.line, e))?,
            };
            if cols.insert {
                writer.set_inserted();
            }
            Some(writer)
        };
        sinks.push(OutputSink { name, spec: cols.spec.clone(), writer, discarded: 0, write_time: Duration::ZERO, progress: opts.progress.clone() });
    }
    if let Some(p) = &opts.progress {
        p.set_outputs(sinks.iter().map(|s| s.name.to_string()));
    }

    // 2. パーティション（ファイル）ごとにワーカーで並列に処理する（spec §4.2）。
    //    OUTPUT の行は、ワーカーから送られた順に書き出す（順番は保証しない）
    let parallel_started = Instant::now();
    let n_parts = parts.len();
    let n_datasets = input_names.len();
    // parallel=file のときだけ並列にする（spec §4）。無ければ並びの順に1本で読む
    let n_workers = if plan.parallel && opts.debug.is_none() { opts.threads.max(1).min(n_parts).max(1) } else { 1 };
    // parallel= が無くても、行どうしが無関係なら（RECALL が無い）、読んだバッチを複数のスレッドに配って処理する。
    // 出力の行の順番は変わらない（spec の「速さの調べ直し」の案 C）。
    // デバッガ・仮想データセットの入力は、今のまま1本
    let row_threads = if opts.row_parallel
        && !plan.parallel
        && opts.debug.is_none()
        && plan.recalls.is_empty()
        && plan.input_vcall.is_none()
    {
        opts.threads.max(1)
    } else {
        1
    };
    // 途中の集計などを同時に持つ数（メモリの予算を分ける）
    let holders = n_workers.max(row_threads);
    // 実数の sum= / mean= がある GROUPBY（並列では最後の桁が変わりうるので、統計で知らせる）
    let float_sums: Vec<bool> = plan
        .groups
        .iter()
        .map(|g| g.aggs.iter().any(|a| matches!(a.func, AggFunc::Sum | AggFunc::Mean) && plan.vars[a.slot].kind == Kind::Float))
        .collect();
    if let Some(d) = &opts.debug {
        d.begin(&plan.stmts, &plan.vars, today, fe.line, fe.end_line, &opts.bind_versions);
    }
    let debug = opts.debug.clone().map(|d| {
        let names: Vec<&str> = group_targets.iter().map(|(name, _)| *name).collect();
        (d, fe.end_line, Arc::new(table_infos(&plan, &source_specs, &tables, &names)))
    });
    if let Some(p) = &opts.progress {
        // GROUPBY 1つが使ってよいメモリ（ワーカーごとの分を足したもの）
        p.set_groups(group_targets.iter().map(|(name, _)| (name.to_string(), opts.memory_budget.bytes / consumers)));
        if !plan.recalls.is_empty() {
            p.set_recall(opts.memory_budget.bytes / consumers * plan.recalls.len());
        }
    }
    let shared = Arc::new(Shared {
        n_sources: source_specs.len(),
        pre_near: pre_nears(&plan, &tables, opts.debug.is_some()),
        progress: opts.progress.clone(),
        plan,
        tables,
        vds_limit: opts.vds_row_limit,
        vds_cache_rows: opts.vds_cache_rows,
        pass_through: opts.pass_through,
        group_spill: SpillConfig {
            dir: work.path().to_path_buf(),
            budget: opts.memory_budget.bytes / consumers / holders,
            max_keys: opts.table_key_limit,
        },
        recall_spill: SpillConfig {
            dir: work.path().to_path_buf(),
            budget: opts.memory_budget.bytes / consumers / holders,
            max_keys: opts.table_key_limit,
        },
        fe_line: fe.line,
        where_label: format!("STREAM {} where=", fe.dataset),
        read_label: format!("STREAM {}", fe.dataset),
        name_in_errors: !single,
        readers: n_workers,
        cancel: AtomicBool::new(false),
        keep_recall: false,
        recall_carry: Mutex::new(None),
        debug,
        row_threads,
    });
    let workers = run_workers(&shared, parts, n_workers, sinks.as_mut_slice()).await?;
    let parallel_time = parallel_started.elapsed();
    let plan = &shared.plan;

    // ワーカーの結果を合わせる。パンドラの箱は、データセットの順に合わせる（毎回同じ表示にするため）
    let mut vstats = vec![VStats::default(); shared.n_sources];
    let mut parts: Vec<(usize, PartResult)> = Vec::new();
    let mut recall_keys = vec![0usize; shared.plan.recalls.len()];
    let mut recall_spills = vec![0usize; shared.plan.recalls.len()];
    // 使ったメモリは、どのワーカーの表も同時にあるので足す。割合は、いちばん使ったワーカーの、ワーカーごとの予算に対するもの
    let share = opts.memory_budget.bytes / consumers;
    let used = |peaks: &[usize]| {
        let max = peaks.iter().max().copied().unwrap_or(0);
        (peaks.iter().sum::<usize>() as u64, max as f64 / shared.group_spill.budget.max(1) as f64)
    };
    let mut recall_memory: Vec<Vec<usize>> = vec![Vec::new(); shared.plan.recalls.len()];
    let mut recall_by_count = vec![false; shared.plan.recalls.len()];
    let mut recall_tables: Vec<Vec<Option<ConflictKeys>>> = Vec::new();
    let mut group_lists: Vec<Vec<AggTable>> = Vec::new();
    for mut w in workers {
        recall_tables.push(std::mem::take(&mut w.recall_tables));
        for (n, k) in recall_keys.iter_mut().zip(&w.recall_keys) {
            *n += k;
        }
        for (n, k) in recall_spills.iter_mut().zip(&w.recall_spills) {
            *n += k;
        }
        for (peaks, k) in recall_memory.iter_mut().zip(&w.recall_memory) {
            peaks.push(*k);
        }
        for (b, k) in recall_by_count.iter_mut().zip(&w.recall_by_count) {
            *b |= k;
        }
        group_lists.push(w.groups);
        group_lists.extend(w.hand_groups);
        for (s, other) in vstats.iter_mut().zip(&w.vstats) {
            s.merge(other);
        }
        parts.extend(w.parts);
    }
    parts.sort_by_key(|(i, _)| *i);
    let merge_started = Instant::now();
    let group_memory: Vec<(u64, f64)> = (0..plan.groups.len()).map(|i| used(&group_lists.iter().map(|w| w[i].peak).collect::<Vec<_>>())).collect();
    let groups = merge_groups(group_lists, holders)?;
    let merge_time = merge_started.elapsed();
    let (mut rows_read, mut rows, mut read_time, mut loop_time) = (0usize, 0usize, generate_time, Duration::ZERO);
    let mut bytes_read = 0u64;
    // データセットごとの読み込み行数（parallel=rowgroup では Row Group の分を足す）
    let mut per_dataset: Vec<usize> = vec![0; input_names.len()];
    let mut pruned = 0usize;
    let mut first_response: Option<Duration> = None;
    for (_, p) in parts {
        first_response = first_response.or(p.first_response);
        pandora.merge(p.pandora);
        rows_read += p.rows_read;
        bytes_read += p.bytes_read;
        rows += p.rows;
        read_time += p.read_time;
        loop_time += p.loop_time;
        per_dataset[p.dataset] += p.rows_read;
        pruned += p.pruned;
        if let Some(v) = &p.input_vstats {
            input_vstats.merge(v);
        }
    }

    let ds = &fe.dataset;
    let stream_title = format!("STREAM {ds}");
    // where= の受け渡しの統計は Parquet のときだけ（仮想データセットは作った行数と範囲の指定を出す。spec §3A.4）
    if let Some(vc) = &plan.input_vcall {
        stats.push(vc.stats_line(&input_vstats));
    } else if fe.where_.is_some() {
        stats.push(where_stat(fe.line, &format!("STREAM {ds}"), plan.pushed_where.as_ref(), plan.where_.is_some(), fe.where_.as_ref()));
    }
    let mut vcalls = Vec::new();
    collect_vcalls(&plan.stmts, &mut vcalls);
    // 変数の並びの繰り返し（of ...）の本体は回の数だけ並ぶので、同じ番号は1回だけ表示する
    let mut shown = std::collections::HashSet::new();
    for (index, vc) in vcalls {
        if shown.insert(index) {
            stats.push(vc.stats_line(&vstats[index]));
        }
    }
    // LOOKUP で見つからなかった回数（結合の漏れに気づけるように、0 回でも出す）
    for (index, (spec, is_group)) in source_specs.iter().enumerate() {
        let v = &vstats[index];
        if !is_group && !shown.contains(&index) {
            let nulls = if v.null_keys > 0 { format!("（うち key= が NULL {} 回）", v.null_keys) } else { String::new() };
            let title = format!("LOOKUP {}", spec.dataset);
            let text = format!("{title}（{}行目）: {} 回引いて、見つからなかったのは {} 回{nulls}", spec.line, v.lookups, v.missed);
            stats.push(Stat::new(spec.line, title, text).count("引いた", v.lookups, "回").count("見つからなかった", v.missed, "回"));
        }
    }
    // LOOKUP / 内側 FOREACH が外周の入力の列を上書きした回数（spec §9）
    let mut overwrites = Vec::new();
    collect_overwrites(&plan.stmts, &mut overwrites);
    let mut shown = std::collections::HashSet::new();
    for (index, ow) in overwrites {
        if shown.insert(index) {
            let n = vstats[index].overwritten;
            let text = format!("{}（{}行目）: 入力の列 {} を参照データの値で上書き {n} 回", ow.label, ow.line, ow.names.join(" "));
            stats.push(Stat::new(ow.line, &ow.label, text).count("入力の列を上書き", n, "回"));
        }
    }
    if !single {
        // データセットの並び: データセットごとの読み込み行数（多ければ最少と最多）
        let detail = if n_datasets <= 10 {
            per_dataset.iter().zip(&input_names).map(|(n, name)| format!("{name}: {n} 行")).collect::<Vec<_>>().join("、")
        } else {
            let min = per_dataset.iter().copied().min().unwrap_or(0);
            let max = per_dataset.iter().copied().max().unwrap_or(0);
            format!("1つあたり {min}〜{max} 行")
        };
        stats.push(Stat::new(fe.line, &stream_title, format!("STREAM {ds}: データセット {n_datasets} 個（{detail}）")).count("データセット", n_datasets as u64, "個"));
    }
    if plan.parallel {
        let regions = format!("並列の領域 {n_parts} 個（{} 1〜{n_parts}）を {n_workers} スレッドで処理", crate::compile::PARALLEL_ID_COLUMN);
        let text = if fe.rowgroup {
            format!(
                "STREAM {ds}: parallel=rowgroup: データセット {n_datasets} 個・Row Group {n_row_groups} 個 → {regions}（Row Group の統計と where= で {pruned} 個を読み飛ばし。OUTPUT の行の順番は保証しません）"
            )
        } else {
            format!("STREAM {ds}: parallel=file: データセット {n_datasets} 個 → {regions}（OUTPUT の行の順番は保証しません）")
        };
        stats.push(Stat::new(fe.line, &stream_title, text).count("並列の領域", n_parts as u64, "個").count("スレッド", n_workers as u64, "本"));
        if !single_rg.is_empty() {
            let names = if single_rg.len() <= 3 {
                single_rg.join("、")
            } else {
                format!("{} ほか {} 個", single_rg[..3].join("、"), single_rg.len() - 3)
            };
            stats.push(Stat::new(fe.line, &stream_title, format!(
                "STREAM {ds}: parallel=rowgroup: Row Group が 1 個のデータセット（{names}）は分けられないため、データセット1つを1つの領域として読みました（Parquet を書くときに Row Group の大きさを指定すると、分けて並列にできます）"
            )));
        }
    }
    let text = match plan.where_ {
        None => format!("STREAM {ds}: {rows} 行処理"),
        Some(_) => format!("STREAM {ds}: {rows_read} 行読み込み、エンジン内の where= で {rows} 行処理"),
    };
    // 大きさは、読込サイズと比べられるように、ファイル全体の分も出す（列を選び、Row Group を読み飛ばした効果）
    let whole: u64 = input_names.iter().filter_map(|n| file_size(&libs, n)).sum();
    // 数値は 3 つ: 処理行数（where= を全部当てた後、文を実行した行）・読込列数・読込サイズ。
    // ディスクから読む量を減らせた分は、読込列数と読込サイズの割合で分かる（エンジンに届いた行数は、読み飛ばした行と
    // 読んでから落とした行が混ざるので、数値にはしない。利用者の決め）
    let mut stat = Stat::new(fe.line, &stream_title, text).count("処理行数", rows as u64, "行");
    if plan.input_vcall.is_none() {
        // DataFusion に渡した where= だけで使う列も、読んでいる
        let refs = plan.pushed_where.as_ref().map(|e| e.column_refs()).unwrap_or_default();
        let columns = plan.read_columns.len() + refs.iter().filter(|c| !plan.read_columns.contains(&c.name)).count();
        stat = stat.count("読込列数", columns, "列").part_of("読込列数", Amount::Count(total_columns as u64, "列"));
        stat = stat.bytes("読込サイズ", bytes_read).part_of("読込サイズ", Amount::Bytes(whole));
    }
    // 並列に実行したかどうかと、しなかったときの理由（上の n_workers・row_threads を決める条件と同じ順）。
    // parallel= のあるステップは、上で「並列の領域」と「スレッド」を付けている
    let parallel = if n_workers > 1 || row_threads > 1 {
        "YES"
    } else if opts.debug.is_some() {
        "NO ※デバッグ中のため解除"
    } else if plan.parallel {
        "NO ※並列の領域が 1 個、またはスレッドが 1 本"
    } else if !plan.recalls.is_empty() {
        "NO ※RECALL 使用により解除"
    } else if plan.input_vcall.is_some() {
        "NO ※仮想データセットの入力のため解除"
    } else {
        "NO ※スレッドが 1 本"
    };
    stat = stat.text("並列化", parallel);
    if !plan.parallel && row_threads > 1 {
        stat = stat.count("スレッド", row_threads as u64, "本");
    }
    stats.push(stat);
    for (((r, n), peaks), spills) in plan.recalls.iter().zip(&recall_keys).zip(&recall_memory).zip(&recall_spills) {
        let (memory, ratio) = used(peaks);
        let text = if plan.parallel {
            format!("RECALL（{}行目）: キー {n} 個（並列の領域 {} 個ごとに値を持ちます）", r.line, region_labels.len())
        } else {
            format!("RECALL（{}行目）: キー {n} 個", r.line)
        };
        stats.push(Stat::new(r.line, "RECALL", text).count("キー", *n as u64, "個").memory(memory, share as u64, ratio, *spills > 0));
    }
    for ((r, n), by_count) in plan.recalls.iter().zip(&recall_spills).zip(&recall_by_count) {
        if *n > 0 {
            let why = if *by_count { "キーが 42 億件を超えたため".to_string() } else { format!("メモリの予算を超えたため（{}）", opts.memory_budget.note()) };
            stats.push(Stat::new(r.line, "RECALL", format!("RECALL（{}行目）: {why}、表をディスクに書き出しながら続けました（{n} 回）", r.line)).count("ディスクへの書き出し", *n as u64, "回"));
        }
    }
    check_recall_conflicts(&plan.recalls, recall_tables, &shared.recall_spill, &region_labels, &mut pandora, &mut stats, &opts.memory_budget)?;

    // 3. OUTPUT を書き終える（本来の名前への置き換えは、GROUPBY も書き終えてから。spec §9）
    let (mut write_time, mut finish_time) = (Duration::ZERO, Duration::ZERO);
    let mut pending = Vec::new();
    // 書いたファイル（統計の番号, 場所）。本来の名前に置き換えた後に、大きさを調べて統計に足す
    let mut written_files: Vec<(usize, PathBuf)> = Vec::new();
    let mut datasets: Vec<Written> = Vec::new();
    for (sink, cols) in sinks.into_iter().zip(&plan.outputs) {
        let spec = sink.spec.as_ref().map(|s| format!("（{s}）")).unwrap_or_default();
        // OUTPUT _NULL_;: 来た行を数えただけ（書いたデータセットには入れない）
        let Some(writer) = sink.writer else {
            let title = format!("OUTPUT {}", sink.name);
            let text = format!("{title}{spec}: {} 行（書き出しません）", sink.discarded);
            stats.push(Stat::new(cols.line, title, text).count("捨てた行", sink.discarded as u64, "行"));
            continue;
        };
        let path = writer.path().clone();
        let finish_started = Instant::now();
        let (written, finished) = writer.finish_pending()?;
        pending.extend(finished);
        finish_time += finish_started.elapsed();
        write_time += sink.write_time;
        note_converted(&mut pandora, cols.line, &format!("{} {}", if written.appended { "INSERT" } else { "OUTPUT" }, sink.name), &path);
        let title = format!("{} {}", if written.inserted.is_some() { "INSERT" } else if written.updated && written.deleted { "DELETE" } else if written.updated { "UPDATE" } else if written.deleted { "ERASE" } else if written.modified { "MODIFY" } else if written.appended { "APPEND" } else { "OUTPUT" }, sink.name);
        let text = match written.modified {
            _ if written.inserted.is_some() => format!("{title}: {} 行を足しました（{}） → {}", written.rows, written.detail(), shown_target(&path)),
            _ if written.updated && written.deleted => format!("{title}: {} 行を消しました（{}） → {}", written.rows, written.detail(), shown_target(&path)),
            _ if written.updated => format!("{title}{spec}: {} 行を更新しました（{}） → {}", written.rows, written.detail(), shown_target(&path)),
            true => format!("{title}{spec}: {} 行を送りました（{}） → {}", written.rows, written.detail(), shown_target(&path)),
            false => format!("{title}{spec}: {} 行書き込み（{}） → {}{}", written.rows, written.detail(), shown_target(&path), replaced(&path)),
        };
        // フォルダに分けて書いたものは、1つの表としては開けないので、書いたデータセットの一覧には入れない
        if !written.folder {
            datasets.push(Written { name: Some(sink.name.to_string()), line: cols.line, path: path.clone(), rows: written.rows });
            written_files.push((stats.len(), path));
        }
        stats.push(Stat::new(cols.line, title, text).count("書いた行", written.rows as u64, "行").time("書き込み", sink.write_time));
    }

    // 4. GROUPBY の集計結果を書き出す（key= の昇順）
    for (((table, (name, path)), float_sum), memory) in groups.into_iter().zip(group_targets).zip(float_sums).zip(group_memory) {
        let (memory, ratio) = memory;
        let (added, line, spills, by_count) = (table.rows_added, table.line(), table.spills, table.spilled_by_count);
        let finish_started = Instant::now();
        let (written, finished) = table.write(&plan.vars, path.clone()).map_err(|e| at_line(line, e))?;
        pending.extend(finished);
        take_notes(&mut pandora, line, &format!("GROUPBY {name}"));
        note_converted(&mut pandora, line, &format!("GROUPBY {name}"), &path);
        finish_time += finish_started.elapsed();
        let note = if float_sum && holders > 1 {
            "（実数の sum= / mean= は、並列で足す順番が変わるため、最後の桁が実行ごとに変わることがあります）"
        } else {
            ""
        };
        let title = format!("GROUPBY {name}");
        let text = format!("{title}: {added} 行を集計し {written} グループ書き込み → {}{}{note}", shown_target(&path), replaced(&path));
        // フォルダに分けて書いたものは、1つの表としては開けないので、書いたデータセットの一覧には入れない
        if crate::partition_out::target(&path).is_none() && crate::db_out::target(&path).is_none() {
            datasets.push(Written { name: Some(name.to_string()), line, path: path.clone(), rows: written });
            written_files.push((stats.len(), path));
        }
        stats.push(
            Stat::new(line, &title, text)
                .count("集計した行", added as u64, "行")
                .count("グループ", written as u64, "個")
                .memory(memory, share as u64, ratio, spills > 0),
        );
        if spills > 0 {
            let why = if by_count { "グループが 42 億件を超えたため".to_string() } else { format!("メモリの予算を超えたため（{}）", opts.memory_budget.note()) };
            let text = format!("{title}: {why}、途中の集計を中間ファイルに {spills} 回書き出し、最後にマージしました");
            stats.push(Stat::new(line, title, text).count("ディスクへの書き出し", spills as u64, "回"));
        }
    }

    // デバッガで変数を書き換えていたら、知らせる（書き出したデータに、手で入れた値が混ざっているかもしれない）
    if let Some(d) = &opts.debug {
        let edits = d.take_edits();
        if !edits.is_empty() {
            let more = if edits.len() > 5 { format!(" ほか {} 件", edits.len() - 5) } else { String::new() };
            stats.push(Stat::whole(format!("デバッガで変数の値を書き換えました（{} 件）: {}{more}", edits.len(), edits.iter().take(5).cloned().collect::<Vec<_>>().join(" ／ "))));
        }
    }

    // 5. すべての出力を書き終えたので、本来の名前に置き換える（入力はすべて読み終えている）。
    //    置き換えられなかったものは、書き終えた一時ファイルを残して、まとめて知らせる
    let commit_started = Instant::now();
    let failed: Vec<String> = pending.into_iter().filter_map(|f| f.commit().err()).map(|e| e.message().to_string()).collect();
    finish_time += commit_started.elapsed();
    if !failed.is_empty() {
        return Err(plan_err(failed.join("\n")));
    }
    for (i, path) in written_files {
        let size = std::fs::metadata(&path).map_or(0, |m| m.len());
        stats[i] = stats[i].clone().bytes("ファイルの大きさ", size);
    }
    // 出力先が S3 のものを上げる（上げたものは手元に残らないので、書いたデータセットの一覧からは外す）
    let upload_started = Instant::now();
    // Box::pin: S3 とのやり取りは大きいので、スタックに置かない（ステップの実行の中身を太らせない）
    let uploaded = Box::pin(libs.upload_staged()).await?;
    finish_time += upload_started.elapsed();
    datasets.retain(|d| !uploaded.contains(&d.path));

    // S3 から実際に読込サイズ（列を選んで読み、Row Group を読み飛ばした効果が分かるように、ファイル全体の大きさと並べる）
    let mut s3_total = (0u64, 0u64, 0usize);
    for s3 in libs.remotes() {
        let mut members: Vec<&str> = input_names
            .iter()
            .chain(source_specs.iter().map(|(s, _)| &s.dataset))
            .filter_map(|name| libs.remote(name).filter(|(lib, _)| std::ptr::eq(*lib, s3)).map(|(_, m)| m))
            .collect();
        members.sort();
        members.dedup();
        if members.is_empty() {
            continue;
        }
        let whole: u64 = members.iter().filter_map(|m| s3.size_of(m)).sum();
        let (mut bytes, mut ranges, mut prefetched, mut hits) = (0, 0, 0, 0);
        let (mut waits, mut wait_total, mut wait_min) = (0u64, Duration::ZERO, None::<Duration>);
        for m in &members {
            let c = s3.store.counts(&s3.key(m));
            bytes += c.bytes;
            ranges += c.ranges;
            prefetched += c.prefetched;
            hits += c.hits;
            waits += c.waits;
            wait_total += c.wait_total;
            wait_min = match (wait_min, c.wait_min) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        s3_total.0 += bytes;
        s3_total.1 += whole;
        s3_total.2 += 1;
        stats.push(Stat::whole(format!(
            "S3 {}（s3://{}/{}、{}）: 読込サイズ {}（データセット {} 個のファイル全体は {}。取得した範囲 {} 個。うち先読み {} 個、使えたのは {} 個）{}",
            s3.name,
            s3.bucket,
            s3.prefix,
            s3.region,
            megabytes(bytes),
            members.len(),
            megabytes(whole),
            ranges,
            prefetched,
            hits,
            // 回線の遅さの目安: 要求を送ってから、応答が届き始めるまでの時間（往復の時間 ＋ S3 の側の処理の時間）
            match wait_min {
                Some(min) if waits > 0 => format!(
                    "。応答時間（最短）{:.0} ミリ秒・応答時間（平均）{:.0} ミリ秒（{waits} 回の要求）",
                    min.as_secs_f64() * 1000.0,
                    wait_total.as_secs_f64() * 1000.0 / waits as f64
                ),
                _ => String::new(),
            },
        )));
    }
    if s3_total.2 > 1 {
        stats.push(Stat::whole(format!("S3 の合計: 読込サイズ {}（ファイル全体は {}）", megabytes(s3_total.0), megabytes(s3_total.1))));
    }

    // 処理時間（spec §7）。入力の読み込み・行の処理・OUTPUT の書き込みは並行して進むので、
    // 合計の内訳には「入力の読み込みと行の処理」（経過時間）を出し、それぞれの時間はスレッドの合計として添える
    let secs = |d: Duration| format!("{:.3}秒", d.as_secs_f64());
    let section = generate_time + parallel_time;
    let total = started.elapsed();
    let other = total.saturating_sub(build_time + section + merge_time + finish_time);
    let handed = if row_threads > 1 { format!("行の処理を {row_threads} スレッドに配りました。") } else { String::new() };
    let text = format!(
        "処理時間: 合計 {} ＝ ハッシュテーブル作成 {} ＋ 入力の読み込みと行の処理 {} ＋ GROUPBY の集計の合わせ {} ＋ 出力の仕上げ {} ＋ その他 {}（スレッド {n_workers}。{handed}スレッドの合計: 入力の読み込み {} ／ 行の処理 {} ／ OUTPUT の書き込み {}）",
        secs(total),
        secs(build_time),
        secs(section),
        secs(merge_time),
        secs(finish_time),
        secs(other),
        secs(read_time),
        secs(loop_time),
        secs(write_time),
    );
    // STREAM の文の統計に、ステップの処理時間（始めから終わりまで）を足す。
    // 読み込みの時間との比は、意味を読み取りにくいので出さない（利用者の決め）
    // 応答時間（初回）: 入力を読み始めてから、最初の行のまとまりが届くまで（最初の 1 回だけ測る。S3 なら通信の往復、
    // DB なら問い合わせの実行と最初の取得、ファイルなら開いて最初のまとまりを展開するまでが入る）
    let mut times = Stat::new(fe.line, &stream_title, "").time("処理時間", total);
    if let Some(wait) = first_response {
        times = times.time("応答時間（初回）", wait);
    }
    stats.push(times);
    // 表・集計の、使ったメモリの合計（いちばん多かったときの量を文ごとに足したもの）
    let over = stats.iter().flat_map(|s| &s.metrics).any(|m| m.share.is_some_and(|s| s.level == Level::Over));
    let memory: u64 = stats.iter().flat_map(|s| &s.metrics).filter(|m| m.name == MEMORY).map(|m| if let Amount::Bytes(n) = m.amount { n } else { 0 }).sum();
    stats.push(
        Stat::whole(text)
            .time("合計時間", total)
            .time("参照データの表を作る", build_time)
            .part_of("参照データの表を作る", Amount::Time(total))
            .time("読み込みと行の処理", section)
            .part_of("読み込みと行の処理", Amount::Time(total))
            .time("集計の合わせ", merge_time)
            .part_of("集計の合わせ", Amount::Time(total))
            .time("出力の仕上げ", finish_time)
            .part_of("出力の仕上げ", Amount::Time(total))
            .time("その他（準備と後片付け）", other)
            .part_of("その他（準備と後片付け）", Amount::Time(total))
            .memory(memory, opts.memory_budget.bytes as u64, memory as f64 / opts.memory_budget.bytes.max(1) as f64, over),
    );

    note_csv(&libs, program, &mut pandora, &mut stats, true);
    Ok(RunResult { written: datasets, stats, pandora })
}

/// CSV の読めなかった値を、そのデータセットを読んだ文に付けてパンドラの箱に入れる（spec §3B）
/// check_changes: 読んでいる間に書き換わった CSV も知らせる（LIVE; は自分で見張っているので知らせない）
pub(crate) fn note_csv(libs: &Libraries, program: &Program, pandora: &mut Pandora, stats: &mut Vec<Stat>, check_changes: bool) {
    let changed = libs.csv_notes.take_changed();
    for (dataset, what) in libs.csv_notes.take_unsent() {
        stats.push(Stat::whole(format!("{dataset}: {what}は、値が多いので DB に送らず、読んだ後にエンジンの中で絞りました（DB に送るのは、1 つの in で 1,000 個、全部で 2,000 個までです）")));
    }
    for dataset in libs.csv_notes.take_sjis() {
        stats.push(Stat::whole(format!("CSV {dataset}: UTF-8 として読めないので、Shift_JIS として読みました")));
    }
    // そのデータセットを読んだ文（行番号, 表示）
    let fe = &program.stream;
    let stmt_of = |dataset: &str| {
        source_specs(program)
            .into_iter()
            .find(|(s, _)| crate::names::same(&s.dataset, dataset))
            .map(|(s, group)| (s.line, format!("{} {}", if group { "FOREACH" } else { "LOOKUP" }, s.dataset)))
            .unwrap_or((fe.line, format!("STREAM {}", fe.dataset)))
    };
    for n in libs.csv_notes.take() {
        let (line, label) = stmt_of(&n.dataset);
        let what = match n.kind {
            crate::csv::CsvNoteKind::Parse(ty) => format!("列「{}」の値を{}として読めないため、NULL にしました", n.column, ty.label()),
            crate::csv::CsvNoteKind::CellError => format!("列「{}」にエラーのセルがあり、NULL にしました", n.column),
            crate::csv::CsvNoteKind::Mojibake => {
                format!("列「{}」に Shift_JIS として読めない文字があり、「�」にしました（文字化け。UTF-8 でも Shift_JIS でもない文字コードの CSV かもしれません）", n.column)
            }
            crate::csv::CsvNoteKind::ShortRow => format!("項目の数が、列の数（{}）より少ない行があり、足りない項目を NULL にしました", n.column),
            crate::csv::CsvNoteKind::LongRow => format!("項目の数が、列の数（{}）より多い行があり、多い項目を捨てました", n.column),
        };
        let example = match n.kind {
            crate::csv::CsvNoteKind::ShortRow | crate::csv::CsvNoteKind::LongRow => n.example.clone(),
            _ => format!("'{}'（{}）", n.example, n.dataset),
        };
        pandora.add_count(line, &label, &what, n.count, example);
    }
    for (dataset, version, updated, deleted) in std::mem::take(&mut *libs.update_notes.lock().expect("更新分の記録")) {
        let (line, label) = stmt_of(&dataset);
        let mut parts = Vec::new();
        if updated > 0 {
            parts.push(format!("更新分 {updated} 行"));
        }
        if deleted > 0 {
            parts.push(format!("削除 {deleted} 行"));
        }
        let mut stat = Stat::new(line, &label, format!("{dataset}: 版 {version} の姿を読みました（{} を、元の行に重ねます）", parts.join("・")));
        if updated > 0 {
            stat = stat.count("更新分", updated, "行");
        }
        if deleted > 0 {
            stat = stat.count("削除", deleted, "行");
        }
        stats.push(stat);
    }
    for (dataset, len, file_len) in std::mem::take(&mut *libs.pending_notes.lock().expect("足している途中の記録")) {
        let (line, label) = stmt_of(&dataset);
        let what = "足している途中の印（.rollback）があるファイルなので、足す前の部分だけを読みました（ほかの実行が足している最中か、足している途中で止まったままです。リファレンス 21.3）";
        pandora.add_count(line, &label, what, 1, format!("{dataset}: 先頭から {len} バイトまで（ファイルは {file_len} バイト）"));
    }
    if check_changes {
        for c in changed {
            let (line, label) = stmt_of(&c.dataset);
            let what = "CSV のファイルが、読んでいる間に書き換わりました（読んだ内容に、書き換わる前と後が混ざっていることがあります。もう一度実行してください）";
            pandora.add_count(line, &label, what, 1, format!("{}: {}", c.file, c.detail));
        }
    }
}
