//! Yosegi ETLの Rust 側。画面（ui/src）から呼ばれる命令を置く。
//! エンジン（etl_engine）を直接組み込んで実行する。

mod ai;
mod claude;
mod keys;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use etl_engine::report::{self, Level, Stat};
use etl_engine::debug::{Breakpoint, Command, Debugger, Pause};
use etl_engine::display::for_display;
use etl_engine::exec::{self, RunOptions, StepEvent};
use etl_engine::insert;
use etl_engine::inspect::{Query, TableInfo, TableView};
use etl_engine::language::{self, Places};
use etl_engine::library::{Member, WorkDir};
use etl_engine::parser;
use etl_engine::view::{view_csv, view_output, View};
use serde::{Deserialize, Serialize};
use tauri::ipc::Channel;
use tauri::{Manager, State};

/// エンジンのスレッドの作業領域（スタック）の大きさ。CLI（src/main.rs）と同じ。
/// 入れ子や長い式を関数を呼び重ねて処理するので、既定の大きさでは足りない（spec §8）
const STACK_SIZE: usize = 256 << 20;

/// 画面に送る結果の表の行数の上限（これを超えた分は送らず、全部の行数だけを知らせる）
const MAX_ROWS: usize = 10_000;

/// AI への相談に渡せる、結果の先頭の行数（ui/src/ask.ts の SAMPLE_ROWS）
const SAMPLE_ROWS: usize = 20;

/// エディタを開いている間残しておく work（最初の実行で作り、閉じるときに消す）。
/// 実行中も左のツリーなどが場所を見られるように、中身は共有（Arc）で持つ
#[derive(Default)]
struct WorkState(Mutex<Option<Arc<WorkDir>>>);

impl WorkState {
    /// work（まだ無ければ作る）
    fn get_or_create(&self) -> Result<Arc<WorkDir>, String> {
        let mut slot = self.0.lock().unwrap();
        if let Some(work) = &*slot {
            return Ok(work.clone());
        }
        let work = Arc::new(WorkDir::create(Some(&work_root()?)).map_err(|e| e.message().into_owned())?);
        *slot = Some(work.clone());
        Ok(work)
    }

    /// work のフォルダ（まだ一度も実行していなければ None）
    fn path(&self) -> Option<PathBuf> {
        self.0.lock().unwrap().as_ref().map(|w| w.path().to_path_buf())
    }
}

/// 結果の一覧にあるデータセットの場所と、中身を読むのをやめる合図
#[derive(Default)]
struct ResultState {
    paths: Mutex<Vec<PathBuf>>,
    /// 表を出す所（「出力」の欄・データセットのタブ）ごとの、最後に読み始めたもの
    reading: Mutex<HashMap<String, Arc<AtomicBool>>>,
}

/// データセットの種類の、画面に出す名前（Parquet は絵、ほかは [CSV] のような文字で出す。出さないものは空）
fn member_kind(member: &Member) -> &'static str {
    match member {
        Member::Parquet(path) if path.extension().is_some_and(|e| e.eq_ignore_ascii_case("csv")) => "CSV",
        Member::Parquet(_) => "Parquet",
        Member::Csv { def, .. } if def.excel.is_some() => "Excel",
        Member::Csv { .. } => "CSV",
        Member::Db { .. } => "DB",
        Member::Hive(_) => "HIVE",
        Member::HiveS3 { .. } => "HIVE",
        Member::Vds(_) | Member::S3 { .. } => "",
    }
}

/// datasets のうち、今あって種類の分かるものの (名前, 種類)。フローの図の、データセットの箱の左上に出す（ファイルは開かない）
#[tauri::command(async)]
fn dataset_kinds(source: String, folder: String, datasets: Vec<String>, work: State<'_, WorkState>) -> Vec<(String, &'static str)> {
    let work = work.path();
    datasets
        .into_iter()
        .filter_map(|name| {
            let member = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, &name).ok()?;
            let kind = member_kind(&member);
            (!kind.is_empty()).then_some((name, kind))
        })
        .collect()
}

/// データセットの中身を読む。condition（where= と同じ書き方）があれば、全体から合う行を探す。
/// 同じ所（place）の前の読み込みがまだ動いていれば、やめさせる
async fn view(place: String, dataset: String, member: Member, version: Option<u32>, condition: Option<String>, state: &ResultState) -> Result<Table, String> {
    let cancel = Arc::new(AtomicBool::new(false));
    if let Some(old) = state.reading.lock().unwrap().insert(place, cancel.clone()) {
        old.store(true, Ordering::Relaxed);
    }
    let kind = member_kind(&member);
    let (tx, rx) = tokio::sync::oneshot::channel();
    // 長い式でも足りるように、エンジンと同じ大きさのスタックで動かす
    std::thread::Builder::new()
        .stack_size(STACK_SIZE)
        .spawn(move || {
            let condition = condition.as_deref();
            let view = match member {
                // 実行の結果は、CSV の書き出しの定義で書いた CSV のこともある（書いた文字のまま見せる）
                Member::Parquet(path) => etl_engine::view::view_version(&path, version, condition, MAX_ROWS, &cancel),
                Member::Csv { def, csv } => tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())
                    .and_then(|rt| rt.block_on(view_csv(&def, &csv, &dataset, condition, MAX_ROWS, &cancel))),
                Member::Vds(_) => Err("仮想データセットは、引数を渡して行を作るものなので、開けません。スクリプトの STREAM で動かして、結果を見てください".into()),
                Member::S3 { .. } | Member::HiveS3 { .. } => Err("S3 のデータセットは、まだ開けません".into()),
                Member::Hive(dir) => tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())
                    .and_then(|rt| rt.block_on(etl_engine::view::view_hive(&dir, &dataset, condition, MAX_ROWS, &cancel))),
                Member::Db { def } => tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())
                    .and_then(|rt| rt.block_on(etl_engine::view::view_db(&def, &dataset, condition, MAX_ROWS, &cancel))),
            };
            let _ = tx.send(view.and_then(to_table).map(|t| Table { kind, ..t }));
        })
        .map_err(|e| e.to_string())?;
    rx.await.map_err(|_| "読み込みが途中で止まりました".to_string())?
}

/// 結果の一覧の id 番目のデータセットの中身
#[tauri::command]
async fn view_result(id: usize, condition: Option<String>, results: State<'_, ResultState>) -> Result<Table, String> {
    let path = results.paths.lock().unwrap().get(id).cloned().ok_or("結果がもうありません。もう一度実行してください")?;
    view(String::new(), String::new(), Member::Parquet(path), None, condition, &results).await
}

/// ツリーのデータセット（lib.member）の中身。場所は source の LIB で決まる。version があれば、その版の時点の姿（Parquet だけ）
#[tauri::command]
async fn view_dataset(source: String, folder: String, dataset: String, version: Option<u32>, condition: Option<String>, work: State<'_, WorkState>, results: State<'_, ResultState>) -> Result<Table, String> {
    let member = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset)?;
    if version.is_some() && !matches!(member, Member::Parquet(_)) {
        return Err("版を選んで開けるのは、Parquet のデータセットだけです".into());
    }
    let place = match version {
        Some(v) => format!("{}@{v}", dataset.to_lowercase()),
        None => dataset.to_lowercase(),
    };
    view(place, dataset, member, version, condition, &results).await
}

/// ドラッグして落としたときのウインドウに出す、データセットの先頭の PREVIEW_ROWS 行（どんなデータかを見て、列を選べるように）。
/// condition があれば、その条件に合う行の先頭（読む範囲を書いたとき。条件の誤りも、ここで分かる）。
/// 開いているタブの読み込みとは別の名前で読む（タブの読み込みを止めないため）
#[tauri::command]
async fn preview_dataset(source: String, folder: String, dataset: String, condition: Option<String>, work: State<'_, WorkState>, results: State<'_, ResultState>) -> Result<Table, String> {
    let member = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset)?;
    let mut table = view(format!("preview {}", dataset.to_lowercase()), dataset, member, None, condition.filter(|c| !c.trim().is_empty()), &results).await?;
    table.rows.truncate(PREVIEW_ROWS);
    table.index.truncate(PREVIEW_ROWS);
    Ok(table)
}
const PREVIEW_ROWS: usize = 5;

/// 仮想データセット（sys.* と .vds）の、中身を見るときに入れる引数
#[derive(Serialize)]
struct VirtualInfo {
    /// key= の引数（名前, 型の名前, 省略できないか）
    args: Vec<(String, String, bool)>,
    /// 行の数が決まっているか（rows= が要らないか）
    finite: bool,
    /// keep= で返す行が変わるもの（sys.for・sys.dfor）は、keep の欄に初めに入れておく名前。ほかは None（欄を出さない）
    keep: Option<&'static str>,
    /// keep の欄に書ける名前が決まっているもの（日付・時刻の細かさの列）は、その並び（一覧から選ぶ欄にする）。ほかは空
    choices: Vec<String>,
}

/// dataset が仮想データセットなら、中身を見るときに入れる引数。ほか（Parquet・CSV など）なら None
#[tauri::command]
fn virtual_info(source: String, folder: String, dataset: String, work: State<'_, WorkState>) -> Option<VirtualInfo> {
    language::virtual_info(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset).map(|(args, finite, _)| {
        let sys = etl_engine::sys_ds::resolve_sys(&dataset).ok().flatten();
        VirtualInfo { args, finite, keep: sys.and_then(|ds| ds.keep_default()), choices: sys.map(|ds| ds.keep_choices()).unwrap_or_default() }
    })
}

/// 仮想データセットの中身を見るためのスクリプト（今のスクリプトの後ろに、置き場のライブラリと、読んで書くステップを足したもの）と、そのステップの番号。
/// keys は、引数ごとの式。空なら渡さない（デフォルト値）。rows が無ければ rows= を書かない（行の数が決まっているもの）。
/// 引数を渡すときは、スクリプトで使うときと同じ形にする: キーと同じ名前の変数に値を入れて、FOREACH で引く
/// （キーの列の横に、ほかの列が並ぶ。columns は、その列の名前）。渡す引数が無ければ、STREAM でそのまま読む。
/// condition は where= に書く（スクリプトと同じ動き: 条件に合う行を、rows= の数だけ受け取る）
#[allow(clippy::too_many_arguments)]
fn virtual_script(source: &str, dataset: &str, names: &[String], keys: &[String], columns: &[String], rows: Option<u64>, condition: Option<&str>, out: &Path, keep: Option<&str>) -> (String, usize) {
    let rows = rows.map(|n| format!(" rows={n}")).unwrap_or_default();
    let rows = match condition.map(str::trim).filter(|c| !c.is_empty()) {
        Some(c) => format!(" where=({c}){rows}"),
        None => rows,
    };
    let out = out.to_string_lossy();
    let quote = if out.contains('\'') { '"' } else { '\'' };
    let passed: Vec<(&str, &str)> = names.iter().zip(keys).map(|(n, v)| (n.as_str(), v.trim())).filter(|(_, v)| !v.is_empty()).collect();
    let keep = keep.map(str::trim).filter(|k| !k.is_empty());
    let step = if passed.is_empty() {
        // keep は、keep= で返す行が変わるもの（sys.for）で、欄に入れた名前
        let keep = keep.map(|k| format!(" keep=({k})")).unwrap_or_default();
        format!("STREAM {dataset}{keep}{rows};\n   OUTPUT _yosegi_view.rows;\nRUN;\n")
    } else {
        let set: String = passed.iter().map(|(n, v)| format!("   {n} = {v};\n")).collect();
        let key: Vec<&str> = passed.iter().map(|(n, _)| *n).collect();
        format!(
            "STREAM sys.for keep=(i -> _yosegi_i) rows=1;\n{set}   FOREACH {dataset} key=({}){rows} keep=({});\n      OUTPUT _yosegi_view.rows drop=_yosegi_i;\n   END;\nRUN;\n",
            key.join(" "),
            // keep の欄に名前があれば（sys.dfor）、その列だけ。無ければ、全部の列
            keep.map(str::to_string).unwrap_or_else(|| columns.join(" "))
        )
    };
    let script = format!("{source}\nLIB_W _yosegi_view {quote}{out}{quote};\n{step}");
    let step = language::steps(&script).len();
    (script, step)
}

/// 仮想データセットの中身（データセットのタブで、引数と行数を入れて見る）: スクリプトの後ろに
/// `STREAM 名前 key=(…) rows=n; OUTPUT 置き場; RUN;` を足して、そのステップだけを動かし、書いた行を読む。
/// 置き場は work の下のフォルダ（ツリーや sys.ds には出ない）。condition は、where= として渡す
#[tauri::command]
#[allow(clippy::too_many_arguments)]
async fn view_virtual(
    source: String,
    folder: String,
    args: Option<String>,
    dataset: String,
    keys: Vec<String>,
    rows: Option<u64>,
    condition: Option<String>,
    keep: Option<String>,
    work: State<'_, WorkState>,
    run: State<'_, RunState>,
    results: State<'_, ResultState>,
) -> Result<Table, String> {
    let work_dir = work.get_or_create()?;
    let (info, finite, columns) = language::virtual_info(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset).ok_or("仮想データセットではありません")?;
    if rows.is_none() && !finite {
        return Err("行数を入れてください（この仮想データセットは、行数を決めるまで行を作り続けます）".into());
    }
    let out = work_dir.path().join("_view");
    std::fs::create_dir_all(&out).map_err(|e| format!("置き場のフォルダを作れません: {e}"))?;
    let names: Vec<String> = info.into_iter().map(|(name, _, _)| name).collect();
    let (script, step) = virtual_script(&source, &dataset, &names, &keys, &columns, rows, condition.as_deref(), &out, keep.as_deref());
    let stopper = Arc::new(Stopper::default());
    {
        let mut slot = run.0.lock().unwrap();
        if slot.is_some() {
            return Err("実行がまだ動いています。終わってから、もう一度押してください".into());
        }
        *slot = Some(stopper.clone());
    }
    let log: exec::LiveLog = Arc::new(|_: &str| {});
    let mut reply = run_in_thread(script, folder, args.unwrap_or_default(), false, Target::Only(step), work_dir, stopper, log).await;
    run.0.lock().unwrap().take();
    if let Some(e) = reply.error {
        return Err(e);
    }
    let path = reply.results.pop().map(|r| r.path).ok_or("行を作れませんでした")?;
    let table = view(format!("virtual {}", dataset.to_lowercase()), dataset, Member::Parquet(path), None, None, &results).await?;
    Ok(Table { kind: "", filtered: condition.is_some_and(|c| !c.trim().is_empty()), ..table })
}

/// 今の実行を止めるための合図（実行していなければ None）
#[derive(Default)]
struct RunState(Mutex<Option<Arc<Stopper>>>);

#[derive(Default)]
struct Stopper {
    /// 今 LIVE; のステップを動かしているか
    live: AtomicBool,
    /// LIVE; を終わる合図（最後に書き終えた結果を残す）
    finish: Arc<AtomicBool>,
    /// すぐに止める合図（処理中のステップの結果は捨てる）
    abort: tokio::sync::Notify,
    /// デバッグ実行なら、そのデバッガ
    debugger: Option<Arc<Debugger>>,
    /// ステップの始まりと終わりを画面に知らせる（フローの図）
    progress: Option<Box<dyn Fn(Progress) + Send + Sync>>,
}

/// データセット型のバインド変数の、図の箱の名前（スクリプトに書いたとおりの ライブラリ名.@名前。work は work.@名前）。real は、読み書きした実際のデータセット（ライブラリ名.名前）
fn alias_box(alias: &str, real: &str) -> String {
    let lib = real.split_once('.').map_or("work", |(lib, _)| lib);
    format!("{lib}.{alias}")
}

/// ステップの進み具合（フローの図に出す）
#[derive(Serialize, Clone)]
struct Progress {
    /// 何番目のステップか（1 から。スクリプト全体での番号）
    step: usize,
    /// start / done
    state: &'static str,
    /// 終わったステップが書いたデータセットの (名前, 行数)
    written: Vec<(String, usize)>,
    /// 実行中（state が work）の、今している作業
    work: Option<WorkReply>,
    /// このステップでの、データセット型のバインド変数の箱: (図の箱の名前, 実際のデータセット名)。
    /// 図には @名前[ライブラリ] と @名前[work] の2つの箱があり、値が work かどうかで使う箱が決まる
    aliases: Vec<(String, String)>,
}

/// 実行中のステップの、今している作業（etl_engine::progress::Snapshot を画面に送る形）
#[derive(Serialize, Clone, PartialEq)]
struct WorkReply {
    /// 今、参照データの表を作っているデータセット（入力の行を処理しているなら None）
    table: Option<String>,
    /// LOOKUP / FOREACH
    how: Option<&'static str>,
    /// その表に読んだ行数と、メモリの大きさの見積もり（バイト）
    table_rows: u64,
    table_bytes: u64,
    /// その表が使ってよいメモリ（バイト）と、収まらずディスクに置くことになったか
    table_budget: u64,
    table_spilled: bool,
    /// 作り終えた表: (データセット名, 行数, 大きさの見積もり, 使ってよいメモリ, ディスクに置いたか)
    tables: Vec<(String, u64, u64, u64, bool)>,
    /// 入力の行を処理しているか、処理した行数
    rows: bool,
    input_rows: u64,
    /// 入力の全体の行数（分からなければ None）
    input_total: Option<u64>,
    /// 書き出している途中の OUTPUT: (出力先, 書いた行数)
    outputs: Vec<(String, u64)>,
    /// 集計している途中の GROUPBY: (出力先, メモリにあるグループの数, 大きさの見積もり, 使ってよいメモリ, ディスクに書き出したか)
    groups: Vec<(String, u64, u64, u64, bool)>,
    /// RECALL の表: (メモリにあるキーの数, 大きさの見積もり, 使ってよいメモリ, ディスクに書き出したか)。RECALL が無ければ None
    recall: Option<(u64, u64, u64, bool)>,
}

impl Stopper {
    /// 止める。LIVE; は、1回目は終わる合図、2回目はすぐに止める（コマンドの Ctrl+C と同じ）
    fn stop(&self) {
        if !self.live.load(Ordering::Relaxed) || self.finish.swap(true, Ordering::Relaxed) {
            self.abort.notify_one();
            // 止める点で待っているワーカーを起こして終わらせる
            if let Some(d) = &self.debugger {
                d.stop();
            }
        }
    }
}

/// 停止ボタン
#[tauri::command]
fn stop_script(run: State<'_, RunState>) {
    if let Some(stopper) = &*run.0.lock().unwrap() {
        stopper.stop();
    }
}

/// 止まっているデバッガへの指示（続行・1文進む・次の行へ）
#[tauri::command]
fn debug_command(command: DebugCommand, run: State<'_, RunState>) {
    if let Some(d) = run.0.lock().unwrap().as_ref().and_then(|s| s.debugger.as_ref()) {
        d.command(match command {
            DebugCommand::Continue => Command::Continue,
            DebugCommand::Step => Command::Step,
            DebugCommand::Row => Command::NextRow,
        });
    }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum DebugCommand {
    Continue,
    Step,
    Row,
}

/// 止める点が変わった（デバッグ実行の途中なら、すぐに効く）
#[tauri::command]
fn set_breakpoints(breakpoints: Vec<BreakpointMessage>, run: State<'_, RunState>) {
    if let Some(d) = run.0.lock().unwrap().as_ref().and_then(|s| s.debugger.as_ref()) {
        d.set_breakpoints(breakpoints);
    }
}

/// 画面から届く止める点
#[derive(Deserialize)]
struct BreakpointMessage {
    line: usize,
    condition: Option<String>,
}

impl From<BreakpointMessage> for Breakpoint {
    fn from(b: BreakpointMessage) -> Self {
        Breakpoint { line: b.line, condition: b.condition }
    }
}

/// 止める点の条件の書き方を確かめる（誤りがあれば、その説明）。変数の有無は、デバッグを始めてから分かる
#[tauri::command]
fn check_condition(condition: &str) -> Option<String> {
    parser::parse_condition(condition).err().map(|e| e.message)
}

/// デバッガが止まったときに画面へ送る様子
#[derive(Serialize, Clone)]
struct PauseMessage {
    line: usize,
    at_end: bool,
    dataset: String,
    row: usize,
    vars: Vec<VarMessage>,
    /// 中身を見られる表（inspect_table で質問する）
    tables: Vec<TableMessage>,
    /// 止める点の条件が使えなかった理由
    note: Option<String>,
    /// バインド変数の、このステップを始めるときの値
    binds: Vec<BindMessage>,
}

#[derive(Serialize, Clone)]
struct BindMessage {
    name: String,
    kind: String,
    values: Vec<String>,
    version: usize,
    line: Option<usize>,
}

#[derive(Serialize, Clone)]
struct TableMessage {
    line: usize,
    label: String,
    keys: Vec<String>,
    key_vars: Vec<String>,
    values: Vec<String>,
    filtered: bool,
}

impl From<&TableInfo> for TableMessage {
    fn from(t: &TableInfo) -> Self {
        TableMessage { line: t.line, label: t.label.clone(), keys: t.keys.clone(), key_vars: t.key_vars.clone(), values: t.values.clone(), filtered: t.filtered }
    }
}

/// 表の中身（etl_engine::inspect::TableView）
#[derive(Serialize)]
struct ViewReply {
    count: usize,
    key: Vec<Option<String>>,
    found: Vec<Vec<Option<String>>>,
    found_total: usize,
    near: Vec<Vec<Option<String>>>,
    rows: Vec<Vec<Option<String>>>,
    matched: usize,
    notes: Vec<String>,
}

impl From<TableView> for ViewReply {
    fn from(v: TableView) -> Self {
        ViewReply { count: v.count, key: v.key, found: v.found, found_total: v.found_total, near: v.near, rows: v.rows, matched: v.matched, notes: v.notes }
    }
}

/// デバッガで止まっている間に、表の中身を見る。止まっていなければ（答えを待つ間に動き出しても）null
#[tauri::command]
async fn inspect_table(table: usize, filter: String, run: State<'_, RunState>) -> Result<Option<ViewReply>, String> {
    let debugger = run.0.lock().unwrap().as_ref().and_then(|s| s.debugger.clone());
    let Some(answer) = debugger.and_then(|d| d.inspect(Query { table, filter })) else { return Ok(None) };
    let answer = tauri::async_runtime::spawn_blocking(move || answer.recv()).await.map_err(|e| e.to_string())?;
    match answer {
        Ok(view) => view.map(|v| Some(v.into())).map_err(|e| e.message().into_owned()),
        Err(_) => Ok(None),
    }
}

/// デバッガで止まっている間に、変数の値を書き換える（value は入れる値を書いた文字。null で NULL）。
/// 書き換えた後の変数の並びを返す。止まっていなければ null、型に合わないなどで書き換えられなければエラー
#[tauri::command]
async fn set_variable(name: String, value: String, run: State<'_, RunState>) -> Result<Option<Vec<VarMessage>>, String> {
    let debugger = run.0.lock().unwrap().as_ref().and_then(|s| s.debugger.clone());
    let Some(answer) = debugger.and_then(|d| d.set_var(&name, &value)) else { return Ok(None) };
    let answer = tauri::async_runtime::spawn_blocking(move || answer.recv()).await.map_err(|e| e.to_string())?;
    match answer {
        Ok(vars) => vars.map(|vars| Some(vars.into_iter().map(VarMessage::from).collect())),
        Err(_) => Ok(None),
    }
}

impl From<etl_engine::debug::PausedVar> for VarMessage {
    fn from(v: etl_engine::debug::PausedVar) -> Self {
        VarMessage { name: v.name, kind: v.kind, value: v.value, numeric: v.numeric }
    }
}

#[derive(Serialize, Clone)]
struct VarMessage {
    name: String,
    kind: String,
    value: Option<String>,
    numeric: bool,
}

impl From<Pause> for PauseMessage {
    fn from(p: Pause) -> Self {
        let vars = p.vars.into_iter().map(VarMessage::from).collect();
        let tables = p.tables.iter().map(TableMessage::from).collect();
        let binds = p.binds.iter().map(|b| BindMessage { name: b.name.clone(), kind: b.kind.clone(), values: b.values.clone(), version: b.version, line: b.line }).collect();
        PauseMessage { line: p.line, at_end: p.at_end, dataset: p.dataset, row: p.row, vars, tables, note: p.note, binds }
    }
}

/// どこを実行するか
#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase", tag = "kind", content = "step")]
enum Target {
    /// 全部（F5）。work を空にしてから始める
    All,
    /// 最初のステップから、この番号（1 から）のステップまで。work を空にしてから始める
    Until(usize),
    /// この番号のステップだけ。work とバインド変数は、前の実行のものをそのまま使う
    Only(usize),
}

/// 画面に返す実行の結果
#[derive(Serialize, Default)]
struct RunReply {
    /// 構文の誤り・実行のエラー（あれば）
    error: Option<String>,
    /// 停止ボタンで、ステップの途中で止めた
    stopped: bool,
    /// 終わったステップの結果（上から順。エラーで止まったら、その前まで）
    steps: Vec<StepReply>,
    /// 書いたデータセット（書いた順。同じものに何度も書いたら最後の1つ）。中身は view_result で読む
    results: Vec<ResultReply>,
    /// エラーで止まったステップが、システム仮想データセット（sys.*）の中身が入りうるステップだった（AI への相談には、エラーの文を渡さない）
    secret_error: bool,
}

/// 結果の一覧の1つ
#[derive(Serialize)]
struct ResultReply {
    /// work.集計 など
    name: Option<String>,
    /// ステップの番号と、読んだデータセット（verb は、ステップの頭の文の名前。STREAM か、行を足すステップの APPEND）
    step: usize,
    dataset: String,
    verb: &'static str,
    line: usize,
    rows: usize,
    /// 書いた先の種類（Parquet・CSV など。ファイルの拡張子から。分からなければ空）
    kind: String,
    /// 先頭の数行（AI への相談用）。withheld なら空
    head: Table,
    /// システム仮想データセット（sys.*）の中身が入りうるので、AI への相談には中身を渡さない
    withheld: bool,
    /// ファイルの場所（ResultState に移す）
    #[serde(skip)]
    path: PathBuf,
}

/// 1ステップの結果
#[derive(Serialize)]
struct StepReply {
    /// 何番目のステップか（1 から）
    number: usize,
    /// STREAM の行と、読んだデータセット（見出し用。verb は、ステップの頭の文の名前。STREAM か、行を足すステップの APPEND）
    line: usize,
    dataset: String,
    verb: &'static str,
    /// 統計メッセージ（ログ）
    stats: Vec<String>,
    /// 文ごとにまとめた統計（ツリー）
    nodes: Vec<NodeReply>,
    /// 同じ数値を Markdown の箇条書きにしたもの（AI に相談）
    numbers: String,
    /// パンドラの箱
    pandora: Vec<String>,
    /// システム仮想データセット（sys.*）の中身が入りうるステップ（AI への相談には、記録とパンドラの箱を渡さない）
    secret: bool,
}

/// 文1つ分の統計（etl_engine::report::Node）
#[derive(Serialize)]
struct NodeReply {
    /// 文の行（ステップ全体のことなら null）
    line: Option<usize>,
    title: String,
    depth: usize,
    metrics: Vec<MetricReply>,
    texts: Vec<String>,
}

/// 数値1つ（etl_engine::report::Metric）
#[derive(Serialize)]
struct MetricReply {
    name: &'static str,
    /// 画面に出す形にした数値
    shown: String,
    /// 全体に対する割合（横棒にする）
    share: Option<ShareReply>,
}

#[derive(Serialize)]
struct ShareReply {
    ratio: f64,
    /// 全体（画面に出す形）
    of: String,
    /// 色（plain / safe / near / over）
    level: &'static str,
}

impl From<&report::Metric> for MetricReply {
    fn from(m: &report::Metric) -> Self {
        let level = |l| match l {
            Level::Plain => "plain",
            Level::Safe => "safe",
            Level::Near => "near",
            Level::Over => "over",
        };
        MetricReply { name: m.name, shown: m.amount.show(), share: m.share.map(|s| ShareReply { ratio: s.ratio, of: s.of.show(), level: level(s.level) }) }
    }
}

/// データセットの中身を、画面に送る形にしたもの
#[derive(Serialize)]
struct Table {
    columns: Vec<String>,
    /// 列ごとに、数値の列なら true（画面で右寄せにする）
    numeric: Vec<bool>,
    /// 列ごとに、ベクトルの列なら true（値は「短い表示 + タブ + 色の帯の元」。画面で色の帯にする）
    vector: Vec<bool>,
    /// 値は文字列にする（NULL は null）
    rows: Vec<Vec<Option<String>>>,
    /// rows の行の、データセットの中での番号（0 から）
    index: Vec<u64>,
    /// 条件に合った行の数（条件が無ければ total_rows と同じ）
    matched: u64,
    /// データセットの行の数
    total_rows: u64,
    /// 最後まで読んだか（false なら先頭だけを読んでいて、全部の行の数は分からない）
    complete: bool,
    /// 開いたものの種類（Parquet・CSV・DB。タブの印に使う）
    kind: &'static str,
    /// rows は、もう条件で絞った後の行（仮想データセット: 条件を where= として渡して作った。total_rows は、作る前の数ではない）
    filtered: bool,
}

/// スクリプトを実行する。breakpoints があればデバッグ実行（止まるたびに paused に様子を送る）。folder はスクリプトの中の相対パス（LIB 'data' など）の基準のフォルダ
#[tauri::command]
async fn run_script(
    source: String,
    folder: String,
    args: String,
    clear_work: bool,
    target: Target,
    live: Channel<String>,
    breakpoints: Option<Vec<BreakpointMessage>>,
    paused: Channel<PauseMessage>,
    progress: Channel<Progress>,
    work: State<'_, WorkState>,
    run: State<'_, RunState>,
    results: State<'_, ResultState>,
) -> Result<RunReply, String> {
    let work = match work.get_or_create() {
        Ok(work) => work,
        Err(e) => return Ok(RunReply { error: Some(e), ..RunReply::default() }),
    };
    let debugger = breakpoints.map(|breakpoints| {
        Arc::new(Debugger::new(breakpoints, move |p| {
            let _ = paused.send(p.into());
        }))
    });
    let progress: Box<dyn Fn(Progress) + Send + Sync> = Box::new(move |p| {
        let _ = progress.send(p);
    });
    let stopper = Arc::new(Stopper { debugger, progress: Some(progress), ..Stopper::default() });
    {
        let mut slot = run.0.lock().unwrap();
        if slot.is_some() {
            return Ok(RunReply { error: Some("前の実行がまだ動いています".into()), ..RunReply::default() });
        }
        *slot = Some(stopper.clone());
    }
    // LIVE; の途中経過は、動いている間に画面へ送る
    let log: exec::LiveLog = Arc::new(move |message: &str| {
        let _ = live.send(message.replace("Ctrl+C", "停止ボタン"));
    });
    let mut reply = run_in_thread(source, folder, args, clear_work, target, work, stopper, log).await;
    *results.paths.lock().unwrap() = reply.results.iter_mut().map(|r| std::mem::take(&mut r.path)).collect();
    run.0.lock().unwrap().take();
    Ok(reply)
}

/// 版をまとめ直すためのスクリプト（今のスクリプトの後ろに、書き直すステップを足したもの）と、そのステップの番号
fn vacuum_script(source: &str, dataset: &str) -> (String, usize) {
    (format!("{source}\nSTREAM {dataset};\n   OUTPUT {dataset};\nRUN;\n"), language::steps(source).len() + 1)
}

/// データセットの版をまとめ直す（プロパティの「版をまとめ直す…」）: 最新の姿で書き直して、前の版と消した行を無くす。
/// スクリプトの後ろに `STREAM 名前; OUTPUT 名前; RUN;` を足して、そのステップだけを動かす
/// （LIB の書き込みの許可・ROOT・work は、今のスクリプトのまま。work は空にしない）
#[tauri::command]
async fn vacuum_dataset(source: String, folder: String, args: Option<String>, dataset: String, work: State<'_, WorkState>, run: State<'_, RunState>) -> Result<(), String> {
    let work_dir = work.get_or_create()?;
    let Member::Parquet(path) = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset)? else {
        return Err("版をまとめ直せるのは、Parquet のデータセットだけです".into());
    };
    if etl_engine::update::list_of(&path).map_err(|e| e.to_string())?.is_empty() {
        return Err("このデータセットには、まとめ直す版がありません".into());
    }
    let (script, step) = vacuum_script(&source, &dataset);
    let stopper = Arc::new(Stopper::default());
    {
        let mut slot = run.0.lock().unwrap();
        if slot.is_some() {
            return Err("実行がまだ動いています。終わってから、もう一度押してください".into());
        }
        *slot = Some(stopper.clone());
    }
    let log: exec::LiveLog = Arc::new(|_: &str| {});
    let reply = run_in_thread(script, folder, args.unwrap_or_default(), false, Target::Only(step), work_dir, stopper, log).await;
    run.0.lock().unwrap().take();
    match reply.error {
        Some(e) => Err(e),
        None if reply.stopped => Err("途中で止まりました（データセットは、元のままです）".into()),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_in_thread(source: String, folder: String, args: String, clear_work: bool, target: Target, work: Arc<WorkDir>, stopper: Arc<Stopper>, log: exec::LiveLog) -> RunReply {
    let (tx, rx) = tokio::sync::oneshot::channel();
    // エンジンは大きなスタックの専用スレッドで、専用の tokio ランタイムを立てて動かす（CLI と同じ作り）
    let spawned = std::thread::Builder::new().name("engine".into()).stack_size(STACK_SIZE).spawn(move || {
        let reply = run_blocking(&source, &folder, &args, clear_work, target, &work, &stopper, log).unwrap_or_else(|e| RunReply { error: Some(e), ..RunReply::default() });
        let _ = tx.send(reply);
    });
    if let Err(e) = spawned {
        return RunReply { error: Some(format!("実行のスレッドを作れません: {e}")), ..RunReply::default() };
    }
    rx.await.unwrap_or_else(|_| RunReply { error: Some("実行が途中で止まりました".into()), ..RunReply::default() })
}

#[allow(clippy::too_many_arguments)]
fn run_blocking(source: &str, folder: &str, args: &str, clear_work: bool, target: Target, work: &WorkDir, stopper: &Stopper, log: exec::LiveLog) -> Result<RunReply, String> {
    // 選んだステップだけにしたスクリプト（行と桁は元のまま）。ほかのステップが書きかけでも実行できる
    let picked = match target {
        Target::All => Some(source.to_string()),
        Target::Until(n) => language::step_source(source, 1, n),
        Target::Only(n) => language::step_source(source, n, n),
    };
    let picked = picked.ok_or("実行するステップが見つかりません（スクリプトが変わったようです。もう一度ボタンを押してください）")?;
    let first = if let Target::Only(n) = target { n } else { 1 };
    let script = match parser::parse_script(&picked) {
        Ok(script) => script,
        Err(e) => return Err(e.to_string()),
    };
    // 相対パスの基準。今はプロセス全体の作業フォルダを切り替える（実行は一度に1つだけなので足りる）
    if !folder.trim().is_empty() {
        std::env::set_current_dir(folder.trim()).map_err(|e| format!("フォルダ「{folder}」に移れません: {e}"))?;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(STACK_SIZE)
        .build()
        .map_err(|e| format!("実行の準備ができません: {e}"))?;
    // 1つだけの実行のほかは、古いデータが混ざらないように work を空にしてから始める（コマンドで実行したときと同じ結果になる）。
    // 上のバーのチェックを外していれば、前の実行の結果を残したまま始める
    if clear_work && !matches!(target, Target::Only(_)) {
        work.clear().map_err(|e| e.message().into_owned())?;
    }
    // 引数の欄: 名前=値 を空白で区切って並べたもの（sys.args で受け取る）
    let mut script_args = Vec::new();
    for arg in args.split_whitespace() {
        etl_engine::sys_ds::push_arg(&mut script_args, arg)?;
    }
    let counters = Arc::new(etl_engine::progress::Progress::default());
    let options = RunOptions {
        threads: exec::default_threads(),
        args: script_args,
        stop: Some(stopper.finish.clone()),
        live_log: Some(log),
        debug: stopper.debugger.clone(),
        progress: Some(counters.clone()),
        // 1つだけの実行は、バインド変数も work と同じに、前の実行の値をそのまま使う
        keep_binds: matches!(target, Target::Only(_)),
        ..RunOptions::default()
    };
    // 今動いているステップの番号（0 は、動いていない）
    let current_step = Arc::new(Mutex::new(0usize));
    let full_name = |n: &str| if n.contains('.') { n.to_string() } else { format!("work.{n}") };
    // エンジンが知らせる名前は実際のデータセット名。スクリプトに @名前（データセット型のバインド変数）で書いた所は、
    // 図では @名前 の箱なので、その名前でも知らせる
    let shown_names = |n: &str, aliases: &[(String, Vec<String>)]| -> Vec<String> {
        let real = full_name(n);
        // バインド変数の値は、ライブラリ名の付かないデータセットの名前
        let member = real.split_once('.').map_or(real.as_str(), |(_, m)| m).to_lowercase();
        let same = |v: &String| v.to_lowercase() == member;
        let mut names: Vec<String> = aliases.iter().filter(|(_, values)| values.iter().any(same)).map(|(alias, _)| alias_box(alias, &real)).collect();
        names.insert(0, real);
        names
    };
    let alias_boxes = |aliases: &[(String, Vec<String>)]| -> Vec<(String, String)> {
        // (@名前, 値)。どのライブラリのデータセットかは、図の箱（ライブラリ名.@名前）が決める
        aliases.iter().flat_map(|(alias, values)| values.iter().map(|v| (alias.clone(), v.clone())).collect::<Vec<_>>()).collect()
    };
    // システム仮想データセット（sys.*）の中身が入りうるステップ（スクリプト全体での番号）。AI への相談に、その中身を渡さない
    let secret = language::sys_steps(source);
    let mut steps = Vec::new();
    let mut results: Vec<ResultReply> = Vec::new();
    let mut head_error = None;
    let mut on_event = |event: StepEvent<'_>| {
        let (n, result) = match event {
            StepEvent::Start(n, step) => {
                if let Some(progress) = &stopper.progress {
                    progress(Progress { step: first + n - 1, state: "start", written: Vec::new(), work: None, aliases: Vec::new() });
                    *current_step.lock().unwrap() = first + n - 1;
                }
                return stopper.live.store(step.stream.live.is_some(), Ordering::Relaxed);
            }
            StepEvent::Done(n, result) => (n, result),
        };
        let stream = &script.steps[n - 1].stream;
        if let Some(progress) = &stopper.progress {
            let aliases = counters.snapshot().aliases;
            let written = result.written.iter().filter_map(|d| d.name.as_ref().map(|n| (n, d.rows))).flat_map(|(n, rows)| shown_names(n, &aliases).into_iter().map(move |n| (n, rows))).collect();
            *current_step.lock().unwrap() = 0;
            progress(Progress { step: first + n - 1, state: "done", written, work: None, aliases: alias_boxes(&aliases) });
        }
        let is_secret = secret.contains(&(first + n - 1));
        for d in result.written {
            // sys.* の中身が入りうる結果は、先頭の行を読まない（0 行だけ読んで、列の名前だけにする）
            let head = match view_output(&d.path, None, if is_secret { 0 } else { SAMPLE_ROWS }, &AtomicBool::new(false)).and_then(to_table) {
                Ok(head) => head,
                Err(e) => {
                    head_error.get_or_insert(e);
                    continue;
                }
            };
            // 1レベルの名前は work のデータセット
            let name = d.name.map(|n| if n.contains('.') { n } else { format!("work.{n}") });
            results.retain(|r| !etl_engine::names::same(&r.path.to_string_lossy(), &d.path.to_string_lossy()));
            let kind = match d.path.extension().and_then(|e| e.to_str()).map(str::to_ascii_lowercase).as_deref() {
                Some("parquet") => "Parquet".to_string(),
                Some(e) => e.to_ascii_uppercase(),
                None => String::new(),
            };
            results.push(ResultReply { name, step: first + n - 1, dataset: stream.dataset.clone(), verb: if stream.append { "APPEND" } else { "STREAM" }, line: d.line, rows: d.rows, kind, head, withheld: is_secret, path: d.path });
        }
        let mut stats = result.stats;
        if n == 1 {
            stats.insert(0, Stat::whole(format!("WORK: {}（エディタを閉じるまで残ります）", work.path().display())));
        }
        let nodes = report::nodes(stream, &stats);
        let numbers = report::numbers_markdown(&nodes);
        let nodes = nodes
            .into_iter()
            .map(|n| NodeReply { line: n.line, title: n.title, depth: n.depth, metrics: n.metrics.iter().map(MetricReply::from).collect(), texts: n.texts })
            .collect();
        let stats = stats.iter().filter(|s| !s.is_empty()).map(|s| s.to_string()).collect();
        steps.push(StepReply { number: first + n - 1, line: stream.line, dataset: stream.dataset.clone(), verb: if stream.append { "APPEND" } else { "STREAM" }, stats, nodes, numbers, pandora: result.pandora.lines(), secret: is_secret });
    };
    // 進み具合は、0.25 秒ごとに数を見て、変わっていれば画面に送る（エンジンは数を足すだけ）
    let watching = Arc::new(AtomicBool::new(true));
    let ran = std::thread::scope(|scope| {
        let (watch, counters, current_step) = (watching.clone(), counters.clone(), current_step.clone());
        let stopper = &*stopper;
        scope.spawn(move || {
            let mut last: Option<(usize, WorkReply)> = None;
            let mut ticks = 0u32;
            while watch.load(Ordering::Relaxed) {
                // 終わったらすぐ抜けられるように、短く眠って5回に1回だけ見る
                std::thread::sleep(std::time::Duration::from_millis(50));
                ticks += 1;
                if ticks % 5 != 0 {
                    continue;
                }
                let step = *current_step.lock().unwrap();
                let Some(progress) = stopper.progress.as_ref().filter(|_| step > 0) else { continue };
                let snap = counters.snapshot();
                let a = &snap.aliases;
                // 表を作っているデータセットは、図の箱の名前（@名前 で書いていれば、そちら）
                let (table, how) = match &snap.work {
                    etl_engine::progress::Work::Table { how, dataset, .. } => (shown_names(dataset, a).pop(), Some(*how)),
                    _ => (None, None),
                };
                let work = WorkReply {
                    table,
                    how,
                    table_rows: snap.table_rows,
                    table_bytes: snap.table_bytes,
                    table_budget: snap.table_budget,
                    table_spilled: snap.table_spilled,
                    tables: snap.tables.iter().flat_map(|t| shown_names(&t.dataset, a).into_iter().map(move |n| (n, t.rows, t.bytes, t.budget, t.spilled))).collect(),
                    rows: snap.work == etl_engine::progress::Work::Rows,
                    input_rows: snap.input_rows,
                    input_total: snap.input_total,
                    outputs: snap.outputs.iter().flat_map(|(name, rows)| shown_names(name, a).into_iter().map(move |n| (n, *rows))).collect(),
                    groups: snap.groups.iter().flat_map(|g| shown_names(&g.dataset, a).into_iter().map(move |n| (n, g.groups, g.bytes, g.budget, g.spilled))).collect(),
                    recall: snap.recall.as_ref().map(|r| (r.groups, r.bytes, r.budget, r.spilled)),
                };
                if last.as_ref() != Some(&(step, work.clone())) {
                    progress(Progress { step, state: "work", written: Vec::new(), work: Some(work.clone()), aliases: alias_boxes(&snap.aliases) });
                    last = Some((step, work));
                }
            }
        });
        // すぐに止める合図が来たら、実行を捨てる（書きかけの OUTPUT の一時ファイルは片付く）
        let ran = runtime.block_on(async {
            tokio::select! {
                r = exec::run_script_in(&script, &options, work, &mut on_event) => Some(r),
                _ = stopper.abort.notified() => None,
            }
        });
        watching.store(false, Ordering::Relaxed);
        ran
    });
    drop(runtime); // ワーカーが止まるまで待つ（次の実行と work を取り合わないように）
    // デバッガで待っているときに止めると、実行はエラーで終わることもある。どちらでも「停止した」とする
    let stopped = ran.is_none() || stopper.debugger.as_ref().is_some_and(|d| d.stopped());
    let ran = ran.filter(|_| !stopped);
    let ran = ran.unwrap_or(Ok(()));
    // エラーで止まっても、終わったステップの結果は返す
    let error = ran.err().map(|e| e.message().into_owned()).or(head_error).map(|e| {
        // 前のステップが作るはずの work のデータが無い
        if matches!(target, Target::Only(n) if n > 1) && e.contains("データセット「work.") && e.contains("見つかりません") {
            format!("{e}\n前のステップをまだ実行していなければ、「ここまで実行」を使ってください")
        } else {
            e
        }
    });
    // エラーで止まったのは、終わったステップの次のステップ
    let secret_error = error.is_some() && secret.contains(&(first + steps.len()));
    Ok(RunReply { error, stopped, steps, results, secret_error })
}

/// データセットの中身を、画面に送る形（文字列）にする。実数の桁は CLI と同じく for_display で整える
fn to_table(view: View) -> Result<Table, String> {
    // for_display は実数を文字列にするので、その前の型で見る
    let columns = view.schema.fields().iter().map(|f| f.name().clone()).collect();
    let numeric = view.schema.fields().iter().map(|f| f.data_type().is_numeric()).collect();
    let vector: Vec<bool> = view.schema.fields().iter().map(|f| matches!(etl_engine::value::Kind::of(f.data_type()), etl_engine::value::Kind::Vector(_))).collect();
    let mut rows = Vec::with_capacity(view.index.len());
    let options = FormatOptions::default();
    for batch in &view.rows {
        // ベクトルの列は、色の帯にする形で送る（for_display の短い表示と置き換える）
        let vectors = batch
            .columns()
            .iter()
            .map(|a| etl_engine::display::vector_strings(a, etl_engine::display::vector_cell))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.message().into_owned())?;
        let batch = for_display(batch).map_err(|e| e.message().into_owned())?;
        let mut columns = batch.columns().to_vec();
        for (column, strings) in columns.iter_mut().zip(vectors) {
            if let Some(strings) = strings {
                *column = std::sync::Arc::new(strings);
            }
        }
        let batch = datafusion::arrow::array::RecordBatch::try_new(batch.schema(), columns).map_err(|e| e.to_string())?;
        let formatters = batch
            .columns()
            .iter()
            .map(|a| ArrayFormatter::try_new(a.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        rows.extend((0..batch.num_rows()).map(|r| batch.columns().iter().zip(&formatters).map(|(a, f)| (!a.is_null(r)).then(|| f.value(r).to_string())).collect()));
    }
    Ok(Table { columns, numeric, vector, rows, index: view.index, matched: view.matched, total_rows: view.total, complete: view.complete, kind: "", filtered: false })
}

/// 言語の情報（色分け・補完に使う語の一覧）
#[derive(Serialize)]
struct LanguageInfo {
    keywords: Vec<&'static str>,
    /// 文の名前の短い形（out・del など。変数の名前にもよくあるので、式の中ではキーワードの色にしない）
    short_keywords: Vec<&'static str>,
    options: Vec<&'static str>,
    types: Vec<&'static str>,
    aggregates: Vec<&'static str>,
    functions: Vec<&'static str>,
}

/// ライブラリのフォルダを、エクスプローラー（この PC のファイルの画面）で開く。在るフォルダだけ。
/// path が相対パスなら、folder（エディタのルートフォルダ）から数える
#[tauri::command]
fn open_folder(folder: &str, path: &str) -> Result<(), String> {
    let folder = std::path::Path::new(folder).join(path);
    if !folder.is_dir() {
        return Err(format!("フォルダ「{path}」がありません（まだ作られていないか、消されています）"));
    }
    tauri_plugin_opener::open_path(&folder, None::<&str>).map_err(|e| format!("フォルダ「{path}」を開けませんでした: {e}"))
}

/// work のフォルダを、エクスプローラーで開く（まだ一度も実行していなければ、空のフォルダを作って開く）
#[tauri::command]
fn open_work(work: State<'_, WorkState>) -> Result<(), String> {
    let work = work.get_or_create()?;
    tauri_plugin_opener::open_path(work.path(), None::<&str>).map_err(|e| format!("work のフォルダ「{}」を開けませんでした: {e}", work.path().display()))
}

/// work の中身を空にする（ツリーの「ワークをクリア」）。実行中は消さない
#[tauri::command]
fn clear_work(work: State<'_, WorkState>, run: State<'_, RunState>) -> Result<(), String> {
    // 消している間に実行が始まらないように、実行の印を持ったまま消す
    let running = run.0.lock().unwrap();
    if running.is_some() {
        return Err("実行中は、work を空にできません（実行が終わってから、もう一度選んでください）".into());
    }
    let slot = work.0.lock().unwrap();
    match &*slot {
        Some(work) => work.clear().map_err(|e| e.message().into_owned()),
        None => Ok(()),
    }
}

/// スクリプトの BIND の宣言に、bind の中身を合わせる（書いたらすぐ、実行しなくても bind.名前 ができる）。何か変えたら true。
/// BIND の文が打ちかけで読めないときと、実行中は、何もしない（終わった後に、画面がもう一度呼ぶ）
#[tauri::command(async)]
fn sync_binds(source: String, work: State<'_, WorkState>, run: State<'_, RunState>) -> Result<bool, String> {
    let Ok(decls) = parser::bind_decls(&source) else { return Ok(false) };
    // 合わせている間に実行が始まらないように、実行の印を持ったままにする
    let running = run.0.lock().unwrap();
    if running.is_some() || (decls.is_empty() && work.path().is_none()) {
        return Ok(false);
    }
    let work = work.get_or_create()?;
    // 別のスレッドで動かす（この命令は、もう動いている非同期の仕組みの中にいるので、ここでは待てない）
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
        runtime.block_on(exec::sync_binds(&decls, &work)).map_err(|e| e.message().into_owned())
    })
    .join()
    .map_err(|_| "途中で止まりました".to_string())?
}

/// バインドログで、1 つの版について画面へ渡す値の数（画面は先頭の 10 個を出し、マウスを置くとここまで見せる）
const BIND_LOG_VALUES: usize = 200;

/// 「バインドログ」の表: 宣言したバインド変数の、版ごとの値（名前, 版 1 から順の値の並び）。BIND の文が打ちかけで読めないなら None（画面は、前の表のまま）
#[tauri::command(async)]
fn bind_history(source: String, work: State<'_, WorkState>) -> Result<Option<Vec<(String, Vec<(Vec<String>, usize)>)>>, String> {
    let Ok(decls) = parser::bind_decls(&source) else { return Ok(None) };
    let slot = work.0.lock().unwrap().clone();
    let Some(work) = slot else { return Ok(Some(decls.into_iter().map(|d| (d.name, Vec::new())).collect())) };
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
        let rows = runtime.block_on(exec::bind_history(&decls, &work)).map_err(|e| e.message().into_owned())?;
        // 値の数に上限は無いので、画面には先頭の BIND_LOG_VALUES 個と、全部の数だけを渡す
        Ok(Some(rows.into_iter().map(|(name, versions)| (name, versions.into_iter().map(|mut v| { let n = v.len(); v.truncate(BIND_LOG_VALUES); (v, n) }).collect())).collect()))
    })
    .join()
    .map_err(|_| "途中で止まりました".to_string())?
}

/// バインド変数 name の中身を、宣言の初期値に戻す（ツリーの bind の下の「初期化」）。実行中はできない
#[tauri::command(async)]
fn reset_bind(source: String, name: String, work: State<'_, WorkState>, run: State<'_, RunState>) -> Result<(), String> {
    let running = run.0.lock().unwrap();
    if running.is_some() {
        return Err("実行中は、初期化できません（実行が終わってから、もう一度選んでください）".into());
    }
    let decls = parser::bind_decls(&source).map_err(|e| format!("BIND の文に誤りがあるので、初期値を読めません（直してから、もう一度選んでください）: {e}"))?;
    let slot = work.0.lock().unwrap();
    match &*slot {
        Some(work) => exec::reset_bind(&decls, &name, work).map_err(|e| e.message().into_owned()),
        None => Ok(()),
    }
}

/// エンジンが作る文の言語を、画面の言語（ヘルプ → 言語）に合わせる。画面が起動したときに呼ぶ。
/// 今は土台だけで、エンジンの文はまだ日本語のまま（etl_engine::i18n）
#[tauri::command]
fn set_language(language: &str) -> Result<(), String> {
    let language = etl_engine::i18n::Language::from_name(language).ok_or_else(|| format!("知らない言語です: {language}（ja か en）"))?;
    etl_engine::i18n::set_language(language);
    Ok(())
}

/// このアプリ自身の情報（ヘルプ → ライセンス情報 の画面のいちばん上に出す）: (名前, 版, 説明, Tauri の版)
#[tauri::command]
fn app_info(app: tauri::AppHandle) -> (String, String, &'static str, &'static str) {
    let info = app.package_info();
    (info.name.clone(), info.version.to_string(), env!("CARGO_PKG_DESCRIPTION"), tauri::VERSION)
}

#[tauri::command]
fn language_info() -> LanguageInfo {
    LanguageInfo {
        keywords: language::KEYWORDS.to_vec(),
        short_keywords: etl_engine::parser::SHORT_KEYWORDS.iter().map(|(short, _)| *short).collect(),
        options: language::OPTIONS.to_vec(),
        types: language::TYPES.to_vec(),
        aggregates: language::AGGREGATES.to_vec(),
        functions: language::functions(),
    }
}

/// エディタに出す誤り（etl_engine::language::Diagnostic を画面に送る形）
#[derive(Serialize)]
struct Diagnostic {
    line: usize,
    col: usize,
    end_col: usize,
    message: String,
    /// 注意（実行はできる）なら true
    warning: bool,
}

/// フローの図のステップ（etl_engine::language::FlowStep を画面に送る形）
#[derive(Serialize)]
struct FlowStep {
    number: usize,
    line: usize,
    /// (名前, stream / lookup / foreach, 行)
    reads: Vec<(String, &'static str, usize)>,
    /// (名前, 行, 集計か)
    writes: Vec<(String, usize, bool)>,
    live: bool,
    broken: bool,
    /// 行を足すステップ（APPEND データセット;）なら、足す先
    append: Option<String>,
}

/// スクリプトの、ステップごとの読むデータセットと書くデータセット（フローの図。データは開かない）
#[tauri::command]
fn flow_script(source: String) -> Vec<FlowStep> {
    etl_engine::language::flow(&source)
        .into_iter()
        .map(|s| FlowStep {
            number: s.number,
            line: s.line,
            reads: s.reads.into_iter().map(|r| (r.name, r.how, r.line)).collect(),
            writes: s.writes.into_iter().map(|w| (w.name, w.line, w.group_by)).collect(),
            live: s.live,
            broken: s.broken,
            append: s.append,
        })
        .collect()
}

/// datasets のうち、版（UPDATE・DELETE・INSERT。リファレンス 7章）のある Parquet の (名前, 最新の版, 更新分の行の数, 消した行の数, 足した行の数)。
/// ファイルの終わりの目録だけを読む（フローの図の、データセットの箱に出す）
#[tauri::command(async)]
fn list_updates(source: String, folder: String, datasets: Vec<String>, work: State<'_, WorkState>) -> Vec<(String, u32, u64, u64, u64)> {
    let work = work.path();
    datasets
        .into_iter()
        .filter_map(|name| {
            let Ok(Member::Parquet(path)) = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, &name) else { return None };
            let updates = etl_engine::update::list_of(&path).ok()?;
            let last = updates.last()?.version;
            let rows = |deleted: bool, inserted: bool| updates.iter().filter(|u| u.deleted == deleted && u.inserted == inserted).map(|u| u.rows).sum();
            Some((name, last, rows(false, false), rows(true, false), rows(false, true)))
        })
        .collect()
}

/// datasets のうち、前方一致の指定（ライブラリ.名前の頭:）の (書いたとおりの指定, 今、名前の合うデータセットの数)。
/// フォルダの中の名前だけを見る（フローの図の、前方一致の箱に出す）
#[tauri::command(async)]
fn list_prefix_counts(source: String, folder: String, datasets: Vec<String>, work: State<'_, WorkState>) -> Vec<(String, usize)> {
    let work = work.path();
    datasets
        .into_iter()
        .filter_map(|name| {
            let (lib, head) = name.strip_suffix(':')?.split_once('.')?;
            let head = head.to_lowercase();
            let members = language::members(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, lib);
            let count = members.iter().filter(|m| m.to_lowercase().starts_with(&head)).count();
            Some((name, count))
        })
        .collect()
}

/// datasets のうち、HIVE のライブラリのデータセットの (名前, フォルダを分けている列。浅い順)。
/// フォルダの名前だけを見る（ツリーの、データセットの右に出す）
#[tauri::command(async)]
fn list_partitions(source: String, folder: String, datasets: Vec<String>, work: State<'_, WorkState>) -> Vec<(String, Vec<String>)> {
    let work = work.path();
    datasets
        .into_iter()
        .filter_map(|name| {
            let Ok(Member::Hive(dir)) = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, &name) else { return None };
            let layout = etl_engine::hive::scan(&dir, &name).ok()?;
            Some((name, layout.partitions.into_iter().map(|(column, _)| column).collect()))
        })
        .collect()
}

/// datasets のうち、EXCEL のライブラリのデータセットの (名前, テーブルか（シートなら false）)。
/// ツリーの、データセットの右に [シート]・[テーブル] と出す
#[tauri::command(async)]
fn list_excel_kinds(source: String, folder: String, datasets: Vec<String>, work: State<'_, WorkState>) -> Vec<(String, bool)> {
    let work = work.path();
    datasets
        .into_iter()
        .filter_map(|name| {
            let Ok(Member::Csv { def, .. }) = language::locate(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, &name) else { return None };
            Some((name, def.excel?.table))
        })
        .collect()
}

/// スクリプトを確かめ、構文の誤りと注意を返す（打つたびに呼ばれるので、データは開かない）
#[tauri::command]
fn check_script(source: String) -> Vec<Diagnostic> {
    etl_engine::language::check(&source)
        .into_iter()
        .map(|d| Diagnostic { line: d.line, col: d.col, end_col: d.end_col, message: d.message, warning: d.warning })
        .collect()
}

/// 補完の候補（etl_engine::language::Completion を画面に送る形）
#[derive(Serialize)]
struct Completion {
    label: String,
    /// keyword / option / function / type / name / dataset / column
    kind: &'static str,
    insert: String,
    detail: String,
    order: u8,
}

/// カーソルの位置（行・桁は 1 から、桁は UTF-16）で出す補完の候補。folder は LIB の相対パスの基準
#[tauri::command]
fn complete_script(source: String, line: usize, col: usize, folder: String, work: State<'_, WorkState>) -> Vec<Completion> {
    use etl_engine::language::{complete, CompletionKind};
    complete(&source, line, col, Places { base: Path::new(folder.trim()), work: work.path().as_deref() })
        .into_iter()
        .map(|c| Completion {
            label: c.label,
            kind: match c.kind {
                CompletionKind::Keyword => "keyword",
                CompletionKind::Option => "option",
                CompletionKind::Function => "function",
                CompletionKind::Type => "type",
                CompletionKind::Name => "name",
                CompletionKind::Dataset => "dataset",
                CompletionKind::Column => "column",
            },
            insert: c.insert,
            detail: c.detail,
            order: c.order,
        })
        .collect()
}

/// ホバーの説明（etl_engine::language::Hover を画面に送る形）
#[derive(Serialize)]
struct Hover {
    line: usize,
    col: usize,
    end_col: usize,
    markdown: String,
}

/// カーソルの位置の語の説明（無ければ None）。folder は LIB の相対パスの基準
#[tauri::command]
fn hover_script(source: String, line: usize, col: usize, folder: String, work: State<'_, WorkState>) -> Option<Hover> {
    etl_engine::language::hover(&source, line, col, Places { base: Path::new(folder.trim()), work: work.path().as_deref() })
        .map(|h| Hover { line: h.line, col: h.col, end_col: h.end_col, markdown: h.markdown })
}

/// 画面で選んだ、AI に渡すもの（etl_engine::share::Ask）
#[derive(Deserialize)]
struct AskMessage {
    request: String,
    columns: bool,
    extra: Vec<String>,
    paths: bool,
    stats: Option<String>,
    log: Option<String>,
    pandora: Option<String>,
    values: Option<String>,
    stale: bool,
}

/// AI に渡す Markdown を作る（画面に出すだけで、外には送らない）
#[tauri::command]
fn ask_markdown(source: String, folder: String, ask: AskMessage, work: State<'_, WorkState>) -> String {
    let ask = etl_engine::share::Ask {
        request: ask.request,
        columns: ask.columns,
        extra: ask.extra,
        paths: ask.paths,
        stats: ask.stats,
        log: ask.log,
        pandora: ask.pandora,
        values: ask.values,
        stale: ask.stale,
    };
    etl_engine::share::ask_markdown(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &ask)
}

/// AI の返事の中の書き換え1つ（etl_engine::rewrite）
#[derive(Serialize)]
struct RewriteReply {
    /// 当てられるもの
    edit: Option<EditMessage>,
    /// 当てられない理由
    error: Option<String>,
}

#[derive(Serialize)]
struct EditMessage {
    /// 置き換える範囲（行・桁は 1 から、桁は UTF-16）
    start: (usize, usize),
    end: (usize, usize),
    text: String,
    /// 当てた後のスクリプト全体
    result: String,
    notes: Vec<String>,
}

/// AI の返事から書き換えを拾い、今のスクリプトのどこに当たるかを調べる（スクリプトは変えない）
#[tauri::command]
fn find_rewrites(source: String, reply: String) -> Vec<RewriteReply> {
    use etl_engine::rewrite::{locate, parse};
    parse(&reply)
        .into_iter()
        .map(|r| match r.and_then(|r| locate(&source, &r)) {
            Ok(e) => RewriteReply { edit: Some(EditMessage { start: e.start, end: e.end, text: e.text, result: e.result, notes: e.notes }), error: None },
            Err(e) => RewriteReply { edit: None, error: Some(e) },
        })
        .collect()
}

/// リファレンスを1つのファイルにして、ダウンロードのフォルダに保存する。保存した場所を返す
#[tauri::command]
fn save_reference(app: tauri::AppHandle) -> Result<String, String> {
    let dir = app.path().download_dir().map_err(|e| format!("ダウンロードのフォルダが分かりません: {e}"))?;
    keep_reference(&dir, &etl_engine::share::today(), &etl_engine::share::reference_id(), &etl_engine::share::reference()).map(|p| p.display().to_string()).map_err(|e| format!("保存できませんでした: {e}"))
}

/// 日付と番号を名前に入れて保存する。同じ番号・同じ中身のものを前に保存していれば、それを使う
fn keep_reference(dir: &Path, date: &str, id: &str, text: &str) -> std::io::Result<std::path::PathBuf> {
    const STEM: &str = "ETLリファレンス";
    for e in std::fs::read_dir(dir)?.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name.starts_with(STEM) && name.contains(id) && std::fs::read(e.path()).is_ok_and(|old| old == text.as_bytes()) {
            return Ok(e.path());
        }
    }
    save_new(dir, &format!("{STEM}_{date}_{id}"), "md", text)
}

/// 同じ中身のファイルがあればそのまま使い、違う中身のファイルは上書きせずに番号を付ける
fn save_new(dir: &Path, stem: &str, ext: &str, text: &str) -> std::io::Result<std::path::PathBuf> {
    for n in 1.. {
        let path = dir.join(if n == 1 { format!("{stem}.{ext}") } else { format!("{stem} ({n}).{ext}") });
        match std::fs::read(&path) {
            Ok(old) if old == text.as_bytes() => return Ok(path),
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return std::fs::write(&path, text).map(|_| path),
            Err(e) => return Err(e),
        }
    }
    unreachable!()
}

/// ツリーのライブラリ（etl_engine::language::LibraryInfo を画面に送る形）
#[derive(Serialize)]
struct Library {
    name: String,
    path: String,
    note: Option<String>,
    /// LIB の文に書いたままの場所（ROOT を足す前。ツリーに出す）
    written: String,
    /// 書いてよいこと（read・write・append）
    access: &'static str,
}

// ツリーの命令は、共有フォルダが遅くても画面が止まらないように、画面とは別のスレッドで動かす（async）

/// スクリプトの LIB のライブラリ。folder は相対パスの基準
#[tauri::command(async)]
fn list_libraries(source: String, folder: String, work: State<'_, WorkState>) -> Vec<Library> {
    etl_engine::language::libraries(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() })
        .into_iter()
        .map(|l| Library { name: l.name, path: l.path, note: l.note, written: l.written, access: l.access })
        .collect()
}

/// ライブラリにあるデータセットの名前
#[tauri::command(async)]
fn list_datasets(source: String, folder: String, library: String, work: State<'_, WorkState>) -> Vec<String> {
    etl_engine::language::members(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &library)
}

/// ライブラリの定義（.ysgio と .vds）の仮想データセット: (名前, 種類)。種類は vds・api・embedding（読めない定義は空）
#[tauri::command(async)]
fn list_definitions(source: String, folder: String, library: String, work: State<'_, WorkState>) -> Vec<(String, String)> {
    let work = work.path();
    etl_engine::language::virtual_members(&source, Places { base: Path::new(folder.trim()), work: work.as_deref() }, &library)
}

/// スクリプトのファイル: (ファイルのパス, そのフォルダ, 中身)
type ScriptFile = (String, String, String);

fn folder_of(path: &Path) -> String {
    path.parent().map(|p| p.display().to_string()).unwrap_or_default()
}

/// スクリプトのファイルを読む（UTF-8。頭の BOM は外す）
fn read_script(path: &Path) -> Result<ScriptFile, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("{} を読めませんでした: {e}", path.display()))?;
    let text = String::from_utf8(bytes).map_err(|_| format!("{} は UTF-8 のテキストではありません", path.display()))?;
    Ok((path.display().to_string(), folder_of(path), text.strip_prefix('\u{feff}').unwrap_or(&text).to_string()))
}

/// ファイルを選ぶ画面・確かめる画面は、エディタのウインドウを親にする（set_parent / parent）。
/// 親が無いと、画面がエディタの後ろに隠れたまま残り、その間は「開く」も「保存」も何も起きなくなる
///
/// 「開く」: スクリプトのファイルを選んで読む。選ばなければ None。folder は、最初に見せるフォルダ
#[tauri::command(async)]
fn open_script(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<ScriptFile>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("スクリプトを開く").add_filter("スクリプト（*.ysg）", &["ysg"]).add_filter("すべてのファイル", &["*"]);
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_file() else { return Ok(None) };
    read_script(&picked.into_path().map_err(|e| e.to_string())?).map(Some)
}

/// ルートフォルダを選ぶ。選ばなければ None
#[tauri::command(async)]
fn pick_folder(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("ルートフォルダを選ぶ（相対パスの基準）");
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_folder() else { return Ok(None) };
    Ok(Some(picked.into_path().map_err(|e| e.to_string())?.display().to_string()))
}

/// Excel のファイルを選ぶ（インポート設定の追加）。選ばなければ None。
/// ルートフォルダ folder の中のファイルは、そこから見た場所（/ 区切り）で返す
#[tauri::command(async)]
fn pick_excel(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("Excel のファイルを選ぶ").add_filter("Excel（*.xlsx・*.xlsm）", &["xlsx", "xlsm"]);
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_file() else { return Ok(None) };
    let path = picked.into_path().map_err(|e| e.to_string())?;
    let shown = match path.strip_prefix(folder.trim()) {
        Ok(inside) if !folder.trim().is_empty() => inside.display().to_string(),
        _ => path.display().to_string(),
    };
    Ok(Some(shown.replace('\\', "/")))
}

/// ライブラリにするフォルダを選ぶ（インポート設定の追加）。選ばなければ None。
/// ルートフォルダ folder の中のフォルダは、そこから見た場所（/ 区切り）で返す
#[tauri::command(async)]
fn pick_library_folder(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("ライブラリにするフォルダを選ぶ");
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_folder() else { return Ok(None) };
    let path = picked.into_path().map_err(|e| e.to_string())?;
    let shown = match path.strip_prefix(folder.trim()) {
        Ok(inside) if !folder.trim().is_empty() && !inside.as_os_str().is_empty() => inside.display().to_string(),
        _ => path.display().to_string(),
    };
    Ok(Some(shown.replace('\\', "/")))
}

/// 書き出す CSV のファイルの場所と名前を選ぶ（エクスポート）。選ばなければ None。
/// ルートフォルダ folder の中なら、そこから見た場所（/ 区切り）で返す
#[tauri::command(async)]
fn pick_csv_target(app: tauri::AppHandle, window: tauri::Window, folder: String, name: String) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let name = Path::new(&name).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let mut dialog = app.dialog().file().set_parent(&window).set_title("書き出す CSV のファイル").add_filter("CSV（*.csv）", &["csv"]).set_file_name(name);
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_save_file() else { return Ok(None) };
    let path = picked.into_path().map_err(|e| e.to_string())?;
    let shown = match path.strip_prefix(folder.trim()) {
        Ok(inside) if !folder.trim().is_empty() => inside.display().to_string(),
        _ => path.display().to_string(),
    };
    Ok(Some(shown.replace('\\', "/")))
}

/// CSV のファイルを選ぶ（インポート設定の追加）。選ばなければ None。
/// 返すのは (そのファイルのあるフォルダ, ファイルの名前（拡張子なし）)。ルートフォルダ folder の中のフォルダは、そこから見た場所（/ 区切り）
#[tauri::command(async)]
fn pick_csv(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<(String, String, String)>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("CSV のファイルを選ぶ（そのフォルダが、ライブラリになります）").add_filter("CSV（*.csv）", &["csv"]).add_filter("すべてのファイル（*.*）", &["*"]);
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_file() else { return Ok(None) };
    let path = picked.into_path().map_err(|e| e.to_string())?;
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default().to_string();
    let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
    let shown = match dir.strip_prefix(folder.trim()) {
        Ok(inside) if !folder.trim().is_empty() && !inside.as_os_str().is_empty() => inside.display().to_string(),
        _ => dir.display().to_string(),
    };
    let ext = path.extension().and_then(|s| s.to_str()).unwrap_or_default().to_string();
    Ok(Some((shown.replace('\\', "/"), stem, ext)))
}

/// Parquet のファイルを選ぶ（インポート設定の追加）。選ばなければ None。返すのは、そのファイルのあるフォルダ（pick_csv と同じ書き方）
#[tauri::command(async)]
fn pick_parquet(app: tauri::AppHandle, window: tauri::Window, folder: String) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("Parquet のファイルを選ぶ（そのフォルダが、ライブラリになります）").add_filter("Parquet（*.parquet）", &["parquet"]);
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_pick_file() else { return Ok(None) };
    let path = picked.into_path().map_err(|e| e.to_string())?;
    let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
    let shown = match dir.strip_prefix(folder.trim()) {
        Ok(inside) if !folder.trim().is_empty() && !inside.as_os_str().is_empty() => inside.display().to_string(),
        _ => dir.display().to_string(),
    };
    Ok(Some(shown.replace('\\', "/")))
}

/// フォルダの中の CSV の名前（拡張子なし。名前の順）。path は、ルートフォルダ folder から見た場所でもよい
#[tauri::command(async)]
fn csv_files(folder: String, path: String, options: Vec<(String, String)>) -> Result<Vec<String>, String> {
    // options の filter=（名前の形.拡張子）に合うファイルだけ。無ければ *.csv
    let def = etl_engine::parser::csv_def(&options)?;
    let dir = Path::new(folder.trim()).join(path.trim());
    if !dir.is_dir() {
        return Err(format!("フォルダがありません: {}", dir.display()));
    }
    let mut names: Vec<String> = std::fs::read_dir(&dir)
        .map_err(|e| format!("{} を開けません: {e}", dir.display()))?
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e.eq_ignore_ascii_case(def.extension())))
        .filter_map(|p| p.file_stem().and_then(|s| s.to_str()).map(str::to_string))
        .filter(|stem| def.accepts(stem))
        .collect();
    names.sort();
    Ok(names)
}

/// CSV の先頭の SAMPLE_ROWS 行を、ただの表として返す: (ファイルの何行目か, 項目の並び)。インポート設定の追加のウインドウに出す。
/// options（名前, 値）からは、区切り・引用符・parser=self だけを使う（読み始める行・見出しは、画面が行の色で見せる）
#[tauri::command(async)]
fn csv_sample(folder: String, path: String, file: String, options: Vec<(String, String)>) -> Result<Vec<(u64, Vec<String>)>, String> {
    const SAMPLE_ROWS: usize = 50;
    let def = etl_engine::parser::csv_def(&options)?;
    let csv = Path::new(folder.trim()).join(path.trim()).join(format!("{file}.{}", def.extension()));
    etl_engine::csv::sample_rows(&csv, &def, SAMPLE_ROWS)
}

/// Excel のファイルの中のデータセット: (名前, テーブルか)。path は、ルートフォルダ folder から見た場所でもよい
#[tauri::command(async)]
fn excel_entries(folder: String, path: String, filter: Option<String>) -> Result<Vec<(String, bool)>, String> {
    let file = Path::new(folder.trim()).join(path.trim());
    if !etl_engine::excel::is_excel_path(path.trim()) {
        return Err("Excel のファイル（.xlsx・.xlsm）を書きます".into());
    }
    if !file.is_file() {
        return Err(format!("ファイルがありません: {}", file.display()));
    }
    // filter（名前の形）があれば、合うシート・テーブルだけ
    let def = etl_engine::parser::CsvDef { filter: filter.filter(|f| !f.trim().is_empty()), ..etl_engine::parser::CsvDef::text() };
    Ok(etl_engine::excel::entries_of(&file, &def)?.into_iter().map(|e| (e.name, e.source.table)).collect())
}

/// Excel のシートかテーブル（データセットの名前 name）の、先頭の行を、ただの表として返す（インポート設定のウインドウ）:
/// (テーブルか, 一番左の列（0 = A 列）, [(Excel の行番号, セルの並び)])
#[tauri::command(async)]
fn excel_sample(folder: String, path: String, name: String) -> Result<(bool, u32, Vec<(u64, Vec<String>)>), String> {
    const SAMPLE_ROWS: usize = 50;
    let file = Path::new(folder.trim()).join(path.trim());
    let entries = etl_engine::excel::entries(&file)?;
    let entry = entries.iter().find(|e| e.name == name).ok_or_else(|| format!("「{name}」が、ファイルにありません"))?;
    let sample = etl_engine::excel::sample_rows(&file, &entry.source, SAMPLE_ROWS)?;
    Ok((sample.table, sample.first_column, sample.rows))
}

/// この PC の「ODBC データ ソース」（DSN）: (名前, ドライバーの名前)。DB のインポート設定で選ぶ
#[tauri::command(async)]
fn odbc_sources() -> Result<Vec<(String, String)>, String> {
    etl_engine::db_out::data_sources().map_err(|e| e.message().into_owned())
}

/// ライブラリの文 statement のライブラリ library に、つないで、表の名前を並べる（DB のインポート設定）。つなげなければ、その理由
#[tauri::command(async)]
fn library_tables(statement: String, folder: String, library: String) -> Result<Vec<String>, String> {
    language::members_checked(&statement, Places { base: Path::new(folder.trim()), work: None }, &library)
}

/// ライブラリの文 statement の、データセット dataset（ライブラリ名.表）の、先頭の SAMPLE_ROWS 行（DB のインポート設定の表）
#[tauri::command(async)]
fn library_sample(statement: String, folder: String, dataset: String) -> Result<Table, String> {
    const SAMPLE_ROWS: usize = 50;
    let member = language::locate(&statement, Places { base: Path::new(folder.trim()), work: None }, &dataset)?;
    let cancel = AtomicBool::new(false);
    let def = match member {
        Member::Db { def } => def,
        // Parquet のライブラリ（LIB）のデータセット
        Member::Parquet(path) => return etl_engine::view::view_version(&path, None, None, SAMPLE_ROWS, &cancel).and_then(to_table),
        // HIVE のライブラリのデータセット（HIVE 形式の Parquet のフォルダ）
        Member::Hive(dir) => {
            return std::thread::spawn(move || {
                let cancel = AtomicBool::new(false);
                let view = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())
                    .and_then(|rt| rt.block_on(etl_engine::view::view_hive(&dir, &dataset, None, SAMPLE_ROWS, &cancel)))?;
                to_table(view)
            })
            .join()
            .map_err(|_| "読み込みが途中で止まりました".to_string())?
        }
        _ => return Err("ここでは、中身を出せません".into()),
    };
    // 別のスレッドで読む（この命令は、もう動いている非同期の仕組みの中にいるので、ここでは待てない）
    std::thread::spawn(move || {
        let cancel = AtomicBool::new(false);
        let view = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())
            .and_then(|rt| rt.block_on(etl_engine::view::view_db(&def, &dataset, None, SAMPLE_ROWS, &cancel)))?;
        to_table(view)
    })
    .join()
    .map_err(|_| "読み込みが途中で止まりました".to_string())?
}

/// HIVE のライブラリのデータセット dataset の、フォルダを分ける列（パーティションキー）の名前。HIVE のインポート設定の表で、色を変える
#[tauri::command(async)]
fn hive_keys(statement: String, folder: String, dataset: String) -> Result<Vec<String>, String> {
    let member = language::locate(&statement, Places { base: Path::new(folder.trim()), work: None }, &dataset)?;
    let Member::Hive(dir) = member else { return Ok(Vec::new()) };
    let layout = etl_engine::hive::scan(&dir, &dataset).map_err(|e| e.message().into_owned())?;
    Ok(layout.partitions.iter().map(|p| p.0.clone()).collect())
}

/// 名前が name のライブラリの文に書いてある、場所とオプション（ライブラリのプロパティ）: (種類, 場所, オプション)。無ければ None
#[tauri::command]
fn library_statement(source: String, name: String) -> Option<(&'static str, String, Vec<(String, String)>)> {
    language::library_statement(&source, &name).map(|s| (s.kind, s.path, s.options))
}

/// 名前が name のライブラリの文を、statement に置き換えたスクリプト（その文が無ければ None）
#[tauri::command]
fn replace_library(source: String, name: String, statement: String) -> Option<String> {
    language::replace_library(&source, &name, &statement)
}

/// スクリプトに、ライブラリの文を差し込んだスクリプト（今あるライブラリの文の、次の行に）
#[tauri::command]
fn with_library(source: String, statement: String) -> String {
    language::with_library(&source, &statement)
}

/// エクスポートのコードを差し込んだスクリプト（エディタの「エクスポート…」）
#[derive(Serialize)]
struct ExportEdit {
    /// 差し込んだ後のスクリプトの全部
    text: String,
    /// 差し込んだステップの行（1 から）
    line: usize,
    /// 差し込むコード（ウインドウに出す。新しいライブラリの文と、ステップ）
    code: String,
}

/// 新しく足す出力先のフォルダが無ければ、知らせる（実行したときのエラーを、先に）
fn check_new_folder(text: &str, folder: &str, statement: Option<&str>, target: &str, work: &WorkState) -> Result<(), String> {
    // CSV のファイルに直接書くとき（OUTPUT CSV 'ファイル'）
    if let Some(file) = language::csv_file_path(text, target) {
        let path = Path::new(folder.trim()).join(&file);
        return match path.parent() {
            _ if path.is_dir() => Err(format!("「{file}」はフォルダです（ファイルの名前まで書きます）")),
            Some(dir) if !dir.as_os_str().is_empty() && !dir.is_dir() => Err(format!("フォルダ「{}」がありません（先に作っておきます。「選択…」の画面でも作れます）", Path::new(&file).parent().unwrap_or(dir).display())),
            _ => Ok(()),
        };
    }
    if statement.is_none_or(|s| s.starts_with("ODBC")) {
        return Ok(());
    }
    let lib = target.split('.').next().unwrap_or_default();
    let found = language::libraries(text, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }).into_iter().find(|l| l.name.eq_ignore_ascii_case(lib));
    match found.filter(|l| l.note.as_deref() == Some("フォルダが見つかりません")) {
        Some(l) => Err(format!("フォルダ「{}」がありません（先に作っておきます。「選択…」の画面でも作れます）", l.written)),
        None => Ok(()),
    }
}

/// 差し込んだ文（ライブラリの文と、lines の行）に誤りがあれば、その説明（前からある誤りは、ここでは出さない）
fn check_inserted(text: &str, statement: Option<&str>, lines: std::ops::Range<usize>) -> Result<(), String> {
    let lib_line = statement.and_then(|s| text.lines().position(|l| l == s)).map(|n| n + 1);
    match language::check(text).into_iter().find(|d| !d.warning && (Some(d.line) == lib_line || lines.contains(&d.line))) {
        Some(d) => Err(d.message),
        None => Ok(()),
    }
}

/// ステップの右クリック →「エクスポート設定…」のウインドウに出すもの（insert::StepExport）
#[derive(Serialize)]
struct StepExport {
    variables: Vec<StreamColumn>,
    complete: bool,
    grouped: bool,
    taken: Vec<String>,
    name: String,
}

/// line 行目は、「エクスポート設定…」を使えるステップの中か（右クリックのメニューに出すか）
#[tauri::command]
fn in_step(source: &str, line: usize) -> bool {
    insert::in_closed_step(source, line)
}

/// line 行目を含むステップの変数など
#[tauri::command(async)]
fn step_export(source: String, folder: String, line: usize, work: State<'_, WorkState>) -> Option<StepExport> {
    let work = work.path();
    let s = insert::step_export(&source, line, Places { base: Path::new(folder.trim()), work: work.as_deref() })?;
    let variables = s.variables.into_iter().map(|(name, ty, writable)| StreamColumn { name, ty, writable }).collect();
    Some(StepExport { variables, complete: s.complete, grouped: s.grouped, taken: s.taken, name: s.name })
}

/// line 行目を含むステップの RUN; の前に、target へ書き出す OUTPUT を差し込む。
/// names は、drop が false なら書き出す変数、true なら除く変数（空なら全部を書き出す）
#[tauri::command(async)]
#[allow(clippy::too_many_arguments)]
fn step_export_code(source: String, folder: String, line: usize, statement: Option<String>, target: String, names: Vec<String>, drop: bool, work: State<'_, WorkState>) -> Result<ExportEdit, String> {
    let (text, line, output) = insert::with_step_output(&source, line, statement.as_deref(), &target, &names, drop).ok_or("差し込むステップが見つかりません")?;
    check_new_folder(&text, &folder, statement.as_deref(), &target, &work)?;
    check_inserted(&text, statement.as_deref(), line..line + 1)?;
    let code = statement.map_or(output.clone(), |s| format!("{s}\n\n{output}"));
    Ok(ExportEdit { text, line, code })
}

/// データセット dataset を target（ライブラリ.名前）に書き出すコードを、スクリプトに差し込む。
/// statement は、新しく足すライブラリの文（今あるライブラリに書くなら None）。差し込んだ結果に誤りがあれば、その説明
#[tauri::command(async)]
fn export_code(source: String, folder: String, statement: Option<String>, dataset: String, target: String, work: State<'_, WorkState>) -> Result<ExportEdit, String> {
    let (text, line) = language::with_export(&source, statement.as_deref(), &dataset, &target);
    check_new_folder(&text, &folder, statement.as_deref(), &target, &work)?;
    let step = language::export_step(&dataset, &target);
    check_inserted(&text, statement.as_deref(), line..line + 3)?;
    let code = match &statement {
        Some(s) => format!("{s}\n\n{step}"),
        None => step,
    };
    Ok(ExportEdit { text, line, code })
}

/// スクリプトの最初の ROOT の文のフォルダを folder にしたスクリプト（無ければ足す）
#[tauri::command]
fn with_root(source: String, folder: String) -> String {
    language::with_root(&source, &folder)
}

/// エディタを終わる
#[tauri::command]
fn exit_app(app: tauri::AppHandle) {
    app.exit(0);
}

/// 前に開いていたファイルを、名前で読み直す（エディタを開き直したとき）
#[tauri::command(async)]
fn read_script_file(path: String) -> Result<ScriptFile, String> {
    read_script(Path::new(&path))
}

/// 「保存」: 決まった場所に書く（UTF-8）
#[tauri::command(async)]
fn save_script(path: String, text: String) -> Result<(), String> {
    std::fs::write(&path, text).map_err(|e| format!("{path} に保存できませんでした: {e}"))
}

/// 「名前を付けて保存」: 場所と名前を選んで書く。選ばなければ None。返すのは (ファイルのパス, そのフォルダ)
#[tauri::command(async)]
fn save_script_as(app: tauri::AppHandle, window: tauri::Window, folder: String, name: String, text: String) -> Result<Option<(String, String)>, String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dialog = app.dialog().file().set_parent(&window).set_title("名前を付けて保存").add_filter("スクリプト（*.ysg）", &["ysg"]).set_file_name(if name.is_empty() { "新しいスクリプト.ysg" } else { &name });
    if Path::new(folder.trim()).is_dir() {
        dialog = dialog.set_directory(folder.trim());
    }
    let Some(picked) = dialog.blocking_save_file() else { return Ok(None) };
    let mut path = picked.into_path().map_err(|e| e.to_string())?;
    if path.extension().is_none() {
        path.set_extension("ysg");
    }
    std::fs::write(&path, text).map_err(|e| format!("{} に保存できませんでした: {e}", path.display()))?;
    Ok(Some((path.display().to_string(), folder_of(&path))))
}

/// 確かめる画面を出す（「はい」なら true）
#[tauri::command(async)]
fn confirm(app: tauri::AppHandle, window: tauri::Window, message: String, yes: String) -> bool {
    use tauri_plugin_dialog::{DialogExt, MessageDialogButtons};
    app.dialog().message(message).parent(&window).title("Yosegi ETL").buttons(MessageDialogButtons::OkCancelCustom(yes, "やめる".into())).blocking_show()
}

/// ウインドウの題を変える（開いているファイルの名前を出す）
#[tauri::command]
fn set_title(window: tauri::WebviewWindow, title: String) {
    let _ = window.set_title(&title);
}

/// スクリプトの ROOT のフォルダ（無ければ None）。相対パスなら、folder（ルートフォルダの欄）から数えた場所にする
#[tauri::command]
fn script_root(source: String, folder: String) -> Option<String> {
    let root = language::root(&source)?;
    let folder = folder.trim();
    Some(if folder.is_empty() { root } else { parser_root(folder, &root) })
}

fn parser_root(folder: &str, root: &str) -> String {
    if Path::new(root).is_absolute() || root.starts_with('/') || root.starts_with('\\') { root.to_string() } else { format!("{}/{root}", folder.trim_end_matches(['/', '\\'])) }
}

/// システム仮想データセット（sys）の区分と、その名前（ツリーで、sys の下を区分で分ける）
#[tauri::command]
fn list_sys_groups() -> Vec<(String, Vec<String>)> {
    language::sys_groups()
}

/// 「新しい定義を作る」画面で入れたもの（ui/src/vds.ts の NewDef）
#[derive(serde::Deserialize)]
struct NewDef {
    kind: String,
    comment: String,
    model: String,
    model_path: String,
}

impl NewDef {
    fn engine(self) -> etl_engine::vds_toml::NewDef {
        etl_engine::vds_toml::NewDef {
            kind: self.kind,
            comment: self.comment,
            model: self.model,
            model_path: self.model_path,
        }
    }
}

/// 貼った URL を分けたもの（ui/src/apidef.ts の Split）
#[derive(serde::Serialize)]
struct SplitReply {
    url: String,
    params: Vec<(String, String)>,
    secrets: Vec<String>,
    key: Option<(&'static str, &'static str)>,
}

/// 「Web API の定義を作る」画面: 貼った URL を、呼ぶ場所とパラメータに分ける（キーらしいものは、名前だけ返す）
#[tauri::command]
fn api_split_url(url: &str) -> Result<SplitReply, String> {
    let s = etl_engine::api_try::split_url(url)?;
    Ok(SplitReply { url: s.url, params: s.params, secrets: s.secrets, key: s.key })
}

/// 行にできる所 1 つと、その列の候補（名前, 型, 場所, 値の例）
#[derive(serde::Serialize)]
struct PlaceReply {
    path: String,
    rows: usize,
    columns: Vec<(String, &'static str, String, String)>,
}

/// 同じ画面: 1 回だけ呼んで、行にできる所の候補を返す
#[tauri::command(async)]
fn api_try(url: String, params: Vec<(String, String)>, key: Option<(String, String)>) -> Result<Vec<PlaceReply>, String> {
    let places = etl_engine::api_try::try_api(&url, &params, key.as_ref().map(|(name, header)| (name.as_str(), header.as_str())))?;
    Ok(places.into_iter().map(|p| PlaceReply { path: p.path, rows: p.rows, columns: p.columns.into_iter().map(|c| (c.name, c.ty.name(), c.path, c.sample)).collect() }).collect())
}

/// 同じ画面で入れたもの（ui/src/apidef.ts の ApiForm）
#[derive(serde::Deserialize)]
struct ApiForm {
    url: String,
    key: Option<(String, String)>,
    /// 読むときに渡すもの（key= で受け取る名前, パラメータ）
    args: Vec<(String, String)>,
    params: Vec<(String, String)>,
    rows: String,
    /// 列（名前, 型, 場所）
    columns: Vec<(String, String, String)>,
}

impl ApiForm {
    fn engine(self) -> Result<etl_engine::api::ApiDef, String> {
        use etl_engine::api::{ApiColumn, ApiDef, ApiType};
        let column = |(name, ty, path): (String, String, String)| match ApiType::from_name(&ty) {
            Some(ty) => Ok(ApiColumn { name, ty, path }),
            None => Err(format!("型「{ty}」は使えません")),
        };
        Ok(ApiDef {
            url: self.url,
            key: self.key,
            args: self.args,
            params: self.params,
            rows: Some(self.rows).filter(|r| !r.is_empty()),
            columns: self.columns.into_iter().map(column).collect::<Result<_, _>>()?,
            ..ApiDef::default()
        })
    }
}

/// 同じ画面: 入れたものから作った定義の文（誤りがあれば説明）
#[tauri::command]
fn api_def_text(form: ApiForm) -> Result<String, String> {
    etl_engine::vds_toml::api_def_text(&form.engine()?, "")
}

/// 定義を置くフォルダ（ライブラリのフォルダ。相対パスは folder から）と、定義の名前を確かめる
fn new_def_place(folder: &str, library_path: &str, name: &str) -> Result<(PathBuf, String), String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("定義の名前を書いてください".into());
    }
    if !etl_engine::parser::is_plain_name(name) || name.contains('.') {
        return Err(format!("「{name}」は定義の名前にできません（空白や記号を含まない、データセットの名前として書ける名前にしてください）"));
    }
    if library_path.trim().is_empty() || library_path.contains("://") {
        return Err("このライブラリには定義を置けません（フォルダのライブラリにだけ置けます）".into());
    }
    Ok((Path::new(folder.trim()).join(library_path.trim()), name.to_string()))
}

/// 画面で入れたものから作った定義の文（確かめるための下書き。誤りがあれば説明）
#[tauri::command]
fn new_def_text(def: NewDef) -> Result<String, String> {
    etl_engine::vds_toml::new_def_text(&def.engine())
}

/// 定義のファイル（名前.ysgio）を、ライブラリのフォルダに作る。同じ名前のファイルがあれば作らない。作ったファイルの場所を返す
#[tauri::command(async)]
fn create_new_def(folder: String, library_path: String, name: String, def: NewDef) -> Result<String, String> {
    let (dir, name) = new_def_place(&folder, &library_path, &name)?;
    write_new_def(&dir, &name, &etl_engine::vds_toml::new_def_text(&def.engine())?)
}

/// 「Web API の定義を作る」画面: 定義のファイル（名前.ysgio）を、フォルダに作る。フォルダが無ければ、その 1 段だけ作る
#[tauri::command(async)]
fn create_api_def(folder: String, library_path: String, name: String, form: ApiForm) -> Result<String, String> {
    let (dir, name) = new_def_place(&folder, &library_path, &name)?;
    let text = etl_engine::vds_toml::api_def_text(&form.engine()?, "")?;
    if !dir.exists() {
        std::fs::create_dir(&dir).map_err(|e| format!("フォルダ「{}」を作れません: {e}", dir.display()))?;
    }
    write_new_def(&dir, &name, &text)
}

fn write_new_def(dir: &Path, name: &str, text: &str) -> Result<String, String> {
    let path = dir.join(format!("{name}.ysgio"));
    // create_new: もうあるファイルは決して上書きしない
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path).map_err(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => format!("「{name}.ysgio」は、もうあります（別の名前にするか、今ある定義を直してください）"),
        _ => format!("「{}」を作れません: {e}", path.display()),
    })?;
    std::io::Write::write_all(&mut file, text.as_bytes()).map_err(|e| format!("「{}」に書き込めません: {e}", path.display()))?;
    Ok(path.display().to_string())
}

/// ライブラリの Parquet のデータセットの (名前, Row Group の数, 行数)
#[tauri::command(async)]
fn list_sizes(source: String, folder: String, library: String, work: State<'_, WorkState>) -> Vec<(String, usize, i64)> {
    etl_engine::language::sizes(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &library)
        .into_iter()
        .map(|s| (s.name, s.row_groups, s.rows))
        .collect()
}

/// データセット（lib.member）の列の (名前, 型)
#[tauri::command(async)]
fn list_columns(source: String, folder: String, dataset: String, work: State<'_, WorkState>) -> Vec<(String, String)> {
    etl_engine::language::columns(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset)
}

/// データセットのプロパティ（etl_engine::properties::Properties を画面に送る形）
#[derive(Serialize)]
struct PropertiesReply {
    kind: String,
    path: Option<String>,
    definition: Option<String>,
    file_bytes: Option<u64>,
    modified: Option<String>,
    rows: Option<u64>,
    row_groups: Option<usize>,
    compression: Option<String>,
    raw_bytes: Option<u64>,
    created_by: Option<String>,
    /// 仮想データセットの key= の引数: (名前, 型, 省略できないか)
    args: Vec<(String, String, bool)>,
    /// 列: (名前, 型, 空の数, 最小, 最大, 圧縮した後の大きさ, 圧縮する前の大きさ)
    columns: Vec<(String, String, Option<u64>, Option<String>, Option<String>, Option<u64>, Option<u64>)>,
    /// Row Group ごと: (行数, 圧縮した後の大きさ, 圧縮する前の大きさ, 列ごとの (最小, 最大, 空の数))
    groups: Vec<(u64, u64, u64, Vec<(Option<String>, Option<String>, Option<u64>)>)>,
    /// 版（UPDATE・DELETE・INSERT。版 2 から）: (版, 更新した行の数, 消した行の数, 足した行の数, 変えた列)
    versions: Vec<(u32, u64, u64, u64, Vec<String>)>,
    notes: Vec<String>,
}

/// データセットのプロパティ（ツリーの右クリック →「プロパティ」）。Parquet は目録だけを読む
#[tauri::command(async)]
fn dataset_properties(source: String, folder: String, dataset: String, work: State<'_, WorkState>) -> Result<PropertiesReply, String> {
    let p = etl_engine::language::properties(&source, Places { base: Path::new(folder.trim()), work: work.path().as_deref() }, &dataset)?;
    Ok(PropertiesReply {
        kind: p.kind,
        path: p.path,
        definition: p.definition,
        file_bytes: p.file_bytes,
        modified: p.modified,
        rows: p.rows,
        row_groups: p.row_groups,
        compression: p.compression,
        raw_bytes: p.raw_bytes,
        created_by: p.created_by,
        args: p.args,
        columns: p.columns.into_iter().map(|c| (c.name, c.ty, c.nulls, c.min, c.max, c.bytes, c.raw_bytes)).collect(),
        groups: p.groups.into_iter().map(|g| (g.rows, g.bytes, g.raw_bytes, g.columns)).collect(),
        versions: p.versions.into_iter().map(|v| (v.version, v.updated, v.deleted, v.inserted, v.columns)).collect(),
        notes: p.notes,
    })
}

/// ステップの STREAM の行（上から順。実行ボタンを出す場所）
#[tauri::command]
fn list_steps(source: String) -> Vec<usize> {
    language::steps(&source).into_iter().map(|s| s.line).collect()
}

/// ツリーのデータセットをエディタに落としたときにすること（etl_engine::language::DropPlan を画面に送る形）
#[derive(Serialize)]
#[serde(rename_all = "lowercase", tag = "kind")]
enum DropReply {
    /// 範囲をテンプレート（Monaco のスニペット）で置き換える
    /// columns は、STREAM で読む列を選んでもらうウインドウに出す列（選んだ後は insert_stream）
    Insert { start_line: usize, start_col: usize, end_line: usize, end_col: usize, snippet: String, columns: Vec<StreamColumn> },
    /// STREAM の内側: ウインドウを開いて選んでもらう（選んだ後は insert_lookup）
    Inside { line: usize, is_virtual: bool, always_found: bool, columns: Vec<FormColumn>, variables: Vec<(String, String)>, flag: String },
}

/// 挿入なら、画面に送る形にする（STREAM の内側なら None）
fn insert_reply(plan: language::DropPlan) -> Option<DropReply> {
    match plan {
        language::DropPlan::Insert { start, end, snippet } => {
            Some(DropReply::Insert { start_line: start.0, start_col: start.1, end_line: end.0, end_col: end.1, snippet, columns: Vec::new() })
        }
        language::DropPlan::Inside { .. } => None,
    }
}

/// STREAM で読む列を選ぶウインドウに出す列
#[derive(Serialize)]
struct StreamColumn {
    name: String,
    ty: String,
    /// スクリプトに書ける名前か
    writable: bool,
}

/// ウインドウに出す列（etl_engine::insert::FormColumn を画面に送る形）
#[derive(Serialize)]
struct FormColumn {
    name: String,
    ty: String,
    arg: bool,
    required: bool,
    variable: Option<String>,
    exists: bool,
    writable: bool,
}

/// ウインドウで選んだもの（etl_engine::insert::LookupChoice を画面から受け取る形）
#[derive(Deserialize)]
struct LookupChoice {
    foreach: bool,
    keys: Vec<(String, String)>,
    vars: Vec<(String, String)>,
    order: Option<String>,
    rows: Option<String>,
    flag: Option<String>,
}

/// ウインドウで選んだ LOOKUP / FOREACH を、line 行目（STREAM の内側）に入れる
#[tauri::command(async)]
fn insert_lookup(source: String, line: usize, dataset: String, choice: LookupChoice) -> Option<DropReply> {
    let LookupChoice { foreach, keys, vars, order, rows, flag } = choice;
    insert_reply(insert::lookup_text(&source, line, &dataset, &insert::LookupChoice { foreach, keys, vars, order, rows, flag })?)
}

/// ウインドウで書いた範囲（where= の条件）の行だけを読む STREAM を、line 行目に入れる。condition が空なら、全部の行
#[tauri::command(async)]
fn insert_stream(source: String, folder: String, line: usize, dataset: String, condition: String, work: State<'_, WorkState>) -> Option<DropReply> {
    let work = work.path();
    insert_reply(language::drop_stream(&source, line, &dataset, &[], &condition, Places { base: Path::new(folder.trim()), work: work.as_deref() }))
}

/// 読むデータセットの名前の場所（始まりの行・桁、終わりの行・桁）。ツリーのデータセットをこの上に落とすと、名前を入れ替える
#[tauri::command]
fn read_names(source: &str) -> Vec<(usize, usize, usize, usize)> {
    language::read_names(source).into_iter().map(|(a, b)| (a.0, a.1, b.0, b.1)).collect()
}

/// スクリプトにそのまま貼れる形の、データセットの名前（右クリックの「名前をコピー」。空白を含む名前などは、引用符で囲む）
#[tauri::command]
fn written_name(dataset: &str) -> String {
    language::written_name(dataset)
}

/// データセット（lib.member）を line 行目に落としたとき（行の数より大きければ末尾）
#[tauri::command(async)]
fn drop_dataset(source: String, folder: String, line: usize, dataset: String, work: State<'_, WorkState>) -> DropReply {
    let work = work.path();
    let places = Places { base: Path::new(folder.trim()), work: work.as_deref() };
    if let Some(mut reply) = insert_reply(language::drop_dataset(&source, line, &dataset, &[], places)) {
        if let DropReply::Insert { columns, .. } = &mut reply {
            *columns = insert::stream_columns(&source, &dataset, places).into_iter().map(|(name, ty, writable)| StreamColumn { name, ty, writable }).collect();
        }
        return reply;
    }
    let form = insert::lookup_form(&source, line, &dataset, places);
    let columns = form.columns.into_iter().map(|c| FormColumn {
        name: c.name,
        ty: c.ty,
        arg: c.arg,
        required: c.required,
        variable: c.variable,
        exists: c.exists,
        writable: c.writable,
    });
    DropReply::Inside { line, is_virtual: form.is_virtual, always_found: form.always_found, columns: columns.collect(), variables: form.variables, flag: form.flag }
}

/// work ルート。CLI と同じく exe と同じフォルダの work（無ければ作る）
fn work_root() -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| format!("exe の場所が分かりません: {e}"))?;
    let root = exe.parent().ok_or("exe のフォルダが分かりません")?.join("work");
    std::fs::create_dir_all(&root).map_err(|e| format!("work フォルダ「{}」を作れません: {e}", root.display()))?;
    Ok(root)
}

/// ウインドウのタイトルバーを、画面の色調（藤色）に合わせる。Windows 11 だけで効く（ほかでは、何も変わらない）。
/// 色は ui/src/styles.css の --wis-hover（地）・#4d4275（文字）・--split-hover（枠）と同じ
#[cfg(windows)]
fn tint_title_bar(window: &tauri::WebviewWindow) {
    #[link(name = "dwmapi")]
    unsafe extern "system" {
        fn DwmSetWindowAttribute(hwnd: *mut std::ffi::c_void, attribute: u32, value: *const std::ffi::c_void, size: u32) -> i32;
    }
    /// 0x00BBGGRR の色
    const fn color(r: u32, g: u32, b: u32) -> u32 {
        (b << 16) | (g << 8) | r
    }
    // DWMWA_BORDER_COLOR = 34、DWMWA_CAPTION_COLOR = 35、DWMWA_TEXT_COLOR = 36
    let colors = [(35u32, color(0xe8, 0xe3, 0xf6)), (36, color(0x4d, 0x42, 0x75)), (34, color(0xb3, 0xa3, 0xdc))];
    let Ok(hwnd) = window.hwnd() else { return };
    for (attribute, value) in colors {
        // 失敗しても（Windows 10 など）、そのままの色で動かす
        unsafe {
            DwmSetWindowAttribute(hwnd.0 as *mut std::ffi::c_void, attribute, (&raw const value).cast(), 4);
        }
    }
}

#[cfg(not(windows))]
fn tint_title_bar(_window: &tauri::WebviewWindow) {}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            keys::give_to_engine(); // 登録してある YouTube の API キーを、エンジンに渡しておく
            if let Some(window) = app.get_webview_window("main") {
                tint_title_bar(&window);
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![run_script, stop_script, debug_command, set_breakpoints, check_condition, view_result, view_dataset, preview_dataset, virtual_info, view_virtual, inspect_table, set_variable, ask_markdown, find_rewrites, ai::ask_ai, ai::stop_ai, ai::estimate_ai, keys::has_key, keys::key_states, keys::save_key, keys::delete_key, save_reference, language_info, app_info, set_language, open_folder, open_work, clear_work, check_script, flow_script,
            list_updates,
            list_prefix_counts,
            list_partitions,
            list_excel_kinds,
            pick_excel,
            pick_library_folder,
            pick_csv_target,
            pick_csv,
            csv_files,
            csv_sample,
            excel_sample,
            excel_entries,
            with_library,
            export_code,
            in_step,
            step_export,
            step_export_code,
            library_statement,
            odbc_sources,
            reset_bind,
            sync_binds,
            bind_history,
            written_name,
            read_names,
            hive_keys,
            pick_parquet,
            library_tables,
            library_sample,
            replace_library,
            dataset_kinds,
            vacuum_dataset, complete_script, hover_script, list_libraries, list_datasets, list_sizes, list_definitions, list_sys_groups, open_script, pick_folder, with_root, exit_app, read_script_file, save_script, save_script_as, confirm, set_title, script_root, new_def_text, create_new_def, create_api_def, api_split_url, api_try, api_def_text, list_columns, dataset_properties, list_steps, drop_dataset, insert_lookup, insert_stream])
        .manage(WorkState::default())
        .manage(ai::AiState::default())
        .manage(RunState::default())
        .manage(ResultState::default())
        .build(tauri::generate_context!())
        .expect("error while running tauri application")
        .run(|app, event| {
            // 閉じるときに work を消す（強制終了などで残ったものは、次に実行したときに消える）
            if let tauri::RunEvent::Exit = event {
                app.state::<WorkState>().0.lock().unwrap().take();
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    const SRC: &str = "STREAM sys.for keep=i rows=3; OUTPUT work.a; RUN;\nSTREAM work.a; n = i * 10; OUTPUT work.b; RUN;\nSTREAM work.a; x = ; RUN;\n";

    fn run(target: Target, work: &WorkDir) -> Result<RunReply, String> {
        run_blocking(SRC, "", "", true, target, work, &Stopper::default(), Arc::new(|_: &str| {}))
    }

    #[test]
    fn work_を空にしない実行は_前の結果を読める() {
        let work = WorkDir::create(None).unwrap();
        let quiet = || -> exec::LiveLog { Arc::new(|_: &str| {}) };
        let first = run_blocking("STREAM sys.for keep=i rows=3; OUTPUT work.a; RUN;\n", "", "", true, Target::All, &work, &Stopper::default(), quiet()).unwrap();
        assert!(first.error.is_none(), "{:?}", first.error);
        let next = "STREAM work.a; OUTPUT work.c; RUN;\n";
        // 空にしなければ、前の実行の work.a を読める
        let kept = run_blocking(next, "", "", false, Target::All, &work, &Stopper::default(), quiet()).unwrap();
        assert!(kept.error.is_none(), "{:?}", kept.error);
        // 空にすると、work.a は無い
        let cleared = run_blocking(next, "", "", true, Target::All, &work, &Stopper::default(), quiet());
        let message = match cleared {
            Ok(r) => r.error.unwrap_or_default(),
            Err(e) => e,
        };
        assert!(message.contains("work.a"), "{message}");
    }

    #[test]
    fn 新しい定義を作る() {
        let dir = std::env::temp_dir().join(format!("etl_new_def_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let folder = dir.to_string_lossy().into_owned();
        let def = || NewDef {
            kind: "embedding".into(),
            comment: "商品名のモデル".into(),
            model: "a/b".into(),
            model_path: String::new(),
        };
        // 作る。同じ名前があれば上書きしない
        let path = create_new_def(folder.clone(), ".".into(), "売上表".into(), def()).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text, "# 商品名のモデル\ntype = \"embedding\"\nmodel = \"a/b\"\n");
        assert!(create_new_def(folder.clone(), ".".into(), "売上表".into(), def()).unwrap_err().contains("もうあります"));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        // 名前と置き場所を確かめる
        assert!(create_new_def(folder.clone(), ".".into(), "a b".into(), def()).unwrap_err().contains("定義の名前にできません"));
        assert!(create_new_def(folder.clone(), ".".into(), "../x".into(), def()).unwrap_err().contains("定義の名前にできません"));
        assert!(create_new_def(folder.clone(), "s3://bucket/x".into(), "売上".into(), def()).unwrap_err().contains("定義を置けません"));
        assert!(create_new_def(folder.clone(), "".into(), "売上".into(), def()).unwrap_err().contains("定義を置けません"));
        // Web API の定義: 無いフォルダは 1 段だけ作る。もうあるファイルは上書きしない
        let form = || ApiForm { url: "https://example.com/v1/items".into(), key: None, args: vec![("item".into(), "id".into())], params: Vec::new(), rows: "data".into(), columns: vec![("name".into(), "string".into(), "name".into())] };
        let path = create_api_def(folder.clone(), "api".into(), "items".into(), form()).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(path.ends_with("items.ysgio") && text.contains("args = [[\"item\", \"id\"]]"), "{path}: {text}");
        assert!(create_api_def(folder.clone(), "api".into(), "items".into(), form()).unwrap_err().contains("もうあります"));
        assert!(create_api_def(folder.clone(), "no/such".into(), "items".into(), form()).unwrap_err().contains("を作れません"));
        assert!(create_api_def(folder, "api".into(), "x".into(), ApiForm { columns: Vec::new(), ..form() }).unwrap_err().contains("columns = には"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn リファレンスの保存は_違うファイルを上書きしない() {
        let dir = std::env::temp_dir().join(format!("etl_save_new_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let name = |p: std::path::PathBuf| p.file_name().unwrap().to_string_lossy().into_owned();
        assert_eq!(name(save_new(&dir, "x", "md", "a").unwrap()), "x.md");
        assert_eq!(name(save_new(&dir, "x", "md", "a").unwrap()), "x.md");
        assert_eq!(name(save_new(&dir, "x", "md", "b").unwrap()), "x (2).md");
        assert_eq!(std::fs::read_to_string(dir.join("x.md")).unwrap(), "a");
        // 日付が変わっても、同じ番号のものは増やさない。中身が変われば番号も変わり、新しいファイルになる
        assert_eq!(name(keep_reference(&dir, "2026-12-22", "aaaaaa", "本文").unwrap()), "ETLリファレンス_2026-12-22_aaaaaa.md");
        assert_eq!(name(keep_reference(&dir, "2026-12-23", "aaaaaa", "本文").unwrap()), "ETLリファレンス_2026-12-22_aaaaaa.md");
        assert_eq!(name(keep_reference(&dir, "2026-12-23", "bbbbbb", "本文2").unwrap()), "ETLリファレンス_2026-12-23_bbbbbb.md");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn 部分実行と_work() {
        let work = WorkDir::create(None).unwrap();
        // 前のステップがまだなら、案内を添えたエラー（3番目の書きかけは関係しない）
        let r = run(Target::Only(2), &work).unwrap();
        assert!(r.steps.is_empty() && r.error.unwrap().contains("ここまで実行"));
        // ここまで実行: 1〜2 番目
        let r = run(Target::Until(2), &work).unwrap();
        assert_eq!(r.error, None);
        assert_eq!(r.steps.iter().map(|s| (s.number, s.line)).collect::<Vec<_>>(), [(1, 1), (2, 2)]);
        // work が残っているので、2番目だけを実行できる
        let r = run(Target::Only(2), &work).unwrap();
        assert_eq!((r.error, r.steps[0].number), (None, 2));
        assert_eq!((r.results.len(), r.results[0].name.as_deref(), r.results[0].rows), (1, Some("work.b"), 3));
        assert_eq!(r.results[0].head.rows[2], [Some("3".to_string()), Some("30".to_string())]);
        // 構文の誤りで始められなければ、work は消さない
        assert!(run(Target::All, &work).is_err());
        assert!(work.path().join("a.parquet").exists());
        // 始められれば、work を空にする
        std::fs::write(work.path().join("古い.parquet"), "x").unwrap();
        assert_eq!(run(Target::Until(1), &work).unwrap().error, None);
        assert!(!work.path().join("古い.parquet").exists() && work.path().join("a.parquet").exists());
        assert!(run(Target::Only(9), &work).is_err());
    }

    /// プロパティの「版をまとめ直す…」: 後ろに足したステップだけを動かす。ほかのステップが書きかけでも動く
    #[test]
    fn 版をまとめ直す() {
        let work = WorkDir::create(None).unwrap();
        let go = |src: &str, target: Target| run_blocking(src, "", "", false, target, &work, &Stopper::default(), Arc::new(|_: &str| {})).unwrap();
        let src = "STREAM sys.for keep=i rows=5; n = i; OUTPUT work.v; RUN;\nSTREAM work.v; IF i = 5 THEN DELETE; n = 0; IF i <= 2 THEN UPDATE; RUN;\nSTREAM work.v; x = ; RUN;\n";
        assert_eq!(go(src, Target::Until(2)).error, None);
        let file = work.path().join("v.parquet");
        assert_eq!(etl_engine::update::list_of(&file).unwrap().len(), 2);
        let (script, step) = vacuum_script(src, "work.v");
        assert_eq!(step, 4);
        let r = go(&script, Target::Only(step));
        assert_eq!((r.error, r.results[0].name.as_deref(), r.results[0].rows), (None, Some("work.v"), 4));
        // 版は無くなり、最新の姿だけが残る
        assert!(etl_engine::update::list_of(&file).unwrap().is_empty());
        assert_eq!(r.results[0].head.rows[0], [Some("1".to_string()), Some("0".to_string())]);
        assert_eq!(r.results[0].head.rows[3], [Some("4".to_string()), Some("4".to_string())]);
    }

    #[test]
    fn 仮想データセットの中身を見る() {
        let work = WorkDir::create(None).unwrap();
        let out = work.path().join("_view");
        std::fs::create_dir_all(&out).unwrap();
        let go = |script: &str, step: usize| run_blocking(script, "", "", false, Target::Only(step), &work, &Stopper::default(), Arc::new(|_: &str| {})).unwrap();
        // 書きかけのステップがあっても、足したステップだけを動かす。引数の無いものは key= を書かない
        let src = "STREAM sys.for keep=i rows=2; OUTPUT work.a; RUN;\nSTREAM work.a; x = ; RUN;\n";
        // 列の名前を決められるもの（sys.for）: keep の欄の名前が、そのまま列になる
        assert!(virtual_script("", "sys.for", &[], &[], &[], Some(3), Some("x > 1"), &out, Some(" x 番号 ")).0.contains("STREAM sys.for keep=(x 番号) where=(x > 1) rows=3;"));
        // さかのぼる向きは、データセットの名前で決まる（sortkey= は書かない）
        assert!(virtual_script("", "sys.desc_dfor", &["start_date".to_string()], &["'2026-12-24'd".to_string()], &["date".to_string()], Some(2), Some("日 > 1"), &out, None).0.contains("FOREACH sys.desc_dfor key=(start_date) where=(日 > 1) rows=2 keep=(date);"));
        let (script, step) = virtual_script(src, "sys.for", &[], &[], &[], Some(3), None, &out, None);
        assert_eq!(step, 3);
        assert!(script.ends_with("STREAM sys.for rows=3;\n   OUTPUT _yosegi_view.rows;\nRUN;\n"), "{script}");
        let r = go(&script, step);
        assert_eq!((r.error, r.results.len(), r.results[0].rows), (None, 1, 3));
        // 置き場は work の下のフォルダ（work のデータセットにはならない）
        assert!(r.results[0].path.starts_with(&out) && !work.path().join("rows.parquet").exists());
        // 引数を渡すときは、キーの名前の変数に値を入れて FOREACH で引く（キーの変数の横に、仮想データセットの列が並ぶ）
        let info = |d: &str| language::virtual_info("", Places { base: Path::new(""), work: None }, d).unwrap();
        let names = ["start_date".to_string()];
        let key = |v: &str| [v.to_string()];
        let (script, step) = virtual_script("", "sys.dfor", &names, &key("'2026-12-24'd"), &info("sys.dfor").2, Some(2), None, &out, Some("date"));
        assert!(script.contains("   start_date = '2026-12-24'd;\n   FOREACH sys.dfor key=(start_date) rows=2 keep=(date);"), "{script}");
        let r = go(&script, step);
        assert_eq!((r.error, r.results[0].rows), (None, 2));
        assert_eq!(r.results[0].head.columns[..], ["start_date", "date"]);
        assert_eq!(r.results[0].head.rows[1][..2], [Some("2026-12-24".to_string()), Some("2026-12-25".to_string())]);
        // 式が空の引数は渡さない（引数が全部空なら、STREAM でそのまま読む）
        assert!(virtual_script("", "sys.dfor", &names, &key(""), &[], Some(2), None, &out, None).0.contains("STREAM sys.dfor rows=2;"));
        // 条件は where= として渡す: 条件に合う行を、rows= の数だけ受け取る（月曜を 3 つ。作った 3 日の中から絞るのではない）
        let (script, step) = virtual_script("", "sys.dfor", &names, &key("'2026-12-24'd"), &info("sys.dfor").2, Some(3), Some(" weekday(date) = 2 "), &out, Some("date"));
        assert!(script.contains("key=(start_date) where=(weekday(date) = 2) rows=3 keep=("), "{script}");
        let r = go(&script, step);
        assert_eq!((r.error, r.results[0].rows), (None, 3));
        // 受け取った行の番号（counter）は、where= に合った行を数える
        let (script, step) = virtual_script("", "sys.dfor", &names, &key("'2026-12-24'd"), &info("sys.dfor").2, Some(3), Some("weekday(date) = 2"), &out, Some("date counter"));
        let c = go(&script, step);
        assert_eq!(c.results[0].head.columns[..], ["start_date", "date", "counter"]);
        assert_eq!(c.results[0].head.rows.iter().map(|row| row[2].clone().unwrap()).collect::<Vec<_>>(), ["1", "2", "3"]);
        let days: Vec<_> = r.results[0].head.rows.iter().map(|row| row[1].clone().unwrap()).collect();
        assert_eq!(days, ["2026-12-28", "2027-01-04", "2027-01-11"]);
        let (script, step) = virtual_script("", "sys.for", &[], &[], &[], Some(2), Some("mod(i, 5) = 0"), &out, None);
        assert!(script.contains("STREAM sys.for where=(mod(i, 5) = 0) rows=2;"), "{script}");
        assert_eq!(go(&script, step).results[0].head.rows[1][0].as_deref(), Some("10"));
        // 行の数が決まっているものは、rows= を書かなければ全部の行（sys.dir は、フォルダの中身）
        std::fs::write(out.join("メモ.txt"), b"x").unwrap();
        let names = ["dir".to_string()];
        let (script, step) = virtual_script("", "sys.dir", &names, &key(&format!("'{}'", out.display())), &info("sys.dir").2, None, None, &out, None);
        let r = go(&script, step);
        assert_eq!(r.error, None);
        // この PC から読む sys なので、AI への相談用の先頭の行は読まない（画面の表は、書いたファイルから出す）
        assert!(r.results[0].withheld && r.results[0].head.rows.is_empty());
        let shown = etl_engine::view::view_parquet(&r.results[0].path, None, MAX_ROWS, &AtomicBool::new(false)).and_then(to_table).unwrap();
        assert!(shown.rows.iter().any(|row| row[1].as_deref() == Some("メモ.txt")), "{:?}", shown.rows);
        // 引数の情報
        let (args, finite, columns) = info("sys.dir");
        assert_eq!((args, finite, &columns[..2]), (vec![("dir".to_string(), "文字列".to_string(), true)], true, &["name".to_string(), "path".to_string()][..]));
        assert_eq!((info("sys.for").0, info("sys.for").1), (vec![], false));
        assert!(language::virtual_info("", Places { base: Path::new(""), work: None }, "work.a").is_none());
    }

    #[test]
    fn 結果の一覧と中身() {
        let work = WorkDir::create(None).unwrap();
        let src = "STREAM sys.for keep=i rows=10005; x = i / 4; IF i > 10000 THEN OUTPUT work.x keep=x; OUTPUT a; GROUPBY work.g key=x sum=i; RUN;
STREAM a; OUTPUT work.b; RUN; STREAM a where=(i <= 5); OUTPUT WORK.A; RUN;";
        let r = run_blocking(src, "", "", true, Target::All, &work, &Stopper::default(), Arc::new(|_: &str| {})).unwrap();
        assert_eq!(r.error, None);
        // 2回書いた a は、最後に書いた1つだけ
        let list: Vec<_> = r.results.iter().map(|r| (r.name.as_deref(), r.step, r.line, r.rows)).collect();
        assert_eq!(list, [(Some("work.x"), 1, 1, 5), (Some("work.g"), 1, 1, 10005), (Some("work.b"), 2, 2, 10005), (Some("WORK.A"), 3, 2, 5)]);
        assert_eq!(r.results[2].head.rows.len(), SAMPLE_ROWS);
        let view = |i: usize, c: Option<&str>| etl_engine::view::view_parquet(&r.results[i].path, c, MAX_ROWS, &AtomicBool::new(false)).and_then(to_table).unwrap();
        let t = view(2, None);
        assert_eq!((t.rows.len(), t.matched, t.total_rows, &t.numeric[..]), (MAX_ROWS, 10005, 10005, &[true, true][..]));
        // 先頭に入らない行も、条件で探せる
        let t = view(2, Some("i > 10003"));
        assert_eq!((&t.index[..], t.matched), (&[10003, 10004][..], 2));
        assert_eq!(t.rows[0], [Some("10004".to_string()), Some("2501.0".to_string())]);
        assert_eq!(etl_engine::language::members("", Places { base: Path::new(""), work: Some(work.path()) }, "work"), ["A", "b", "g", "x"]);
    }

    /// CSV のライブラリ（CSV_W）に書いた結果も、「結果」に出る（書いた文字のまま）
    #[test]
    fn csv_に書いた結果() {
        let work = WorkDir::create(None).unwrap();
        // 実行の前に work を空にするので、定義は別のフォルダに置く
        let data = WorkDir::create(None).unwrap();
        let dir = data.path().to_path_buf();
        let src = format!("CSV_W 帳票 '{}' encoding=sjis;\nSTREAM sys.for keep=i rows=3; 名前 = '東京'; 日 = '2026-12-24'd + i; OUTPUT 帳票.月次 keep=(名前 日); OUTPUT a; RUN;", dir.display().to_string().replace('\\', "/"));
        let r = run_blocking(&src, "", "", true, Target::All, &work, &Stopper::default(), Arc::new(|_: &str| {})).unwrap();
        assert_eq!(r.error, None);
        let list: Vec<_> = r.results.iter().map(|r| (r.name.as_deref(), r.rows)).collect();
        assert_eq!(list, [(Some("帳票.月次"), 3), (Some("work.a"), 3)]);
        assert_eq!(r.results[0].head.rows[0], [Some("東京".to_string()), Some("2026-12-25".to_string())]);
        // 後から開くとき（条件で絞る）
        let t = view_output(&r.results[0].path, Some("日 = '2026-12-26'"), MAX_ROWS, &AtomicBool::new(false)).and_then(to_table).unwrap();
        assert_eq!((t.matched, t.total_rows), (1, 3));
    }

    /// src を動かし、wait が true になったら停止ボタンを押す。結果と、押してから止まるまでの時間を返す
    fn run_and_stop(src: &str, work: &WorkDir, wait: impl Fn(&[String]) -> bool) -> (RunReply, std::time::Duration) {
        let stopper = Arc::new(Stopper::default());
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = log.clone();
        std::thread::scope(|scope| {
            let run = scope.spawn(|| run_blocking(src, "", "", true, Target::All, work, &stopper, Arc::new(move |m: &str| sink.lock().unwrap().push(m.to_string()))));
            let started = std::time::Instant::now();
            while !wait(&log.lock().unwrap()) && started.elapsed().as_secs() < 20 {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            std::thread::sleep(std::time::Duration::from_millis(300)); // 次のステップの途中で押す
            assert!(!run.is_finished());
            stopper.stop();
            let pressed = std::time::Instant::now();
            let reply = run.join().unwrap().unwrap();
            (reply, pressed.elapsed())
        })
    }

    #[test]
    fn 停止ボタン_普通の実行() {
        let work = WorkDir::create(None).unwrap();
        // 1つ目は終わり、2つ目はとても長い（2,000億回の繰り返し）
        let src = "STREAM sys.for keep=i rows=3; OUTPUT work.a; RUN;\nSTREAM sys.for keep=i rows=1000000; FOREACH j in (1 .. 200000); x = i + j; END; OUTPUT work.b; RUN;\n";
        let a = work.path().join("a.parquet");
        let (reply, took) = run_and_stop(src, &work, |_| a.exists());
        assert!(reply.stopped && reply.error.is_none());
        assert_eq!(reply.steps.len(), 1);
        assert!(took.as_secs() < 5, "{took:?}");
        // 書きかけのファイルは残らず、続けて実行できる
        let names: Vec<String> = std::fs::read_dir(work.path()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        assert!(!names.iter().any(|n| n.starts_with("b.")), "{names:?}");
        assert_eq!(run(Target::Until(1), &work).unwrap().steps.len(), 1);
    }

    #[test]
    fn 停止ボタン_デバッガで止まっているとき() {
        let work = WorkDir::create(None).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let debugger = Arc::new(Debugger::new([2usize], move |p| tx.send(p.line).unwrap()));
        let stopper = Stopper { debugger: Some(debugger), ..Stopper::default() };
        let src = "STREAM sys.for keep=i rows=3;\n x = i;\n OUTPUT work.a;\nRUN;\n";
        std::thread::scope(|scope| {
            let run = scope.spawn(|| run_blocking(src, "", "", true, Target::All, &work, &stopper, Arc::new(|_: &str| {})));
            let wait = std::time::Duration::from_secs(20);
            assert_eq!(rx.recv_timeout(wait), Ok(2));
            stopper.debugger.as_ref().unwrap().command(Command::Continue);
            assert_eq!(rx.recv_timeout(wait), Ok(2)); // 次の行
            stopper.stop();
            let reply = run.join().unwrap().unwrap();
            assert!(reply.stopped && reply.error.is_none() && reply.steps.is_empty(), "{:?}", reply.error);
        });
        assert!(!work.path().join("a.parquet").exists());
    }

    #[test]
    fn 停止ボタン_live() {
        let work = WorkDir::create(None).unwrap();
        // work の m_ で始まるデータセットを、置かれるたびに読むステップ（前方一致。終わりは無いので、止めるまで動く）
        let src = "STREAM sys.for keep=i rows=3; OUTPUT work.m_1; RUN;\nSTREAM work.m_:; n = i; GROUPBY work.合計 key=i sum=n; LIVE interval=1;\n";
        let (reply, took) = run_and_stop(src, &work, |log| log.iter().any(|m| m.contains("秒ごとに見に行きます")));
        // 1回目は終わる合図なので、最後に書き終えた結果と統計が残る
        assert!(!reply.stopped && reply.error.is_none(), "{:?}", reply.error);
        assert_eq!(reply.steps.len(), 2);
        assert!(work.path().join("合計.parquet").exists());
        assert!(took.as_secs() < 5, "{took:?}");
        // 全体の構文の誤りは、そのまま出す
        let bad = src.replace("STREAM work.m_:;", "STREAM work.m_1;");
        let e = run_blocking(&bad, "", "", true, Target::All, &work, &Stopper::default(), Arc::new(|_: &str| {})).err().unwrap();
        assert!(e.contains("LIVE; で読むデータセットは、名前の頭"), "{e}");
    }

    #[test]
    fn 画面から届く_target() {
        // main.ts の Target と同じ形
        assert!(matches!(serde_json::from_str(r#"{"kind":"all"}"#).unwrap(), Target::All));
        assert!(matches!(serde_json::from_str(r#"{"kind":"until","step":2}"#).unwrap(), Target::Until(2)));
        assert!(matches!(serde_json::from_str(r#"{"kind":"only","step":3}"#).unwrap(), Target::Only(3)));
    }
}
