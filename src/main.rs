//! スクリプトファイルを読み込んで実行する。
//!
//! 実行: cargo run -- <スクリプトファイル> [--work=フォルダ] [--parse-only] [--vds-row-limit=行数] [--vds-cache-rows=行数] [--threads=数] [--today=日付] [名前=値 ...]
//!   --work=フォルダ  work ルート（省略時は exe と同じフォルダの work。無ければ作る）。この下に実行ごとの work フォルダを作る
//!   --threads=数      parallel=file / parallel=rowgroup のときのスレッドの数の上限（省略時は CPU のコア数。parallel= が無ければ1本で読む）
//!   --parse-only     構文解析の結果だけを表示して終わる
//!   --vds-row-limit=行数  仮想データセットの1回の呼び出しで作る行数の上限（省略時は 10,000,000）
//!   --vds-cache-rows=行数 ユーザ仮想データセットのキャッシュに覚える行数の上限（ワーカーごと。省略時は 100,000。0 なら使わない）
//!   --today=YYYY-MM-DD  today() の値（省略時は実行を始めたときのこの PC の日付）

use std::path::PathBuf;
use std::process::ExitCode;

use datafusion::arrow::util::pretty::print_batches;
use datafusion::error::DataFusionError;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use etl_engine::display::for_display;
use etl_engine::exec::{self, RunOptions, RunResult, StepEvent};
use etl_engine::parser;
use etl_engine::virtual_ds::{DEFAULT_CACHE_ROWS, DEFAULT_ROW_LIMIT};

/// メモリ管理は mimalloc（Windows の標準より、細かい確保・解放と、複数のスレッドからの同時の解放が速い。
/// 2,000 万行・120 万グループの GROUPBY で、1本読み 5.05秒 → 3.99秒、parallel=file 2.67秒 → 1.55秒。spec §8）
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// 構文の読み取り・組み立て・実行のスレッドの作業領域（スタック）の大きさ。
/// 入れ子（100 段まで）・ELSE IF や演算子の連なり（1万個まで）は、関数を呼び重ねて処理するので、
/// Windows の最初のスレッドの 1 MB では足りない（spec §8）。予約するだけで、使った分だけメモリを使う
const STACK_SIZE: usize = 256 << 20;

/// 使う work ルート（Ctrl+C で中断したときに、自分の作業フォルダの残りを消すため）
static WORK_ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// LIVE; を止める合図（LIVE; のスクリプトのときだけ入れる。Ctrl+C で立てる）
static LIVE_STOP: std::sync::OnceLock<std::sync::Arc<std::sync::atomic::AtomicBool>> = std::sync::OnceLock::new();

fn main() -> ExitCode {
    let worker = std::thread::Builder::new().name("main".into()).stack_size(STACK_SIZE).spawn(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().thread_stack_size(STACK_SIZE).build();
        let result = match runtime {
            Ok(rt) => {
                // Ctrl+C などで中断したら、実行中の処理を捨てる。捨てるときに、作業フォルダと書きかけの OUTPUT の
                // 一時ファイルを消す（WorkDir・OutputWriter の drop）。ワーカーを止めた後、ファイルを開いたままで
                // 消せなかった自分の作業フォルダの残りも消す（鍵が外れているので、前の実行の残りと同じ扱い。spec §8）
                let interrupted = rt.block_on(async {
                    let run = run();
                    tokio::pin!(run);
                    loop {
                        tokio::select! {
                            r = &mut run => break Some(r),
                            _ = interrupt() => {
                                // LIVE; は、1回目の Ctrl+C で止める合図を立て、最後に書き終えた結果と統計を出して終わる（spec §3.10）。
                                // 2回目は、ほかの実行と同じくすぐに中断する
                                if LIVE_STOP.get().is_some_and(|stop| !stop.swap(true, std::sync::atomic::Ordering::Relaxed)) {
                                    eprintln!("LIVE を終わります（読みかけの分は捨て、最後に書き終えた結果を残します。すぐに中断するには、もう一度 Ctrl+C を押します）");
                                    continue;
                                }
                                break None;
                            }
                        }
                    }
                });
                rt.shutdown_timeout(std::time::Duration::from_secs(10));
                match interrupted {
                    Some(r) => r,
                    None => {
                        if let Some(root) = WORK_ROOT.get() {
                            etl_engine::library::clean_stale(root);
                        }
                        eprintln!("中断しました（作業フォルダと書きかけの出力ファイルは片付けました）");
                        return ExitCode::from(130);
                    }
                }
            }
            Err(e) => Err(e.into()),
        };
        match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("エラー: {e}");
                ExitCode::FAILURE
            }
        }
    });
    match worker.map(|h| h.join()) {
        Ok(Ok(code)) => code,
        _ => ExitCode::FAILURE,
    }
}

/// 中断の合図（Ctrl+C。Windows は Ctrl+Break・コンソールを閉じる、Linux などは SIGTERM も）を待つ。
/// 合図を受け取る準備ができなければ、いつまでも待つ（中断できないだけで、実行は続ける）
async fn interrupt() {
    #[cfg(windows)]
    {
        use tokio::signal::windows;
        let (Ok(mut c), Ok(mut b), Ok(mut close)) = (windows::ctrl_c(), windows::ctrl_break(), windows::ctrl_close()) else {
            return std::future::pending().await;
        };
        tokio::select! {
            _ = c.recv() => {}
            _ = b.recv() => {}
            _ = close.recv() => {}
        }
    }
    #[cfg(not(windows))]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let (Ok(mut int), Ok(mut term)) = (signal(SignalKind::interrupt()), signal(SignalKind::terminate())) else {
            return std::future::pending().await;
        };
        tokio::select! {
            _ = int.recv() => {}
            _ = term.recv() => {}
        }
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut script: Option<String> = None;
    let mut work_root: Option<PathBuf> = None;
    let mut parse_only = false;
    let mut vds_row_limit = DEFAULT_ROW_LIMIT;
    let mut vds_cache_rows = DEFAULT_CACHE_ROWS;
    let mut threads = exec::default_threads();
    let mut today: Option<i32> = None;
    let mut script_args: Vec<(String, String)> = Vec::new();

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if let Some(path) = arg.strip_prefix("--work=") {
            work_root = Some(path.into());
            continue;
        }
        if let Some(n) = arg.strip_prefix("--vds-row-limit=") {
            vds_row_limit = parse_row_limit(n)?;
            continue;
        }
        if let Some(n) = arg.strip_prefix("--vds-cache-rows=") {
            vds_cache_rows = parse_cache_rows(n)?;
            continue;
        }
        if let Some(n) = arg.strip_prefix("--threads=") {
            threads = parse_threads(n)?;
            continue;
        }
        if let Some(d) = arg.strip_prefix("--today=") {
            today = Some(parse_today(d)?);
            continue;
        }
        match arg.as_str() {
            "--work" => {
                work_root = Some(
                    args.next()
                        .ok_or("--work の後にフォルダを指定してください")?
                        .into(),
                )
            }
            "--vds-row-limit" => {
                vds_row_limit = parse_row_limit(&args.next().ok_or("--vds-row-limit の後に行数を指定してください")?)?
            }
            "--vds-cache-rows" => {
                vds_cache_rows = parse_cache_rows(&args.next().ok_or("--vds-cache-rows の後に行数を指定してください")?)?
            }
            "--threads" => threads = parse_threads(&args.next().ok_or("--threads の後にスレッドの数を指定してください")?)?,
            "--today" => today = Some(parse_today(&args.next().ok_or("--today の後に日付を指定してください（例: --today=2026-12-01）")?)?),
            "--parse-only" => parse_only = true,
            _ if arg.starts_with("--") => return Err(format!("不明なオプションです: {arg}").into()),
            _ if script.is_none() => script = Some(arg),
            // スクリプトの後ろの 名前=値 は、sys.args で受け取る値（リファレンス 17章）
            _ => etl_engine::sys_ds::push_arg(&mut script_args, &arg)?,
        }
    }
    let script = script.ok_or("スクリプトファイルを指定してください（例: yosegi 01_はじめて.ysg）")?;

    let src = std::fs::read_to_string(&script)
        .map_err(|e| format!("スクリプト「{script}」を読めません: {e}"))?;
    // 定義ファイル（仮想データセットの .vds と、取り込み・書き出しなどの .ysgio）は、--parse-only で構文だけを確かめられる（リファレンス 18章）
    if script.to_lowercase().ends_with(".vds") || script.to_lowercase().ends_with(".ysgio") {
        if !parse_only {
            return Err(format!("「{script}」は定義ファイルです。スクリプトから LIB を通して使います（構文の確認は --parse-only）").into());
        }
        let path = std::path::Path::new(&script);
        if let Some(def) = etl_engine::api::load_def(path).map_err(|e: DataFusionError| e.message().into_owned())? {
            println!("[API の定義] {script}");
            for (i, (name, ty)) in etl_engine::api::describe(&def).into_iter().enumerate() {
                println!("  {name} {ty}{}", if i < def.args.len() { " key=" } else { "" });
            }
            return Ok(());
        }
        if let Some(def) = etl_engine::embed::load_def(path).map_err(|e: DataFusionError| e.message().into_owned())? {
            println!("[埋め込みの定義] {script}");
            for (i, (name, ty)) in etl_engine::embed::describe(path, &def).into_iter().enumerate() {
                println!("  {name} {ty}{}", if i == 0 { " key=" } else { "" });
            }
            return Ok(());
        }
        let (_, plan) = etl_engine::vds::load(std::path::Path::new(&script)).map_err(|e: DataFusionError| e.message().into_owned())?;
        println!("[仮想データセットの定義] {script}");
        for line in etl_engine::vds::describe(&plan) {
            println!("  {line}");
        }
        return Ok(());
    }
    let parsed = parser::parse_script(&src).map_err(|e| format!("{script}: {e}"))?;

    if parse_only {
        for program in &parsed.steps {
            println!("{program:#?}");
        }
        return Ok(());
    }

    // work ルートの既定は、exe と同じフォルダの work（持ち運びやすさのため。無ければ作る）
    let work_root = match work_root {
        Some(root) => root,
        None => default_work_root()?,
    };
    let _ = WORK_ROOT.set(work_root.clone());

    // DataFusion のエラーは、先頭の「Error during planning:」などを除いたメッセージだけを表示する。
    // 構文の誤りと同じく、先頭にスクリプトのファイル名を付ける
    // LIVE;: Ctrl+C で止める合図と、途中経過をその場で出す先（spec §3.10）
    let has_live = parsed.steps.iter().any(|p| p.stream.live.is_some());
    let (stop, live_log) = if has_live {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let log: exec::LiveLog = std::sync::Arc::new(|m: &str| println!("[LIVE] {m}"));
        (Some(stop), Some(log))
    } else {
        (None, None)
    };
    let options = RunOptions { work_root: Some(work_root), vds_row_limit, vds_cache_rows, threads, today, args: script_args, stop: stop.clone(), live_log, ..RunOptions::default() };
    // ステップが終わるたびに、その結果を表示する。ステップが1つなら見出しは付けない
    let n_steps = parsed.steps.len();
    let mut shown = Ok(());
    exec::run_script(&parsed, &options, &mut |event| match event {
        StepEvent::Start(n, step) => {
            if n_steps > 1 {
                if n > 1 {
                    println!();
                }
                println!("[ステップ {n}/{n_steps}] {}行目: {} {}", step.stream.line, if step.stream.append { "APPEND" } else { "STREAM" }, step.stream.dataset);
            }
            // Ctrl+C を「LIVE; を終わる合図」にするのは、LIVE; のステップが始まってから（それまでは、すぐに中断する）
            if let (true, Some(stop)) = (step.stream.live.is_some(), &stop) {
                let _ = LIVE_STOP.set(stop.clone());
            }
        }
        StepEvent::Done(_, result) => {
            if shown.is_ok() {
                shown = show(&result);
            }
        }
    })
    .await
    .map_err(|e: DataFusionError| format!("{script}: {}", e.message()))?;
    shown.map_err(|e| e.message().into_owned().into())
}

/// 1ステップの結果（統計・表・パンドラの箱）を表示する
fn show(result: &RunResult) -> Result<(), DataFusionError> {
    for s in result.stats.iter().filter(|s| !s.is_empty()) {
        println!("[統計] {s}");
    }
    // work に書いたデータセットは、実行が終わると消えるので、その中身を画面に表示する（エディタの「結果」に当たる）。
    // 先頭の SHOW_ROWS 行まで。2つ以上あるときは、名前の見出しを付ける
    let works: Vec<_> = result
        .written
        .iter()
        .filter_map(|w| w.name.as_deref().filter(|n| is_work(n)).map(|n| (n, w)))
        .collect();
    for (name, w) in &works {
        println!();
        if works.len() > 1 {
            println!("{name}:");
        }
        if w.rows == 0 {
            println!("（0 行）");
            continue;
        }
        let file = std::fs::File::open(&w.path).map_err(|e| DataFusionError::Execution(format!("{name} を表示できません: {e}")))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.with_limit(SHOW_ROWS).build()?;
        let batches = reader.map(|b| for_display(&b?)).collect::<Result<Vec<_>, DataFusionError>>()?;
        print_batches(&batches)?;
        if w.rows > SHOW_ROWS {
            println!("（先頭の {SHOW_ROWS} 行。全部で {} 行）", w.rows);
        }
    }
    // パンドラの箱（spec §1・§7）: 矛盾・未定義をどう扱ったかを、最後にまとめて渡す
    if !result.pandora.is_empty() {
        println!();
        println!("[パンドラの箱]");
        for line in result.pandora.lines() {
            println!("  {line}");
        }
    }
    Ok(())
}

/// work に書いたデータセットを画面に表示する行数の上限
const SHOW_ROWS: usize = 100;

/// work ライブラリのデータセットの名前か（work.名前。ライブラリ名を省いた名前も work。大文字小文字は区別しない）
fn is_work(name: &str) -> bool {
    name.split_once('.').is_none_or(|(lib, _)| lib.eq_ignore_ascii_case(etl_engine::library::WORK))
}

/// --vds-cache-rows の値（0 以上の整数。0 ならキャッシュを使わない。桁区切りの「,」「_」は書いてもよい）
fn parse_cache_rows(s: &str) -> Result<usize, String> {
    match s.replace([',', '_'], "").parse::<usize>() {
        Ok(n) => Ok(n),
        _ => Err(format!("--vds-cache-rows には 0 以上の整数を指定してください: {s}")),
    }
}

/// --vds-row-limit の値（1 以上の整数。桁区切りの「,」「_」は書いてもよい）
fn parse_row_limit(s: &str) -> Result<usize, String> {
    let digits: String = s.chars().filter(|c| *c != ',' && *c != '_').collect();
    match digits.parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(format!("--vds-row-limit には 1 以上の整数を指定してください: {s}")),
    }
}

/// work ルートの既定: exe と同じフォルダの work。無ければ作る
fn default_work_root() -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| format!("exe の場所が分かりません: {e}（--work=フォルダ で work の場所を指定してください）"))?;
    let dir = exe.parent().ok_or("exe のフォルダが分かりません（--work=フォルダ で work の場所を指定してください）")?;
    let root = dir.join("work");
    std::fs::create_dir_all(&root).map_err(|e| {
        format!("work フォルダ「{}」を作れません: {e}（--work=フォルダ で work の場所を指定してください）", root.display())
    })?;
    Ok(root)
}

/// --today の値（YYYY-MM-DD）
fn parse_today(s: &str) -> Result<i32, String> {
    etl_engine::date::parse_ymd(s.trim())
        .ok_or_else(|| format!("--today の値「{s}」が正しくありません（2026-12-01 のように YYYY-MM-DD で指定してください）"))
}

/// --threads の値（1 以上の整数）
fn parse_threads(s: &str) -> Result<usize, String> {
    match s.trim().parse::<usize>() {
        Ok(n) if n >= 1 => Ok(n),
        _ => Err(format!("--threads の値「{s}」が正しくありません（1 以上の整数を指定してください）")),
    }
}
