//! 動き続ける実行 `LIVE;`（spec §3.10）。
//!
//! 読むデータセットは、名前の頭（前方一致。STREAM ライブラリ.名前の頭:）か、データセット型のバインド変数（STREAM @名前）で決める。
//! LIVE; のステップは、スクリプトの最後に 1 つだけ（2026-12-27 に、バインド変数に名前を足す「選ぶステップ」を無くして、前方一致を戻した）。
//!
//! 1. 最初に、名前の合うデータセット・バインド変数に入っている名前のデータセットのうち、在るものを全部読み、結果を書く
//! 2. その後は interval= 秒ごとに見に行き、新しく在るようになったデータセットだけを読んで、集計に足し、結果を書き直す
//!    （前方一致が無ければ、名前は増えないので、全部を読み終えたら自分で終わる）
//! 3. 止める合図（Ctrl+C）が来たら、読みかけの分は捨て、最後に書き終えた結果を残して終わる
//!
//! 集計の状態は保存しない（起動し直したら、置き場を全部読み直す。追加だけなので同じ結果に戻る）。
//! 参照データ（LOOKUP・内側 FOREACH）は起動したときの内容のまま使い、変わったらパンドラの箱で知らせる。
//! 読み終えたデータセットが書き換わった・消えたときも、読み直さずにパンドラの箱で知らせる。

use std::collections::{HashMap, HashSet};
use std::time::SystemTime;

use super::*;
use crate::output::Finished;
use crate::parser::Live;

/// データセットのファイルの大きさと更新日時（置かれたばかりのファイルが書き終わったか、読み終えたファイルが変わったかを見る）
type FileMeta = (u64, SystemTime);

fn file_meta(libs: &Libraries, name: &str) -> Option<FileMeta> {
    let path = libs.input_path(name).ok()??;
    let m = std::fs::metadata(path).ok()?;
    Some((m.len(), m.modified().ok()?))
}

/// LIVE; で読むデータセットの決め方
pub(in crate::exec) struct LiveInput<'a> {
    /// 読むステップの、バインド変数を置き換える前の姿（STREAM @名前）
    pub reader: &'a Program,
    pub binds: &'a mut BindStore,
}

impl LiveInput<'_> {
    /// 今、読む候補のデータセット: (在るもの（並べた順）, 名前の総数。前方一致があれば、終わりが決まらないので None)
    async fn names(&mut self, work: &WorkDir, libs: &Libraries) -> Result<(Vec<String>, Option<usize>)> {
        self.binds.declare(&self.reader.binds, &super::bind_dir(work), false).await?;
        self.binds.load(&super::bind_dir(work)).await?;
        self.binds.sync();
        let mut bound = self.reader.clone();
        self.binds.apply(&mut bound)?;
        let mut all: Vec<String> = Vec::new();
        let mut open_ended = false;
        for item in &bound.stream.datasets {
            // 前方一致: 今、名前の合うデータセット（見に行くたびに、探し直す）
            let names = match item {
                crate::parser::DatasetItem::Prefix { prefix } => {
                    open_ended = true;
                    dataset_list::prefix_matches(libs, prefix).map_err(|e| plan_err(format!("{}行目: STREAM: {}", self.reader.stream.line, e.message())))?
                }
                other => vec![other.text()],
            };
            for name in names {
                if !all.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
                    all.push(name);
                }
            }
        }
        let mut found = Vec::new();
        for name in &all {
            if libs.remote(name).is_some() {
                return Err(plan_err(format!("{}行目: LIVE; の置き場は、今はフォルダだけです（S3 の置き場「{name}」は、まだ見張れません）", self.reader.stream.line)));
            }
            if dataset_list::exists(libs, name)? {
                found.push(name.clone());
            }
        }
        Ok((found, (!open_ended).then_some(all.len())))
    }
}

/// 置き場の見張り
#[derive(Default)]
struct Watch {
    /// 読み終えたデータセット（読んだときの大きさと更新日時）
    seen: HashMap<String, FileMeta>,
    /// 新しく見つけて、書き終わるのを待っているデータセット（前に見たときの大きさと更新日時）
    waiting: HashMap<String, FileMeta>,
    /// 書き換わった・消えたと知らせたデータセット（1回だけ知らせる）
    reported: HashSet<String>,
}

/// 置き場を見た結果
struct Seen {
    /// 書き終わった新しいデータセット（置き場の並びの順）
    ready: Vec<String>,
    /// 読み終えたデータセットのうち、書き換わったもの・消えたもの
    changed: Vec<String>,
    removed: Vec<String>,
}

impl Watch {
    /// 今の置き場のデータセット names を見る。新しいデータセットは、大きさと更新日時が前に見たときと同じなら（書き終わったとみなして）読む
    fn look(&mut self, names: &[String], libs: &Libraries) -> Seen {
        let mut seen = Seen { ready: Vec::new(), changed: Vec::new(), removed: Vec::new() };
        let present: HashSet<&str> = names.iter().map(String::as_str).collect();
        for (name, meta) in &self.seen {
            if self.reported.contains(name) {
                continue;
            }
            if !present.contains(name.as_str()) {
                seen.removed.push(name.clone());
            } else if file_meta(libs, name).is_some_and(|m| m != *meta) {
                seen.changed.push(name.clone());
            }
        }
        for name in seen.removed.iter().chain(&seen.changed) {
            self.reported.insert(name.clone());
        }
        self.waiting.retain(|name, _| present.contains(name.as_str()));
        for name in names {
            if self.seen.contains_key(name) {
                continue;
            }
            let Some(meta) = file_meta(libs, name) else { continue };
            if self.waiting.get(name) == Some(&meta) {
                self.waiting.remove(name);
                seen.ready.push(name.clone());
            } else {
                self.waiting.insert(name.clone(), meta);
            }
        }
        seen.changed.sort();
        seen.removed.sort();
        seen
    }

    /// 読んだデータセットを覚える（読む前に見た大きさと更新日時で）
    fn mark_read(&mut self, names: &[String], libs: &Libraries) {
        for name in names {
            if let Some(meta) = file_meta(libs, name) {
                self.seen.insert(name.clone(), meta);
            }
        }
    }
}

/// 止める合図が来たか
fn stopped(opts: &RunOptions) -> bool {
    opts.stop.as_ref().is_some_and(|s| s.load(AtomicOrdering::Relaxed))
}

/// 止める合図が来るまで待つ（合図が無ければ、ずっと待つ）
async fn until_stopped(opts: &RunOptions) {
    loop {
        if stopped(opts) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// interval 秒待つ。途中で止める合図が来たら false
async fn wait(opts: &RunOptions, interval: u64) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(interval)) => !stopped(opts),
        _ = until_stopped(opts) => false,
    }
}

/// 途中経過を知らせる（知らせ先が無ければ、終わったときの統計にまとめる）
fn say(opts: &RunOptions, later: &mut Vec<String>, message: String) {
    match &opts.live_log {
        Some(log) => log(&message),
        None => later.push(format!("LIVE: {message}")),
    }
}

/// 名前を並べる（多ければ最初の3つとほかの数）
fn names_text(names: &[String]) -> String {
    if names.len() <= 3 {
        names.join("、")
    } else {
        format!("{} ほか {} 個", names[..3].join("、"), names.len() - 3)
    }
}

/// 行ごとの OUTPUT 1つ（LIVE; では、最初の読み込みでファイルを作り直し、その後の読み込みの行は同じファイルの後ろに足す。spec §3.10）
struct RowOutput {
    /// 書いた名前（結果.明細）
    name: String,
    /// 書くファイル（結果/明細.parquet）
    path: PathBuf,
    schema: SchemaRef,
    /// これまでに書いた行数
    rows: usize,
    /// APPEND 文の出力先か（最初の読み込みでも、今あるファイルの後ろに足す。無ければ作る）
    append: bool,
}

/// LIVE; の書き出し役: 行ごとの OUTPUT を、OUTPUT ごとに1つのファイルに書く。
/// 最初の読み込みでは新しく作り（行が1行も無くても、0行のファイルを作る）、その後の読み込みでは、行があれば後ろに足す
/// （src/append.rs）。書き終えるのは、GROUPBY と一緒に呼ぶ側でする
struct LiveRows<'a> {
    outputs: &'a [RowOutput],
    /// 最初の読み込みか（ファイルを作り直す）
    first: bool,
    /// 書いている途中のファイル（OUTPUT ごと。まだ行が来ていなければ None）
    open: Vec<Option<OutputWriter>>,
}

impl LiveRows<'_> {
    fn writer(&mut self, output: usize) -> Result<&mut OutputWriter> {
        if self.open[output].is_none() {
            let o = &self.outputs[output];
            let writer = match (self.first, o.append) {
                (true, true) => OutputWriter::append_or_create(o.path.clone(), o.schema.clone()),
                (true, false) => OutputWriter::create(o.path.clone(), o.schema.clone()),
                (false, _) => OutputWriter::append(o.path.clone(), o.schema.clone()),
            };
            self.open[output] = Some(writer.map_err(|e| plan_err(format!("OUTPUT {}: {}", o.name, e.message())))?);
        }
        Ok(self.open[output].as_mut().expect("直前に作った"))
    }

    /// 書き込みを完了する（本来のファイルへの反映は、返したものの commit でする）。OUTPUT ごとの、この読み込みで書いた行数も返す
    fn finish(mut self) -> Result<(Vec<Finished>, Vec<usize>)> {
        let (mut pending, mut rows) = (Vec::new(), Vec::new());
        for output in 0..self.outputs.len() {
            if self.first {
                self.writer(output)?;
            }
            match self.open[output].take() {
                Some(writer) => {
                    let (summary, finished) = writer.finish_pending()?;
                    pending.extend(finished);
                    rows.push(summary.rows);
                }
                None => rows.push(0),
            }
        }
        Ok((pending, rows))
    }
}

impl RowSink for LiveRows<'_> {
    fn rows(&mut self, output: usize, _dataset: usize, batch: &RecordBatch) -> Result<()> {
        self.writer(output)?.write(batch)
    }
}

/// 読み込みをまたいで持つもの
struct State<'a> {
    ctx: SessionContext,
    libs: &'a Libraries,
    fe: &'a Stream,
    /// 最初に読んだデータセット（列をそろえるときの基準）
    first: String,
    shared: Arc<Shared>,
    group_targets: Vec<(String, PathBuf)>,
    row_outputs: Vec<RowOutput>,
    /// この読み込みで、行ごとの OUTPUT ごとに書いた行数
    rows_written: Vec<usize>,
    /// GROUPBY ごとの、これまでの集計
    acc: Option<Vec<AggTable>>,
    /// これまでに読んだデータセットの数・行数（統計用）
    datasets: usize,
    rows_read: usize,
    rows: usize,
    batches: usize,
    /// 並列の領域の番号（読み込みをまたいで続けて付ける）
    regions: i64,
    threads: usize,
    vstats: Vec<VStats>,
    pandora: Pandora,
    /// GROUPBY ごとの、最後に書き出したグループ数
    written: Vec<usize>,
}

/// 1回の読み込みの結果
struct Batch {
    rows: usize,
}

/// データセット names を読み、集計に足して、GROUPBY の結果を書き直す（すべて書き終えてから置き換える）
async fn read_batch(st: &mut State<'_>, names: &[String]) -> Result<Batch> {
    let mut items = Vec::new();
    for name in names {
        let df = read_dataset(&st.ctx, st.libs, name).await?;
        check_kinds(&st.shared.plan, st.fe, &st.first, name, df.schema().as_arrow())?;
        if *name != st.first {
            note_file_cases(st.fe, name, df.schema().as_arrow(), &mut st.pandora);
        }
        items.push((name.clone(), Box::new(align_columns(df, &st.shared.plan)?)));
    }
    let mut parts = Vec::new();
    let (mut n_row_groups, mut single_rg) = (0usize, Vec::new());
    parquet_parts(st.libs, &st.shared.plan, st.fe.rowgroup, 0, items, &mut parts, &mut n_row_groups, &mut single_rg).await?;
    if st.shared.plan.parallel {
        for p in parts.iter_mut() {
            st.regions += 1;
            p.region = st.regions;
        }
    }
    let n_workers = if st.shared.plan.parallel { st.threads.min(parts.len()).max(1) } else { 1 };
    st.shared.cancel.store(false, AtomicOrdering::Relaxed);
    let mut sink = LiveRows { outputs: &st.row_outputs, first: st.batches == 0, open: st.row_outputs.iter().map(|_| None).collect() };
    let workers = run_workers(&st.shared, parts, n_workers, &mut sink).await?;
    let (row_pending, rows_written) = sink.finish()?;

    let mut lists: Vec<Vec<AggTable>> = st.acc.take().into_iter().collect();
    let mut results: Vec<(usize, PartResult)> = Vec::new();
    for w in workers {
        lists.push(w.groups);
        lists.extend(w.hand_groups);
        for (s, other) in st.vstats.iter_mut().zip(&w.vstats) {
            s.merge(other);
        }
        results.extend(w.parts);
    }
    results.sort_by_key(|(i, _)| *i);
    let mut batch = Batch { rows: 0 };
    for (_, p) in results {
        st.pandora.merge(p.pandora);
        st.rows_read += p.rows_read;
        batch.rows += p.rows;
    }
    let mut groups = merge_groups(lists, n_workers)?;
    let mut pending = row_pending;
    st.written.clear();
    for (table, (name, path)) in groups.iter_mut().zip(&st.group_targets) {
        let line = table.line();
        let (written, finished) = table.write_keep(&st.shared.plan.vars, path.clone()).map_err(|e| at_line(line, e))?;
        take_notes(&mut st.pandora, line, &format!("GROUPBY {name}"));
        pending.extend(finished);
        st.written.push(written);
    }
    let failed: Vec<String> = pending.into_iter().filter_map(|f| f.commit().err()).map(|e| e.message().to_string()).collect();
    if !failed.is_empty() {
        return Err(plan_err(failed.join("\n")));
    }
    st.acc = Some(groups);
    for (o, rows) in st.row_outputs.iter_mut().zip(&rows_written) {
        o.rows += rows;
    }
    st.rows_written = rows_written;
    st.datasets += names.len();
    st.rows += batch.rows;
    st.batches += 1;
    Ok(batch)
}

/// 書き出した結果の説明（GROUPBY 名前: N グループ、…）
fn written_text(st: &State<'_>) -> String {
    let how = if st.batches <= 1 { "書きました" } else { "足しました" };
    let rows = st.row_outputs.iter().zip(&st.rows_written).map(|(o, rows)| format!("OUTPUT {}: {rows} 行を{how}", o.name));
    let groups = st.group_targets.iter().zip(&st.written).map(|((name, _), n)| format!("GROUPBY {name}: {n} グループ"));
    rows.chain(groups).collect::<Vec<_>>().join("、")
}

pub(super) async fn run_live(program: &Program, opts: &RunOptions, live: &Live, work: &WorkDir, mut input: LiveInput<'_>) -> Result<RunResult> {
    let today = opts.today.unwrap_or_else(local_today);
    let mut owned = program.clone();
    let uses_today = replace_today(&mut owned, today);
    let program = &owned;
    let started = Instant::now();
    let libs = Libraries::open(&program.libnames, work.path()).await?;
    let fe = &program.stream;
    // 知らせに出す名前は、書いたままの形（STREAM @対象）
    let ds_text = input.reader.stream.dataset.clone();
    let ds = &ds_text;
    let mut pandora = Pandora::default();
    let mut later: Vec<String> = Vec::new();
    crate::expr::take_notes();

    // LIVE; では使えないもの
    for stmt in all_stmts(program) {
        match stmt {
            Stmt::Recall(r) if r.conflict.is_some() => {
                return Err(plan_err(format!("{}行目: LIVE; では、RECALL の conflict= はまだ使えません", r.line)));
            }
            _ => {}
        }
    }
    for item in &fe.datasets {
        let text = item.text().trim_end_matches(':').to_string();
        if libs.remote(&text).is_some() {
            return Err(plan_err(format!("{}行目: LIVE; の置き場は、今はフォルダだけです（S3 の置き場「{text}」は、まだ見張れません）", fe.line)));
        }
    }

    // 1. 最初に読むデータセット。まだ無ければ、置かれるのを待つ
    let mut watch = Watch::default();
    let (mut names, total) = input.names(work, &libs).await?;
    if names.is_empty() {
        say(opts, &mut later, format!("STREAM {ds} のデータセットが、まだ 1 つも在りません。置かれるのを待っています（Ctrl+C で終わります）"));
        loop {
            if !wait(opts, live.interval).await {
                let mut stats = vec![Stat::whole(format!("LIVE: STREAM {ds} のデータセットが置かれないまま終わりました"))];
                stats.extend(later.into_iter().map(Stat::whole));
                return Ok(RunResult { written: Vec::new(), stats, pandora });
            }
            let (now, _) = input.names(work, &libs).await?;
            names = watch.look(&now, &libs).ready;
            if !names.is_empty() {
                break;
            }
        }
    }

    let (out_targets, out_index, group_targets, _, out_appends) = check_outputs(program, &libs, &names)?;
    if libs.has_staged() {
        return Err(plan_err("LIVE; の出力先に、S3 のライブラリは、まだ使えません（RUN; のステップでは書けます）".into()));
    }
    // 書き出した結果を、新しいデータセットとして読んでしまわないように: 読むデータセットの中に、出力先と同じ名前があればエラー
    let out_names: Vec<String> = out_targets.iter().map(|(name, _)| name.to_string()).chain(group_targets.iter().map(|(name, _)| name.to_string())).collect();
    let no_loop = |names: &[String]| match names.iter().find(|n| out_names.iter().any(|o| o.eq_ignore_ascii_case(n))) {
        Some(name) => Err(plan_err(format!(
            "OUTPUT {name}: 出力先が、STREAM {ds} で読むデータセットに入っています（LIVE; では、書き出した結果を新しいデータセットとして読んでしまうため、出力先は、読む名前に当たらない名前か、別のライブラリにします）"
        ))),
        None => Ok(()),
    };
    no_loop(&names)?;
    super::set_rownum(&libs, &program.stream, &names)?;
    let config = SessionConfig::new().set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    let ctx = SessionContext::new_with_config(config);
    let mut stats = Vec::new();
    if uses_today {
        stats.push(Stat::whole(format!("today() = {}", crate::date::format_ymd(today))));
    }

    // 2. 準備: 1つ目のデータセットの列でコンパイルし、参照データの表を作る（起動したときの内容のまま使う）
    let first_df = read_dataset(&ctx, &libs, &names[0]).await?;
    let schema = first_df.schema().as_arrow().clone();
    let source_specs = source_specs(program);
    let mut sources: Vec<Source> = Vec::new();
    for (spec, _) in &source_specs {
        sources.push(open_source(&ctx, &libs, &spec.dataset, opts).await?);
    }
    let source_schemas: Vec<SourceSchema> = sources.iter().map(Source::schema).collect();
    // 列名を、大文字小文字を区別せずに本当の列名に直す（spec §3.2）。以降はこのスクリプトを使う
    let (resolved, case_notes) = resolve_columns(program, &SourceSchema::Parquet(&schema), &source_schemas)?;
    note_cases(&case_notes, &mut pandora);
    let program = &resolved;
    let fe = &program.stream;
    let source_specs = super::source_specs(program);
    let mut plan = compile(program, SourceSchema::Parquet(&schema), &source_schemas)?;
    merge_outputs(&mut plan, &out_targets, &out_index)?;
    widen_inputs(&mut plan);
    drop_unused_inputs(&mut plan, &fe.body);
    let row_outputs: Vec<RowOutput> = out_targets
        .iter()
        .zip(&plan.outputs)
        .zip(out_appends)
        .map(|(((name, path), cols), append)| RowOutput {
            name: name.to_string(),
            path: path.clone(),
            schema: RowBuffer::for_output(&plan, cols).schema,
            rows: 0,
            append,
        })
        .collect();
    // 参照データのファイル（変わったら知らせる）: (文の説明, データセット名, 行番号, 起動したときの大きさと更新日時)
    let masters: Vec<(String, String, usize, FileMeta)> = source_specs
        .iter()
        .zip(&sources)
        .filter(|(_, s)| matches!(s, Source::Parquet(..)))
        .filter_map(|((spec, is_group), _)| {
            let label = format!("{} {}", if *is_group { "FOREACH" } else { "LOOKUP" }, spec.dataset);
            Some((label, spec.dataset.clone(), spec.line, file_meta(&libs, &spec.dataset)?))
        })
        .collect();
    let mut masters_reported: HashSet<String> = HashSet::new();
    let n_tables = sources.iter().filter(|s| matches!(s, Source::Parquet(..))).count();
    let consumers = (n_tables + plan.groups.len() + plan.recalls.len()).max(1);
    let table_spill = SpillConfig { dir: work.path().to_path_buf(), budget: opts.memory_budget.bytes / consumers, max_keys: opts.table_key_limit };
    let tables = build_tables(&source_specs, sources, &table_spill, opts, &mut stats, &mut pandora).await?;
    if let Some(p) = &opts.progress {
        p.rows();
    }
    if fe.where_.is_some() {
        stats.push(where_stat(fe.line, &format!("STREAM {ds}"), plan.pushed_where.as_ref(), plan.where_.is_some(), fe.where_.as_ref()));
    }

    let threads = opts.threads.max(1);
    let n_workers = if plan.parallel { threads } else { 1 };
    let parallel = plan.parallel;
    let shared = Arc::new(Shared {
        n_sources: source_specs.len(),
        pre_near: super::pre_nears(&plan, &tables, opts.debug.is_some()),
        progress: opts.progress.clone(),
        plan,
        tables,
        vds_limit: opts.vds_row_limit,
        vds_cache_rows: opts.vds_cache_rows,
        pass_through: opts.pass_through,
        group_spill: SpillConfig { dir: work.path().to_path_buf(), budget: opts.memory_budget.bytes / consumers / n_workers, max_keys: opts.table_key_limit },
        recall_spill: SpillConfig { dir: work.path().to_path_buf(), budget: opts.memory_budget.bytes / consumers / n_workers, max_keys: opts.table_key_limit },
        fe_line: fe.line,
        where_label: format!("STREAM {ds} where="),
        read_label: format!("STREAM {ds}"),
        name_in_errors: true,
        readers: n_workers,
        cancel: AtomicBool::new(false),
        // 並列でなければ、RECALL の値を来た順に持ち越す（並列では、データセットごとに別の領域なので持ち越さない）
        keep_recall: !parallel,
        recall_carry: Mutex::new(None),
        debug: None,
        // LIVE; は、新しく置かれた分だけを読むので、今のまま1本で処理する
        row_threads: 1,
    });
    let mut st = State {
        ctx,
        libs: &libs,
        fe,
        first: names[0].clone(),
        group_targets: group_targets.into_iter().map(|(n, p)| (n.to_string(), p)).collect(),
        row_outputs,
        rows_written: Vec::new(),
        acc: None,
        datasets: 0,
        rows_read: 0,
        rows: 0,
        batches: 0,
        regions: 0,
        threads,
        vstats: vec![VStats::default(); shared.n_sources],
        pandora,
        written: Vec::new(),
        shared,
    };
    for s in &stats {
        say(opts, &mut later, s.to_string());
    }

    // 3. 最初の読み込み、その後は置き場を見に行って、新しいデータセットを読む
    let clock = || chrono::Local::now().format("%H:%M:%S").to_string();
    // 名前が決まっていれば（バインド変数だけ）、全部（total 個）を読めば終わり。前方一致があれば、終わりは無い
    let expected = total;
    let mut completed = false;
    let mut dropped: Option<usize> = None;
    let mut first = true;
    loop {
        if !names.is_empty() {
            let batch_started = Instant::now();
            watch.mark_read(&names, &libs);
            let result = tokio::select! {
                r = read_batch(&mut st, &names) => Some(r),
                _ = until_stopped(opts) => None,
            };
            let Some(result) = result else {
                // 読みかけの分は捨てる（書きかけの一時ファイルは片付く）
                st.shared.cancel.store(true, AtomicOrdering::Relaxed);
                dropped = Some(names.len());
                break;
            };
            let batch = result?;
            let what = if first { "最初に" } else { "新しい" };
            let progress = expected.map(|n| format!("。{n} 個のうち {} 個を読みました", watch.seen.len())).unwrap_or_default();
            say(
                opts,
                &mut later,
                format!(
                    "{} {what}データセット {} 個（{}）: {} 行を処理 → {}（{:.2}秒{progress}）",
                    clock(),
                    names.len(),
                    names_text(&names),
                    batch.rows,
                    written_text(&st),
                    batch_started.elapsed().as_secs_f64()
                ),
            );
            if let Some(n) = expected.filter(|n| watch.seen.len() >= *n) {
                say(opts, &mut later, format!("STREAM {ds} のデータセット {n} 個をすべて読み終えたので、終わります"));
                completed = true;
                break;
            }
            if first {
                let until = expected.map(|n| format!("{n} 個すべてを読むか、Ctrl+C で終わります")).unwrap_or_else(|| "Ctrl+C で終わります".into());
                say(opts, &mut later, format!("STREAM {ds} を {} 秒ごとに見に行きます（{until}）", live.interval));
                first = false;
            }
        }
        if !wait(opts, live.interval).await {
            break;
        }
        let (now, _) = input.names(work, &libs).await?;
        no_loop(&now)?;
        let seen = watch.look(&now, &libs);
        let label = format!("STREAM {ds}（LIVE）");
        for name in &seen.changed {
            st.pandora.add_count(fe.line, &label, "読み終えたデータセットが書き換わりました。読み直していません（読み直すには起動し直します）", 1, name.clone());
            say(opts, &mut later, format!("{} 読み終えたデータセット {name} が書き換わりました。読み直していません（パンドラの箱に書きました）", clock()));
        }
        for name in &seen.removed {
            st.pandora.add_count(fe.line, &label, "読み終えたデータセットが消えました。集計には残しています", 1, name.clone());
            say(opts, &mut later, format!("{} 読み終えたデータセット {name} が消えました。集計には残しています（パンドラの箱に書きました）", clock()));
        }
        for (label, name, line, meta) in &masters {
            if masters_reported.contains(label) || file_meta(&libs, name).is_some_and(|m| m == *meta) {
                continue;
            }
            masters_reported.insert(label.clone());
            st.pandora.add_count(*line, label, "参照データが変わりました。起動したときの内容のまま使っています（新しい内容にするには起動し直します）", 1, name.clone());
            say(opts, &mut later, format!("{} {label} の参照データが変わりました。起動したときの内容のまま使っています（パンドラの箱に書きました）", clock()));
        }
        names = seen.ready;
    }

    // 4. 終わり
    let title = format!("STREAM {ds}");
    let text = format!(
        "LIVE: {} 秒ごとに STREAM {ds} を見て、{} 回読み込みました（最初の読み込みを含む。データセット {} 個、{} 行を処理）",
        live.interval, st.batches, st.datasets, st.rows
    );
    stats.push(
        Stat::new(fe.line, &title, text)
            .count("読み込み", st.batches as u64, "回")
            .count("データセット", st.datasets as u64, "個")
            .count("処理行数", st.rows as u64, "行"),
    );
    if completed {
        stats.push(Stat::whole(format!("LIVE: STREAM {ds} のデータセットをすべて読み終えて、終わりました")));
    }
    if let Some(n) = dropped {
        stats.push(Stat::whole(format!("LIVE: 読みかけのデータセット {n} 個は捨てました（出力は、その前に書き終えた結果のままです）")));
    }
    if fe.where_.is_some() {
        stats.push(Stat::new(fe.line, &title, format!("STREAM {ds}: {} 行読み込み、エンジン内の where= で {} 行処理", st.rows_read, st.rows)));
    }
    let mut datasets = Vec::new();
    for (o, cols) in st.row_outputs.iter().zip(&st.shared.plan.outputs) {
        if st.batches > 0 {
            datasets.push(Written { name: Some(o.name.clone()), line: cols.line, path: o.path.clone(), rows: o.rows });
        }
        let text = format!("OUTPUT {}: {} 行書き込み（読み込みのたびに、同じファイルの後ろに足しました） → {}", o.name, o.rows, o.path.display());
        stats.push(Stat::new(cols.line, format!("OUTPUT {}", o.name), text).count("書いた行", o.rows as u64, "行"));
    }
    let acc = st.acc.take().unwrap_or_default();
    for (table, ((name, path), written)) in acc.iter().zip(st.group_targets.iter().zip(&st.written)) {
        if path.exists() {
            datasets.push(Written { name: Some(name.to_string()), line: table.line(), path: path.clone(), rows: *written });
        }
        let title = format!("GROUPBY {name}");
        let text = format!("{title}: {} 行を集計し {written} グループ書き込み → {}", table.rows_added, path.display());
        stats.push(Stat::new(table.line(), title, text).count("集計した行", table.rows_added as u64, "行").count("グループ", *written as u64, "個"));
    }
    stats.push(Stat::whole(format!("処理時間: 起動から {:.3}秒", started.elapsed().as_secs_f64())).time("合計時間", started.elapsed()));
    stats.extend(later.into_iter().map(Stat::whole));
    let mut pandora = st.pandora;
    note_csv(st.libs, program, &mut pandora, &mut stats, false);
    Ok(RunResult { written: datasets, stats, pandora })
}
