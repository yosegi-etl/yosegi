//! 仮想データセット（spec §3A）。
//!
//! 物理的なファイルを持たず、求められた行をその場で作るデータセット。
//! エンジンは整数の増分（_STEP_ = 0, 1, 2, ...）を数えて定義を呼ぶだけで、その増分で何を返すかは定義が決める。
//!
//! ```text
//! 結果 = 定義を 増分 = 0, 1, 2, … の順に呼んで返った行のうち、where= に合う行の、row= 行目から rows= 行
//! ```
//!
//! このファイルは、どの仮想データセットにも共通の「呼び出しの決まり」（key=・where=・rows=・row=・keep=・統計・キャッシュ）を受け持つ。
//! 行の作り方は種類ごとに分かれる: システム仮想データセットは src/sys_ds.rs、ユーザ仮想データセット（.vds）は定義の本体、文の埋め込みは src/embed.rs。
//!
//! - システム仮想データセット（`sys` ライブラリ）: `sys.dfor`（key=(start_date)。行の細かさは keep= の列で決まる: 1日・1週・1か月・四半期・1年ごと）、`sys.tfor`（key=(start_datetime)。同じく 1秒・1分・1時間・1日ごと。基準日時をその幅の区切りにそろえてから進める）、さかのぼる `sys.desc_dfor`・`sys.desc_tfor`、`sys.for`（列の名前は keep= に書いた名前。値は行番号 = 増分 + 1）
//! - 重複は除かない。行の順番は増分の順（同じ増分の中は OUTPUT; の順）
//! - 作った行は1行ずつ渡す（全部作ってから渡さない）。rows= に届いたら、それ以上は作らない
//! - row= の前の行は作って捨てる。ただし1増分1行の組み込みで where= が無ければ、直接その行から作る
//! - rows= に届く前に、定義を呼んだ回数が上限に届いたら、打ち切ってパンドラの箱に入れる
//! - ユーザー定義（.vds）は、引数と増分ごとに作った行をキャッシュに覚えて使い回す（spec §3A.3。定義は決定的なので結果は同じ）

use std::collections::VecDeque;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};

use crate::compile::VdsPlan;
use crate::expr::{truthy, CExpr};
use crate::pandora::{show_value, Pandora};
use crate::sys_ds::{SysDs, SysSource};
use crate::value::{Kind, Value};

/// 1回の呼び出しで定義を呼ぶ回数（増分の数）の上限の既定値（spec §3A.3）。起動引数 --vds-row-limit で変えられる
pub const DEFAULT_ROW_LIMIT: usize = 10_000_000;

/// キャッシュに覚えておく行数の上限の既定値（ワーカーごと。spec §3A.3）。起動引数 --vds-cache-rows で変えられる（0 なら使わない）
pub const DEFAULT_CACHE_ROWS: usize = 100_000;

/// キャッシュの鍵: 定義（UserVds の場所）・引数・増分
type CacheKey = (usize, Vec<Value>, u64);

/// キャッシュに覚えた1回分: 定義が作った行と、そのとき定義の中で起きたパンドラの箱の出来事
struct CacheEntry {
    rows: Vec<Vec<Value>>,
    notes: Pandora,
}

/// ユーザ仮想データセットのキャッシュ（spec §3A.3）。ワーカー（スレッド）ごとに持つ。
/// 覚えた行数が上限を超えたら、古く覚えたものから捨てる
pub struct VdsCache {
    capacity: usize,
    map: std::collections::HashMap<CacheKey, CacheEntry, foldhash::fast::RandomState>,
    order: VecDeque<CacheKey>,
    rows: usize,
}

impl VdsCache {
    /// capacity は覚えておく行数の上限（0 なら覚えない）
    pub fn new(capacity: usize) -> Self {
        VdsCache { capacity, map: Default::default(), order: VecDeque::new(), rows: 0 }
    }

    fn insert(&mut self, key: CacheKey, entry: CacheEntry) {
        // 1回で上限を超える量は覚えない（ほかを全部捨てても入らないため）
        let n = entry.rows.len().max(1);
        if n > self.capacity {
            return;
        }
        while self.rows + n > self.capacity {
            let Some(old) = self.order.pop_front() else { break };
            if let Some(e) = self.map.remove(&old) {
                self.rows -= e.rows.len().max(1);
            }
        }
        self.rows += n;
        self.order.push_back(key.clone());
        self.map.insert(key, entry);
    }
}

/// 仮想データセットの呼び出し1つ分（文1つ分）の統計（spec §7）
#[derive(Debug, Clone, Default, PartialEq)]
pub struct VStats {
    /// 呼び出した回数
    pub calls: u64,
    /// 定義を呼んだ回数（増分の数）
    pub steps: u64,
    /// 定義が作った行数（where= で絞る前）
    pub generated: u64,
    /// row= で飛ばした行数（直接飛んだ分も含む）
    pub skipped: u64,
    /// where= に合って渡した行数（LOOKUP は 1 件まで）
    pub returned: u64,
    /// 1回の呼び出しで渡した行数の最大
    pub max_returned: usize,
    /// keep= が外周の入力の列を上書きした回数（見つかった回数。spec §9）
    pub overwritten: u64,
    /// 増分のうち、キャッシュに当たった（定義の本体を実行しなかった）回数
    pub cache_hits: u64,
    /// ハッシュテーブルの LOOKUP を実行した回数と、そのうち見つからなかった回数（key= が NULL の回数を含む）
    pub lookups: u64,
    pub missed: u64,
    /// key= の変数が NULL だった回数
    pub null_keys: u64,
}

impl VStats {
    /// 別のワーカーの統計を足し合わせる
    pub fn merge(&mut self, other: &VStats) {
        self.calls += other.calls;
        self.steps += other.steps;
        self.generated += other.generated;
        self.skipped += other.skipped;
        self.returned += other.returned;
        self.max_returned = self.max_returned.max(other.max_returned);
        self.overwritten += other.overwritten;
        self.cache_hits += other.cache_hits;
        self.lookups += other.lookups;
        self.missed += other.missed;
        self.null_keys += other.null_keys;
    }
}

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// どの仮想データセットの keep= にも書ける、受け取った行の番号の列（where= で絞った後の番号。row= で飛ばした行も数える）。
/// keep= に書いたときだけ付く。定義に同じ名前の列があれば、そちらを使う
pub const COUNTER: &str = "counter";

/// 仮想データセットの列1つ
#[derive(Debug, Clone)]
pub struct VColumn {
    pub name: String,
    pub data_type: DataType,
}

/// 仮想データセットの実体。どれも、呼び出しの決まり（key=・where=・rows=・row=・keep=）は同じで、行の作り方だけが違う
#[derive(Debug, Clone)]
pub enum VSource {
    /// システム仮想データセット（sys ライブラリ。エンジンに組み込み。src/sys_ds.rs）
    Sys(SysSource),
    /// ユーザ仮想データセット（.vds の定義。本体を増分ごとに実行する）
    User(Arc<UserVds>),
    /// 文の埋め込み（.ysgio の EMBEDDING。text を渡すと vector を1行返す。src/embed.rs）
    Embed(Arc<crate::embed::EmbedVds>),
    /// Web API（.ysgio の type = "api"。増分 1 つが 1 ページ。src/api.rs）
    Api(Arc<crate::api::ApiVds>),
}

impl PartialEq for VSource {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (VSource::Sys(a), VSource::Sys(b)) => a == b,
            (VSource::User(a), VSource::User(b)) => Arc::ptr_eq(a, b),
            (VSource::Embed(a), VSource::Embed(b)) => Arc::ptr_eq(a, b),
            (VSource::Api(a), VSource::Api(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// ユーザ仮想データセット（リファレンス 18章）
#[derive(Debug)]
pub struct UserVds {
    /// データセット名（例: 暦.日）
    pub name: String,
    /// 定義ファイルの名前（エラー表示用。例: 日.vds）
    pub file: String,
    pub plan: VdsPlan,
}

impl VSource {
    /// システム仮想データセットの実体（行を読んでおかない。コンパイルとエディタ用）
    pub fn sys(ds: SysDs) -> Self {
        VSource::Sys(SysSource::plain(ds))
    }

    /// 文 1 つ分の実体にする: 文の書き方（keep= の列の名前・where= に書いた名前）を見せて、列や向きを決めてもらう。
    /// どう受け取るかは種類ごと（システム仮想データセットは SysSource::with_statement）。受け取れない書き方は、わけを返す
    pub fn for_statement(self, keep: &[String], where_columns: &[String]) -> std::result::Result<Self, String> {
        match self {
            VSource::Sys(s) => {
                // counter は、どの仮想データセットにもある列（sys.for の列の名前や、sys.cols のメタデータの名前にはしない）
                let keep: Vec<String> = keep.iter().filter(|c| *c != COUNTER).cloned().collect();
                Ok(VSource::Sys(s.with_statement(&keep, where_columns)?))
            }
            other => Ok(other),
        }
    }

    pub fn name(&self) -> String {
        match self {
            VSource::Sys(s) => s.ds.name(),
            VSource::User(u) => u.name.clone(),
            VSource::Embed(e) => e.name.clone(),
            VSource::Api(a) => a.name.clone(),
        }
    }

    /// 行の数が決まっているか（rows= を書かなければ全部の行を返す）
    pub fn finite(&self) -> bool {
        match self {
            VSource::Sys(s) => s.ds.finite(),
            VSource::User(_) => false,
            VSource::Embed(_) | VSource::Api(_) => true,
        }
    }

    /// 1つの増分が必ず1行か（where= が無ければ、row= 行目を直接作れる。spec §3A.2）
    fn one_row_per_step(&self) -> bool {
        match self {
            VSource::Sys(s) => s.ds.one_row_per_step(),
            VSource::User(_) | VSource::Api(_) => false,
            VSource::Embed(_) => true,
        }
    }

    /// 列のベクトルの出自（文の埋め込みの vector だけ。ほかは None）
    pub fn origin(&self, column: &str) -> Option<crate::value::Origin> {
        match self {
            VSource::Embed(e) if column == "vector" => Some(e.origin.clone()),
            _ => None,
        }
    }

    /// 結果の列（key= の引数 → 定義が作る列の順）
    pub fn columns(&self) -> Vec<VColumn> {
        match self {
            VSource::Sys(s) => s.columns(),
            VSource::Embed(e) => vec![
                VColumn { name: "text".into(), data_type: DataType::Utf8 },
                VColumn { name: "vector".into(), data_type: crate::value::vector_type(e.dim) },
            ],
            VSource::Api(a) => a.columns().into_iter().map(|(name, data_type)| VColumn { name, data_type }).collect(),
            VSource::User(u) => u
                .plan
                .columns
                .iter()
                .map(|c| VColumn { name: c.name.clone(), data_type: c.kind.canonical_type() })
                .collect(),
        }
    }

    /// key= の引数の数（columns の先頭から）
    pub fn n_args(&self) -> usize {
        match self {
            VSource::Sys(s) => s.ds.n_args(),
            VSource::Embed(_) => 1,
            VSource::Api(a) => a.def.args.len(),
            VSource::User(u) => u.plan.n_keys,
        }
    }

    /// i 番目の引数のデフォルト値（spec §3A.5。システム仮想データセットには無い）
    pub fn default(&self, i: usize) -> Option<Value> {
        match self {
            VSource::Sys(_) | VSource::Embed(_) | VSource::Api(_) => None,
            VSource::User(u) => u.plan.columns.get(i).and_then(|c| c.default.clone()),
        }
    }

    /// 増分 step の行を作って out に足す（ユーザ仮想データセットは本体を実行し、OUTPUT; の行を足す）。
    /// ユーザ仮想データセットは、キャッシュに覚えていればそれを使う
    /// at は、呼び出した文の (行, 見出し)（パンドラの箱に入れるとき用）
    #[allow(clippy::too_many_arguments)]
    fn generate(&self, args: &[Value], step: u64, limit: usize, cache: &mut VdsCache, pandora: &mut Pandora, out: &mut Vec<Vec<Value>>, at: (usize, &str)) -> Result<Generated> {
        match self {
            // 読めなかったとき（sys.dir のフォルダが無い、など）は 0 行にして、パンドラの箱に入れる
            VSource::Sys(s) => match s.generate(args, step, out) {
                Ok(true) => Ok(Generated::Made),
                Ok(false) => Ok(Generated::End),
                Err(why) => {
                    pandora.add(at.0, at.1, &format!("{}: {why}。0行としました", s.ds.name()), || {
                        s.columns().iter().zip(args).map(|(c, v)| format!("{} = {}", c.name, show_value(v))).collect::<Vec<_>>().join(", ")
                    });
                    Ok(Generated::Made)
                }
            },
            // 読めなかったとき（キーが無い・相手が断った）も、0 行にして、パンドラの箱に入れる
            VSource::Api(a) => match a.generate(args, step, out) {
                Ok(true) => Ok(Generated::Made),
                Ok(false) => Ok(Generated::End),
                Err(why) => {
                    pandora.add(at.0, at.1, &format!("{}: {why}。0行としました", a.name), || {
                        a.def.args.iter().zip(args).map(|((name, _), v)| format!("{name} = {}", show_value(v))).collect::<Vec<_>>().join(", ")
                    });
                    Ok(Generated::Made)
                }
            },
            // 1回の呼び出しで1行（渡した文字列と、そのベクトル）
            VSource::Embed(e) => match (step, args.first()) {
                (0, Some(Value::Str(text))) => {
                    out.push(vec![Value::Str(text.clone()), e.embed(text.as_str())]);
                    Ok(Generated::Made)
                }
                _ => Ok(Generated::End),
            },
            VSource::User(u) => {
                let Ok(step_value) = i64::try_from(step) else { return Ok(Generated::End) };
                if cache.capacity == 0 {
                    crate::exec::run_vds_body(u, args, step_value, limit, pandora, out)?;
                    return Ok(Generated::Made);
                }
                let key: CacheKey = (Arc::as_ptr(u) as usize, args.to_vec(), step);
                if let Some(e) = cache.map.get(&key) {
                    // 定義の中の出来事も、本体を実行したときと同じ回数になるよう数え直す
                    out.extend(e.rows.iter().cloned());
                    if !e.notes.is_empty() {
                        pandora.merge(e.notes.clone());
                    }
                    return Ok(Generated::Cached);
                }
                let mut rows = Vec::new();
                let mut notes = Pandora::default();
                crate::exec::run_vds_body(u, args, step_value, limit, &mut notes, &mut rows)?;
                out.extend(rows.iter().cloned());
                pandora.merge(notes.clone());
                cache.insert(key, CacheEntry { rows, notes });
                Ok(Generated::Made)
            }
        }
    }
}

/// 増分1つ分の行を作った結果
enum Generated {
    /// 作った（ユーザー定義は本体を実行した）
    Made,
    /// キャッシュに覚えていた行を使った
    Cached,
    /// 型の範囲を超えて、これ以上作れない
    End,
}

/// コンパイル済みの仮想データセットの呼び出し（STREAM / LOOKUP / 内側 FOREACH 1つ分）
#[derive(Debug, Clone, PartialEq)]
pub struct VCall {
    pub ds: VSource,
    /// key= の引数の値（columns の先頭から順に。どれかが NULL なら該当なし）
    pub args: Vec<CExpr>,
    /// エラー表示用（「FOREACH sys.for」など）
    pub label: String,
    /// 文の行番号（実行時エラーの表示用）
    pub line: usize,
    /// key= の PDV の変数のスロット
    pub key_slots: Vec<usize>,
    /// where=。「作った行の列（columns の並び）の後ろに PDV を並べたもの」に対して評価する
    /// （作った行の列は列の番号、PDV の変数は 列の数 + スロット）
    pub filter: Option<CExpr>,
    /// 統計表示用: where= の書き方
    pub filter_desc: Option<String>,
    /// keep= の列（columns の番号。columns の数と同じ番号は、受け取った行の番号 = COUNTER）
    pub var_cols: Vec<usize>,
    /// rows=（PDV に対して評価する整数）。None は LOOKUP（1行）
    pub rows: Option<CExpr>,
    /// 何行目から受け取るか（LOOKUP の row=、FOREACH・STREAM の rows=始まり..終わり の始まり。PDV に対して評価する整数）。None は 1
    pub firstrow: Option<CExpr>,
    /// 何行目まで受け取るか（rows=始まり..終わり の終わり）。None なら rows の数だけ
    pub rows_to: Option<CExpr>,
}

impl VCall {
    /// 統計の表示（spec §7）。label は「STREAM 名前」「LOOKUP 名前」「FOREACH 名前」
    pub fn stats_line(&self, s: &VStats) -> crate::report::Stat {
        let filter = self.filter_desc.as_deref().unwrap_or("なし");
        let skipped = if self.firstrow.is_some() { format!("飛ばした行 {} 行、", s.skipped) } else { String::new() };
        // ユーザー定義はキャッシュに当たった割合も出す（spec §3A.3）
        let cache = match self.ds {
            VSource::User(_) => {
                let pct = if s.steps == 0 { 0.0 } else { s.cache_hits as f64 * 100.0 / s.steps as f64 };
                format!("（キャッシュに当たった {} 回、{pct:.1}%）", s.cache_hits)
            }
            VSource::Sys(_) | VSource::Embed(_) | VSource::Api(_) => String::new(),
        };
        let text = format!(
            "{}（仮想データセット）: 呼び出し {} 回、増分 {} 回{cache}で作った行 {} 行 → {skipped}where= に合って渡した行 {} 行（1回あたり最大 {} 行）／ where=: {filter}",
            self.label, s.calls, s.steps, s.generated, s.returned, s.max_returned
        );
        let stat = crate::report::Stat::new(self.line, &self.label, text)
            .count("呼び出し", s.calls, "回")
            .count("作った行", s.generated, "行")
            .count("渡した行", s.returned, "行");
        if let VSource::User(_) = self.ds { stat.count("キャッシュに当たった", s.cache_hits, "回") } else { stat }
    }

    fn err(&self, message: String) -> DataFusionError {
        plan_err(format!("{}行目: {}: {message}", self.line, self.label))
    }

    /// 引数の表示（例: start_date = 2026-12-19）。パンドラの箱の例に使う
    fn args_desc(&self, args: &[Value]) -> String {
        if args.is_empty() {
            return "引数なし".into();
        }
        let columns = self.ds.columns();
        columns.iter().zip(args).map(|(c, v)| format!("{} = {}", c.name, show_value(v))).collect::<Vec<_>>().join(", ")
    }

    /// 行数の指定（name は、後ろに「の値」を続けられる形）を評価する。NULL や範囲外ならパンドラの箱に入れて None（0 行）
    fn count(&self, e: &CExpr, name: &str, min: i64, pdv: &[Value], pandora: &mut Pandora) -> Result<Option<u64>> {
        match e.eval(pdv).map_err(|e| self.err(e.to_string()))? {
            Value::Int(n) if n >= min => Ok(Some(n as u64)),
            v => {
                let what = if v.is_null() {
                    format!("{name}の値が NULL のため、0行としました")
                } else if min == 0 {
                    format!("{name}の値が負の数のため、0行としました")
                } else {
                    format!("{name}の値が {min} より小さいため、0行としました")
                };
                pandora.add(self.line, &self.label, &what, || format!("{} = {}", name.replace('=', "").trim_end(), show_value(&v)));
                Ok(None)
            }
        }
    }

    /// PDV の値で呼び出しを始める（行は VRows::next で1行ずつ作る）。
    /// key= の値が NULL なら該当なし（Parquet の key= と同じ）、rows= が 0 なら 0 行、
    /// rows= が負・NULL、row= が 1 より小さい・NULL なら 0 行でパンドラの箱
    pub fn start(&self, pdv: &[Value], pandora: &mut Pandora) -> Result<VRows<'_>> {
        let mut rows = VRows {
            call: self,
            args: Vec::new(),
            env: Vec::new(),
            rows: 0,
            skip: 0,
            step: 0,
            done: true,
            buffer: VecDeque::new(),
            scratch: Vec::new(),
            stats: VStats { calls: 1, ..VStats::default() },
        };
        if self.key_slots.iter().any(|&s| pdv[s].is_null()) {
            return Ok(rows);
        }
        for a in &self.args {
            let v = a.eval(pdv).map_err(|e| self.err(e.to_string()))?;
            if v.is_null() {
                return Ok(rows);
            }
            rows.args.push(v);
        }
        rows.rows = match &self.rows {
            None => 1,
            Some(e) => match self.count(e, "rows= ", 0, pdv, pandora)? {
                Some(n) => n,
                None => return Ok(rows),
            },
        };
        if let Some(e) = &self.firstrow {
            let name = if self.rows.is_none() { "row= " } else { "rows= の始まり" };
            match self.count(e, name, 1, pdv, pandora)? {
                Some(n) => rows.skip = n - 1,
                None => return Ok(rows),
            }
        }
        // 終わりが始まりより前なら 0 行（FOREACH i in (5 .. 1) と同じ。箱には入れない）
        if let Some(e) = &self.rows_to {
            match self.count(e, "rows= の終わり", 0, pdv, pandora)? {
                Some(n) => rows.rows = n.saturating_sub(rows.skip),
                None => return Ok(rows),
            }
        }
        // where= は「作った行の列 + PDV」に対して評価する（PDV は呼び出しの始まりの値。ループの本体で変えても条件は変わらない）
        if self.filter.is_some() {
            rows.env.resize(self.ds.columns().len(), Value::Null);
            rows.env.extend_from_slice(pdv);
        } else if self.ds.one_row_per_step() {
            // 1つの増分が必ず1行なら、where= が無ければ row= 行目を直接作る（spec §3A.2）
            rows.step = rows.skip;
            rows.stats.skipped = rows.skip;
            rows.skip = 0;
        }
        rows.done = rows.rows == 0;
        Ok(rows)
    }

    /// PDV の値で呼び出し、where= に合う行（keep= の列）をすべて返す（STREAM・テスト用）
    pub fn rows(&self, pdv: &[Value], limit: usize, cache: &mut VdsCache, stats: &mut VStats, pandora: &mut Pandora) -> Result<Vec<Vec<Value>>> {
        let mut it = self.start(pdv, pandora)?;
        let mut out = Vec::new();
        while let Some(r) = it.next(limit, cache, pandora)? {
            out.push(r);
        }
        it.finish(stats);
        Ok(out)
    }

    /// PDV の値で呼び出し、where= に合う row= 行目の1行（keep= の列）を返す（LOOKUP）
    pub fn first(&self, pdv: &[Value], limit: usize, cache: &mut VdsCache, stats: &mut VStats, pandora: &mut Pandora) -> Result<Option<Vec<Value>>> {
        let mut it = self.start(pdv, pandora)?;
        let r = it.next(limit, cache, pandora)?;
        it.finish(stats);
        Ok(r)
    }
}

/// 呼び出し1回分の、作りかけの行（spec §3A.2: 1行ずつ渡す）
pub struct VRows<'a> {
    call: &'a VCall,
    /// key= の引数の値
    args: Vec<Value>,
    /// where= を評価する並び（作った行の列 + 呼び出しの始まりの PDV）
    env: Vec<Value>,
    /// rows=（あと何行渡すか）
    rows: u64,
    /// row= の前で、あと何行捨てるか
    skip: u64,
    /// 次に定義を呼ぶ増分
    step: u64,
    /// これ以上の行は無い
    done: bool,
    /// 作ったがまだ渡していない行（同じ増分で複数行を返したとき）
    buffer: VecDeque<Vec<Value>>,
    scratch: Vec<Vec<Value>>,
    stats: VStats,
}

impl VRows<'_> {
    /// where= に合う次の行（keep= の列）。rows= に届いたら None。
    /// limit は定義を呼ぶ回数の上限で、rows= に届く前に達したら打ち切ってパンドラの箱に入れる（直接飛んだ分は数えない）
    pub fn next(&mut self, limit: usize, cache: &mut VdsCache, pandora: &mut Pandora) -> Result<Option<Vec<Value>>> {
        let call = self.call;
        while !self.done {
            let Some(row) = self.buffer.pop_front() else {
                if self.stats.steps >= limit as u64 {
                    self.done = true;
                    let what = format!(
                        "rows= の行数に届く前に、定義を呼んだ回数が上限（{limit} 回）に達したため、そこまでで打ち切りました（where= に合う行がめったに無い、定義が OUTPUT; しない、などを確認してください。上限は起動引数 --vds-row-limit=回数 で変えられます）"
                    );
                    pandora.add(call.line, &call.label, &what, || call.args_desc(&self.args));
                    break;
                }
                self.scratch.clear();
                match call.ds.generate(&self.args, self.step, limit, cache, pandora, &mut self.scratch, (call.line, &call.label))? {
                    Generated::End => {
                        self.done = true; // 型の範囲の終わり
                        break;
                    }
                    Generated::Cached => self.stats.cache_hits += 1,
                    Generated::Made => {}
                }
                self.step += 1;
                self.stats.steps += 1;
                self.stats.generated += self.scratch.len() as u64;
                self.buffer.extend(self.scratch.drain(..));
                continue;
            };
            if let Some(f) = &call.filter {
                self.env[..row.len()].clone_from_slice(&row);
                if !truthy(&f.eval(&self.env).map_err(|e| call.err(e.to_string()))?) {
                    continue;
                }
            }
            if self.skip > 0 {
                self.skip -= 1;
                self.stats.skipped += 1;
                continue;
            }
            self.rows -= 1;
            self.done = self.rows == 0;
            self.stats.returned += 1;
            // 受け取った行の番号（where= に合った行を 1 から数える。row= で飛ばした行も数える）
            let counter = || Value::Int((self.stats.skipped + self.stats.returned) as i64);
            return Ok(Some(call.var_cols.iter().map(|&c| row.get(c).cloned().unwrap_or_else(counter)).collect()));
        }
        Ok(None)
    }

    /// 統計を足す
    pub fn finish(self, stats: &mut VStats) {
        let mut s = self.stats;
        s.max_returned = s.returned as usize;
        stats.merge(&s);
    }
}

/// 仮想データセットの列の型の種類
pub fn column_kind(c: &VColumn) -> Kind {
    Kind::of(&c.data_type)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i(v: i64) -> Value {
        Value::Int(v)
    }

    /// sys.for の呼び出し（keep=i）。PDV のスロット 0 を rows=、1 を row= に使う
    fn for_call(firstrow: bool) -> VCall {
        VCall {
            ds: VSource::sys(SysDs::For),
            args: vec![],
            label: "FOREACH sys.for".into(),
            line: 3,
            key_slots: vec![],
            filter: None,
            filter_desc: None,
            var_cols: vec![0],
            rows: Some(CExpr::Slot(0)),
            firstrow: firstrow.then_some(CExpr::Slot(1)),
            rows_to: None,
        }
    }

    fn ints(rows: Vec<Vec<Value>>) -> Vec<i64> {
        rows.into_iter()
            .map(|r| match r[0] {
                Value::Int(v) => v,
                _ => panic!("整数のはず"),
            })
            .collect()
    }

    fn call(v: &VCall, pdv: &[Value], stats: &mut VStats) -> Vec<i64> {
        ints(v.rows(pdv, DEFAULT_ROW_LIMIT, &mut VdsCache::new(0), stats, &mut Pandora::default()).unwrap())
    }

    /// mod(i, 3) = 0 の条件（作った行の列 0 = i）
    fn multiple_of_3() -> CExpr {
        use crate::parser::{BinOp, Expr};
        let e = Expr::Binary(
            BinOp::Eq,
            Box::new(Expr::Call("mod".into(), vec![Expr::Var("i".into()), Expr::Int(3)])),
            Box::new(Expr::Int(0)),
        );
        crate::expr::compile_expr(&e, &|n: &str| (n == "i").then_some((0, Kind::Int))).unwrap().0
    }

    #[test]
    fn 行番号を_rows_行() {
        let mut stats = VStats::default();
        assert_eq!(call(&for_call(false), &[i(3)], &mut stats), [1, 2, 3]);
        assert!(call(&for_call(false), &[i(0)], &mut stats).is_empty());
        assert_eq!(stats.steps, 3);
    }

    #[test]
    fn firstrow_は_where_が無ければ直接飛ぶ() {
        let mut stats = VStats::default();
        // 2 行目から 3 行
        assert_eq!(call(&for_call(true), &[i(3), i(2)], &mut stats), [2, 3, 4]);
        assert_eq!(stats, VStats { calls: 1, steps: 3, generated: 3, skipped: 1, returned: 3, max_returned: 3, overwritten: 0, cache_hits: 0, ..VStats::default() });
        // 上限より先でも、飛ばした分は数えないので打ち切りにならない
        let mut pandora = Pandora::default();
        let rows = for_call(true).rows(&[i(2), i(1_000_000_000)], 5, &mut VdsCache::new(0), &mut VStats::default(), &mut pandora).unwrap();
        assert_eq!(ints(rows), [1_000_000_000, 1_000_000_001]);
        assert!(pandora.is_empty());
    }

    #[test]
    fn firstrow_は_where_に合う行で数える() {
        let mut v = for_call(true);
        v.filter = Some(multiple_of_3());
        let mut stats = VStats::default();
        // 3 の倍数の 2 つ目から 2 行: 6, 9
        assert_eq!(call(&v, &[i(2), i(2)], &mut stats), [6, 9]);
        // 3 は作って捨てる。9 で rows= に届いたので 10 以降は作らない
        assert_eq!(stats, VStats { calls: 1, steps: 9, generated: 9, skipped: 1, returned: 2, max_returned: 2, overwritten: 0, cache_hits: 0, ..VStats::default() });
    }

    #[test]
    fn lookup_は_firstrow_行目の1行() {
        let mut v = for_call(true);
        v.rows = None;
        v.filter = Some(multiple_of_3());
        let first = |firstrow: i64| v.first(&[Value::Null, i(firstrow)], DEFAULT_ROW_LIMIT, &mut VdsCache::new(0), &mut VStats::default(), &mut Pandora::default()).unwrap();
        assert_eq!(first(1), Some(vec![i(3)]));
        assert_eq!(first(3), Some(vec![i(9)]));
    }

    #[test]
    fn 上限で打ち切ってパンドラの箱に入れる() {
        let mut v = for_call(false);
        v.filter = Some(multiple_of_3());
        let mut pandora = Pandora::default();
        let mut stats = VStats::default();
        // 1..5 の中に 3 の倍数は 1 つだけ
        assert_eq!(ints(v.rows(&[i(10)], 5, &mut VdsCache::new(0), &mut stats, &mut pandora).unwrap()), [3]);
        assert_eq!(stats.steps, 5);
        let lines = pandora.lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("3行目 FOREACH sys.for: rows= の行数に届く前に、定義を呼んだ回数が上限（5 回）に達したため"), "{lines:?}");
        assert!(lines[0].ends_with("（1 回。最初: 引数なし）"), "{lines:?}");
        // ちょうど上限で rows= に届けば打ち切りではない
        let mut pandora = Pandora::default();
        assert_eq!(for_call(false).rows(&[i(5)], 5, &mut VdsCache::new(0), &mut VStats::default(), &mut pandora).unwrap().len(), 5);
        assert!(pandora.is_empty());
    }

    #[test]
    fn rows_や_firstrow_が範囲外() {
        let mut pandora = Pandora::default();
        let run = |pdv: &[Value], pandora: &mut Pandora| for_call(true).rows(pdv, 5, &mut VdsCache::new(0), &mut VStats::default(), pandora).unwrap();
        // rows=0 は 0 行（箱には入れない）
        assert!(run(&[i(0), i(1)], &mut pandora).is_empty());
        assert!(pandora.is_empty());
        // NULL・範囲外なら 0 行（箱に入れる）
        for pdv in [[Value::Null, i(1)], [i(-1), i(1)], [i(1), Value::Null], [i(1), i(0)]] {
            assert!(run(&pdv, &mut pandora).is_empty());
        }
        assert_eq!(
            pandora.lines(),
            [
                "3行目 FOREACH sys.for: rows= の値が NULL のため、0行としました（1 回。最初: rows = NULL）",
                "3行目 FOREACH sys.for: rows= の値が負の数のため、0行としました（1 回。最初: rows = -1）",
                "3行目 FOREACH sys.for: rows= の始まりの値が NULL のため、0行としました（1 回。最初: rows の始まり = NULL）",
                "3行目 FOREACH sys.for: rows= の始まりの値が 1 より小さいため、0行としました（1 回。最初: rows の始まり = 0）",
            ]
        );
    }

    #[test]
    fn キャッシュは上限を超えたら古いものから捨てる() {
        let entry = |n: usize| CacheEntry { rows: vec![vec![i(1)]; n], notes: Pandora::default() };
        let key = |s: u64| (1usize, vec![i(7)], s);
        let mut c = VdsCache::new(5);
        c.insert(key(0), entry(2));
        c.insert(key(1), entry(2));
        c.insert(key(2), entry(0)); // 0 行も 1 行分として数える
        assert_eq!(c.rows, 5);
        // 2 行入れるには、古い key(0) を捨てる
        c.insert(key(3), entry(2));
        assert!(!c.map.contains_key(&key(0)) && c.map.contains_key(&key(1)) && c.map.contains_key(&key(3)));
        assert_eq!(c.rows, 5);
        // 上限より多い行は覚えない
        c.insert(key(4), entry(6));
        assert!(!c.map.contains_key(&key(4)));
        assert_eq!(c.rows, 5);
    }

}
