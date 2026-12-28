//! GROUPBY の集計（リファレンス 5章）。
//!
//! key= の値ごとに集計の途中の状態を表（Groups）に持ち、文が実行されるたびに PDV の値を加える。
//! 全行の処理が終わったら、key= の昇順（NULL は最後）に並べて Parquet に書き出す。
//! 集計は SQL・SAS と同じく NULL を無視する（すべて NULL なら結果は NULL）。
//! 並列のとき（spec §4.2）: ワーカーごとの途中の集計を、キーのハッシュで分け（パーティション）、分ごとに別のスレッドで
//! 合わせる（同じキーは必ず同じ分に入るので、スレッド同士がぶつからない）。書き出すときは、分ごとに別のスレッドで
//! キーの順に並べ、各分の先頭のいちばん小さいキーから順に取り出して書く（出力の順番は1本で読んだ場合と同じ）。
//! スピル（spec §6 の M-2）: ワーカーの表のおおよそのバイト数が予算を超えたら、グループをキーの順に並べて
//! work フォルダに中間ファイル（Arrow IPC。キーの列と、集計の途中の状態の列）を書き、表を空にする。
//! 最後に、中間ファイルをキーの順にマージしながら同じキーの途中の状態を合わせて書き出す（結果はスピルしない場合と同じ）。

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::hash::{BuildHasher, Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::error::{DataFusionError, Result};
use foldhash::fast::FixedState;
use hashbrown::hash_table::{Entry, HashTable};

use crate::compile::{GroupSpec, Var};
use crate::lookup::RowStore;
use crate::output::{Finished, OutputWriter};
use crate::parser::AggFunc;
use crate::value::{compare_non_null, compare_nulls_last, ColumnBuilder, ColumnReader, Kind, SmallStr, Value};

/// 書き出すときに1つのバッチにまとめる行数
const BATCH_ROWS: usize = 8192;

/// 一度にマージする中間ファイルの数の上限（これより多ければ、何段かに分けてマージする）
const MAX_MERGE_FILES: usize = 64;

/// グループ1つあたりの、キー・値の中身のほかに使うおおよそのバイト数
/// （索引とその空き・並べ替えの並び・塊の余り。1,000 万グループの計測から見積もった）
const GROUP_OVERHEAD: usize = 96;

/// 中間ファイルの名前の通し番号（ワーカーをまたいで重ならないように）
static SPILL_SEQ: AtomicU64 = AtomicU64::new(0);

/// スピルの設定（spec §6）
#[derive(Debug, Clone)]
pub struct SpillConfig {
    /// 中間ファイルを作るフォルダ（work フォルダ）
    pub dir: PathBuf,
    /// この表が使ってよいおおよそのバイト数
    pub budget: usize,
    /// メモリの表に持てるキー・行の数（番号を u32 で持つため。超えたらディスクに置く。spec §6）
    pub max_keys: usize,
}

/// メモリの表に持てるキー・行の数の既定（u32 の番号の上限。いちばん大きい値は印に使う）
pub const MAX_TABLE_KEYS: usize = u32::MAX as usize - 1;

impl SpillConfig {
    /// スピルしない設定（テスト用）
    pub fn none() -> Self {
        SpillConfig { dir: PathBuf::new(), budget: usize::MAX, max_keys: MAX_TABLE_KEYS }
    }
}

/// グループの表。グループごとの Vec は作らず、キーと途中の状態を、それぞれ1本の並びに現れた順で置く。
/// 索引には、キーのハッシュと行の番号だけを持つ（1行の集計で、表を引くのは1回）
struct Groups {
    index: HashTable<(u64, u32)>,
    keys: RowStore<Value>,
    states: RowStore<AggState>,
}

impl Groups {
    fn new(n_keys: usize, n_aggs: usize) -> Self {
        Groups { index: HashTable::new(), keys: RowStore::new(n_keys), states: RowStore::new(n_aggs) }
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    /// キー（key の値の並び）のグループの行の番号。無ければ states の状態で足す（足したら true）
    fn row_of<'a, S: IntoIterator<Item = AggState>>(&mut self, key: impl Iterator<Item = &'a Value> + Clone, states: impl FnOnce() -> S) -> (usize, bool) {
        let hash = hash_key(key.clone());
        let same = |e: &(u64, u32)| e.0 == hash && self.keys.row(e.1 as usize).iter().eq(key.clone());
        match self.index.entry(hash, same, |e| e.0) {
            Entry::Occupied(e) => (e.get().1 as usize, false),
            Entry::Vacant(e) => {
                let row = e.insert((hash, 0)).into_mut();
                row.1 = u32::try_from(self.keys.len()).expect("MAX_TABLE_KEYS を超える前にディスクへ書き出している");
                let row = row.1 as usize;
                self.keys.push(key.cloned());
                self.states.push(states());
                (row, true)
            }
        }
    }

    fn find(&self, key: &[Value]) -> Option<usize> {
        let hash = hash_key(key.iter());
        self.index.find(hash, |e| e.0 == hash && self.keys.row(e.1 as usize) == key).map(|e| e.1 as usize)
    }

    /// キーの順に並べた行（1列目のキーの値と、行の番号）。1列目の値を手元に置くと、比べるたびに表を見に行かなくて済む。
    /// 現れた順から並べ替えるので、入力がもともとキーの順ならほとんど時間がかからない。
    /// exact なら、並びで同じになる別の値（0.0 と -0.0 など）も区別する（merge_order）
    fn sorted(&self, exact: bool) -> Vec<(Value, u32)> {
        let mut rows: Vec<(Value, u32)> = (0..self.len()).map(|r| (self.keys.row(r).first().cloned().unwrap_or(Value::Null), r as u32)).collect();
        let order = if exact { merge_order } else { compare_keys };
        rows.sort_by(|a, b| self.compare_rows(a, self, b, order));
        rows
    }

    /// 並べた行どうしを比べる（other は b の行のある表）
    fn compare_rows(&self, a: &(Value, u32), other: &Groups, b: &(Value, u32), order: fn(&[Value], &[Value]) -> Ordering) -> Ordering {
        match compare_nulls_last(&a.0, &b.0) {
            Some(Ordering::Less) => Ordering::Less,
            Some(Ordering::Greater) => Ordering::Greater,
            _ => order(self.keys.row(a.1 as usize), other.keys.row(b.1 as usize)),
        }
    }

    /// グループを現れた順に f に渡す（渡し終わった分から、メモリを返していく）
    fn drain(self, f: impl FnMut(&mut Vec<Value>, &mut Vec<AggState>) -> Result<()>) -> Result<()> {
        drop(self.index);
        drain_rows(self.keys, self.states, f)
    }

    /// 別の表のグループ（キーと途中の状態）を合わせる
    fn absorb(&mut self, keys: RowStore<Value>, states: RowStore<AggState>) -> Result<()> {
        drain_rows(keys, states, |key, states| {
            let (row, new) = self.row_of(key.iter(), || states.drain(..));
            if !new {
                for (mine, o) in self.states.row_mut(row).iter_mut().zip(states.drain(..)) {
                    mine.merge(o)?;
                }
            }
            Ok(())
        })
    }
}

/// キーと途中の状態の並びを、1行ずつ f に渡す
fn drain_rows(keys: RowStore<Value>, states: RowStore<AggState>, mut f: impl FnMut(&mut Vec<Value>, &mut Vec<AggState>) -> Result<()>) -> Result<()> {
    let (n, n_keys, n_aggs) = (keys.len(), keys.stride(), states.stride());
    let (mut keys, mut states) = (keys.into_values(), states.into_values());
    let (mut key, mut state) = (Vec::new(), Vec::new());
    for _ in 0..n {
        key.clear();
        key.extend(keys.by_ref().take(n_keys));
        state.clear();
        state.extend(states.by_ref().take(n_aggs));
        f(&mut key, &mut state)?;
    }
    Ok(())
}

/// キーのハッシュ（どのワーカーでも同じ値になる）
fn hash_key<'a>(key: impl Iterator<Item = &'a Value>) -> u64 {
    let mut h = FixedState::default().build_hasher();
    for v in key {
        v.hash(&mut h);
    }
    h.finish()
}

/// 集計1つ分の途中の状態
#[derive(Debug, Clone)]
enum AggState {
    SumInt(Option<i64>),
    SumFloat(Option<f64>),
    /// min= / max=（NULL でない値が来るまでは NULL）
    Min(Value),
    Max(Value),
    Mean { sum: f64, n: i64 },
}

impl AggState {
    fn new(func: AggFunc, kind: &Kind) -> Self {
        match func {
            AggFunc::Sum if *kind == Kind::Int => AggState::SumInt(None),
            AggFunc::Sum => AggState::SumFloat(None),
            AggFunc::Min => AggState::Min(Value::Null),
            AggFunc::Max => AggState::Max(Value::Null),
            AggFunc::Mean => AggState::Mean { sum: 0.0, n: 0 },
        }
    }

    /// 値を1つ加える（NULL は無視する）
    fn add(&mut self, v: &Value) -> Result<()> {
        if v.is_null() {
            return Ok(());
        }
        match (self, v) {
            (AggState::SumInt(s), Value::Int(x)) => add_int(s, *x)?,
            (AggState::SumFloat(s), v) => *s = Some(s.unwrap_or(0.0) + as_f64(v)),
            (AggState::Min(m), v) => {
                if m.is_null() || compare(v, m)? == Ordering::Less {
                    *m = v.clone();
                }
            }
            (AggState::Max(m), v) => {
                if m.is_null() || compare(v, m)? == Ordering::Greater {
                    *m = v.clone();
                }
            }
            (AggState::Mean { sum, n }, v) => {
                *sum += as_f64(v);
                *n += 1;
            }
            (state, v) => unreachable!("コンパイル時に型を確認済み: {state:?} に {v:?}"),
        }
        Ok(())
    }

    /// 別のワーカーの途中の集計を合わせる（spec §4.2。結果は1つのワーカーで集計した場合と同じ）
    fn merge(&mut self, other: AggState) -> Result<()> {
        match (self, other) {
            (AggState::SumInt(s), AggState::SumInt(o)) => {
                if let Some(o) = o {
                    add_int(s, o)?;
                }
            }
            (AggState::SumFloat(s), AggState::SumFloat(o)) => {
                if let Some(o) = o {
                    *s = Some(s.unwrap_or(0.0) + o);
                }
            }
            (state @ (AggState::Min(_) | AggState::Max(_)), AggState::Min(v) | AggState::Max(v)) => state.add(&v)?,
            (AggState::Mean { sum, n }, AggState::Mean { sum: s2, n: n2 }) => {
                *sum += s2;
                *n += n2;
            }
            (state, other) => unreachable!("同じ GROUPBY の集計どうし: {state:?} と {other:?}"),
        }
        Ok(())
    }

    /// 集計結果
    fn result(&self) -> Value {
        match self {
            AggState::SumInt(s) => s.map_or(Value::Null, Value::Int),
            AggState::SumFloat(s) => s.map_or(Value::Null, Value::Float),
            AggState::Min(v) | AggState::Max(v) => v.clone(),
            AggState::Mean { n: 0, .. } => Value::Null,
            AggState::Mean { sum, n } => Value::Float(sum / *n as f64),
        }
    }
}

/// 整数の合計に足す（桁あふれはエラー）
fn add_int(s: &mut Option<i64>, x: i64) -> Result<()> {
    let sum = s.unwrap_or(0).checked_add(x).ok_or_else(|| {
        DataFusionError::Execution("sum= の合計が整数の範囲を超えました（桁あふれ）".into())
    })?;
    *s = Some(sum);
    Ok(())
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Int(i) => *i as f64,
        Value::Float(f) => *f,
        other => unreachable!("コンパイル時に数値であることを確認済み: {other:?}"),
    }
}

fn compare(a: &Value, b: &Value) -> Result<Ordering> {
    compare_non_null(a, b)
        .ok_or_else(|| DataFusionError::Execution(format!("min= / max= で値を比較できません: {a:?} と {b:?}")))
}

/// GROUPBY 1つ分の集計
pub struct AggTable {
    spec: GroupSpec,
    map: Groups,
    /// キーのハッシュで分けて合わせた後の分（merge_all の結果。それまでは空で、map を使う）
    parts: Vec<Groups>,
    /// 統計: 集計に加えた行数
    pub rows_added: usize,
    /// key= の変数の種類（中間ファイルの列の型）
    key_kinds: Vec<Kind>,
    spill: SpillConfig,
    /// map のおおよそのバイト数
    bytes: usize,
    /// 統計: bytes のいちばん大きかった値
    pub peak: usize,
    /// 書き出した中間ファイル（それぞれキーの順に並び、同じキーは1つだけ）
    runs: Vec<PathBuf>,
    /// 統計: 予算を超えて中間ファイルを書いた回数
    pub spills: usize,
    /// 統計: グループの数（42 億件）で書き出したことがあるか
    pub spilled_by_count: bool,
    /// 進み具合に、前に知らせた (グループの数, バイト数)
    told: (usize, usize),
}

impl AggTable {
    pub fn new(spec: GroupSpec, key_kinds: Vec<Kind>, spill: SpillConfig) -> Self {
        let map = Groups::new(spec.key_slots.len(), spec.aggs.len());
        Self { spec, map, parts: Vec::new(), rows_added: 0, key_kinds, spill, bytes: 0, peak: 0, runs: Vec::new(), spills: 0, spilled_by_count: false, told: (0, 0) }
    }

    /// 進み具合に知らせる分: 前に呼んだときからの (グループの数の変化, バイト数の変化, ディスクに書き出したことがあるか)
    pub fn changed(&mut self) -> (i64, i64, bool) {
        let now = (self.map.len(), self.bytes);
        let before = std::mem::replace(&mut self.told, now);
        (now.0 as i64 - before.0 as i64, now.1 as i64 - before.1 as i64, self.spills > 0)
    }

    /// 文の行番号（エラー表示用）
    pub fn line(&self) -> usize {
        self.spec.line
    }

    /// グループの数
    pub fn len(&self) -> usize {
        self.map.len() + self.parts.iter().map(|p| p.len()).sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// その時点の PDV の値を集計に加える
    pub fn add(&mut self, pdv: &[Value]) -> Result<()> {
        let spec = &self.spec;
        let key = spec.key_slots.iter().map(|&s| &pdv[s]);
        let (row, new) = self.map.row_of(key, || spec.aggs.iter().map(|a| AggState::new(a.func, &a.kind)));
        if new {
            self.bytes += group_bytes(self.map.keys.row(row), spec.aggs.len());
            self.peak = self.peak.max(self.bytes);
        }
        for (state, agg) in self.map.states.row_mut(row).iter_mut().zip(&spec.aggs) {
            state.add(&pdv[agg.slot])?;
        }
        self.rows_added += 1;
        let full = self.map.len() >= self.spill.max_keys;
        if self.bytes > self.spill.budget || full {
            self.spilled_by_count |= full;
            self.spill_map()?;
            self.spills += 1;
        }
        Ok(())
    }

    /// キーの途中の集計（デバッガで中身を見るため。メモリの表にあるものだけ）
    pub(crate) fn peek(&self, key: &[Value]) -> Option<Vec<Value>> {
        Some(self.map.states.row(self.map.find(key)?).iter().map(AggState::result).collect())
    }

    /// メモリの表のグループをたどる（デバッガで中身を見るため）
    pub(crate) fn scan(&self, visit: crate::inspect::Visit<'_>) -> Result<()> {
        for row in 0..self.map.len() {
            if !visit(self.map.keys.row(row), &mut || vec![self.map.states.row(row).iter().map(AggState::result).collect()])? {
                break;
            }
        }
        Ok(())
    }

    /// map のグループをキーの順に並べて中間ファイルに書き、map を空にする
    fn spill_map(&mut self) -> Result<()> {
        if self.map.len() == 0 {
            return Ok(());
        }
        let map = std::mem::replace(&mut self.map, Groups::new(self.spec.key_slots.len(), self.spec.aggs.len()));
        let path = self.spill_path();
        let mut w = RunWriter::create(&path, &self.key_kinds, &self.spec)?;
        for (_, row) in map.sorted(true) {
            w.push(map.keys.row(row as usize), map.states.row(row as usize))?;
        }
        w.finish()?;
        self.runs.push(path);
        self.bytes = 0;
        Ok(())
    }

    fn spill_path(&self) -> PathBuf {
        let n = SPILL_SEQ.fetch_add(1, AtomicOrdering::Relaxed);
        self.spill.dir.join(format!("_spill_groupby_{}_{n}.arrow", self.spec.line))
    }

    /// ワーカーごとの途中の集計（同じ GROUPBY の文のもの）を1つに合わせる（spec §4.2）。
    /// 1. ワーカーごとに、グループをキーのハッシュで threads 個の分に分ける（ワーカーごとに別のスレッド）
    /// 2. 分ごとに、すべてのワーカーの分を合わせる（分ごとに別のスレッド。ワーカーの順に合わせる）
    pub fn merge_all(mut tables: Vec<AggTable>, threads: usize) -> Result<AggTable> {
        if tables.len() <= 1 {
            return Ok(tables.pop().expect("ワーカーは1つ以上"));
        }
        let n = threads.max(1);
        let spec = tables[0].spec.clone();
        let rows_added = tables.iter().map(|t| t.rows_added).sum();
        // どれかのワーカーでスピルが起きたら、全ワーカーの残りも中間ファイルにして、書き出すときにまとめてマージする
        if tables.iter().any(|t| !t.runs.is_empty()) {
            let spills = tables.iter().map(|t| t.spills).sum();
            let spilled_by_count = tables.iter().any(|t| t.spilled_by_count);
            let mut runs = Vec::new();
            let results: Vec<Result<Vec<PathBuf>>> = std::thread::scope(|s| {
                let handles: Vec<_> = tables
                    .iter_mut()
                    .map(|t| {
                        s.spawn(move || -> Result<Vec<PathBuf>> {
                            t.spill_map()?;
                            Ok(std::mem::take(&mut t.runs))
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap_or_else(|_| Err(DataFusionError::Internal("GROUPBY の中間ファイルを書くスレッドが止まりました".into()))))
                    .collect()
            });
            for r in results {
                runs.extend(r?);
            }
            let first = tables.swap_remove(0);
            return Ok(AggTable { rows_added, runs, spills, spilled_by_count, bytes: 0, peak: 0, ..first });
        }
        let merged = AggTable::new(spec.clone(), tables[0].key_kinds.clone(), tables[0].spill.clone());
        let (n_keys, n_aggs) = (spec.key_slots.len(), spec.aggs.len());
        // splits[ワーカー][分]（索引は、合わせるときに作る）
        type Split = (RowStore<Value>, RowStore<AggState>);
        let splits: Vec<Vec<Split>> = std::thread::scope(|s| {
            let handles: Vec<_> = tables
                .into_iter()
                .map(|t| {
                    s.spawn(move || -> Result<Vec<Split>> {
                        let mut parts: Vec<Split> = (0..n).map(|_| (RowStore::new(n_keys), RowStore::new(n_aggs))).collect();
                        t.map.drain(|key, states| {
                            // 索引はハッシュの下の桁を使うので、分けるのには上の桁を使う（同じ桁で分けると、索引の中で固まる）
                            let part = &mut parts[((hash_key(key.iter()) >> 32) % n as u64) as usize];
                            part.0.push(key.drain(..));
                            part.1.push(states.drain(..));
                            Ok(())
                        })?;
                        Ok(parts)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().expect("GROUPBY の集計を分けるスレッド")).collect::<Result<_>>()
        })?;
        // by_part[分][ワーカー]
        let mut by_part: Vec<Vec<Split>> = (0..n).map(|_| Vec::new()).collect();
        for worker in splits {
            for (p, groups) in worker.into_iter().enumerate() {
                by_part[p].push(groups);
            }
        }
        let parts = std::thread::scope(|s| {
            let handles: Vec<_> = by_part
                .into_iter()
                .map(|lists| {
                    s.spawn(move || -> Result<Groups> {
                        let mut all = Groups::new(n_keys, n_aggs);
                        for (keys, states) in lists {
                            all.absorb(keys, states)?;
                        }
                        Ok(all)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap_or_else(|_| Err(DataFusionError::Internal("GROUPBY の集計を合わせるスレッドが止まりました".into()))))
                .collect::<Result<Vec<_>>>()
        })?;
        Ok(AggTable { parts, rows_added, ..merged })
    }

    /// 出力のスキーマ（key= の変数、続いて集計の列）
    fn schema(&self, vars: &[Var]) -> SchemaRef {
        let keys = self.spec.key_slots.iter().map(|&s| Field::new(&vars[s].name, vars[s].data_type.clone(), true));
        let aggs = self.spec.aggs.iter().map(|a| Field::new(&a.name, a.data_type.clone(), true));
        Arc::new(Schema::new(keys.chain(aggs).collect::<Vec<_>>()))
    }

    /// 集計結果を書き出し、集計はそのまま持ち続ける（LIVE; で、新しいデータセットを読むたびに書き直すため。spec §3.10）。
    /// 書き出したグループ数と、本来の名前に置き換える前のファイルを返す。
    /// メモリの予算を超えていれば中間ファイルに逃がし、中間ファイルは消さずに次の合わせに使う
    pub fn write_keep(&mut self, vars: &[Var], path: PathBuf) -> Result<(usize, Option<Finished>)> {
        // 分けて合わせた分を1つの表に戻す（次の合わせ（merge_all）は map を使うため）
        for part in std::mem::take(&mut self.parts) {
            self.map.absorb(part.keys, part.states)?;
        }
        let n_aggs = self.spec.aggs.len();
        self.bytes = (0..self.map.len()).map(|r| group_bytes(self.map.keys.row(r), n_aggs)).sum();
        if self.bytes > self.spill.budget {
            self.spill_map()?;
            self.spills += 1;
        }
        let mut sink = GroupSink::create(self.schema(vars), &self.spec, vars, path)?;
        if !self.runs.is_empty() {
            self.spill_map()?;
            let runs = reduce_runs(std::mem::take(&mut self.runs), self)?;
            self.runs = runs;
            let mut merger = Merger::open(&self.runs, self)?;
            while let Some((key, states)) = merger.next()? {
                sink.push(&key, &states)?;
            }
            drop(merger);
            return sink.finish();
        }
        for (_, row) in self.map.sorted(false) {
            sink.push(self.map.keys.row(row as usize), self.map.states.row(row as usize))?;
        }
        sink.finish()
    }

    /// 集計結果を key= の昇順（NULL は最後）に並べて書き出す。書き出したグループ数と、
    /// 本来の名前に置き換える前のファイル（commit で置き換える）を返す。
    /// 中間ファイルがあれば、キーの順にマージしながら書き出す（spec §6）
    pub fn write(mut self, vars: &[Var], path: PathBuf) -> Result<(usize, Option<Finished>)> {
        let mut sink = GroupSink::create(self.schema(vars), &self.spec, vars, path)?;
        if !self.runs.is_empty() {
            self.spill_map()?;
            let runs = reduce_runs(std::mem::take(&mut self.runs), &self)?;
            let mut merger = Merger::open(&runs, &self)?;
            while let Some((key, states)) = merger.next()? {
                sink.push(&key, &states)?;
            }
            drop(merger);
            remove_runs(&runs);
            return sink.finish();
        }

        // 分ごとに（分けていなければ1つで）キーの順に並べる。分が複数なら別々のスレッドで
        let mut maps = self.parts;
        if maps.is_empty() {
            maps.push(self.map);
        }
        let sorted: Vec<Vec<(Value, u32)>> = std::thread::scope(|s| {
            let handles: Vec<_> = maps.iter().map(|m| s.spawn(|| m.sorted(false))).collect();
            handles.into_iter().map(|h| h.join().expect("GROUPBY の並べ替えのスレッド")).collect()
        });

        // 各分の先頭のうち、いちばん小さいキーのグループから順に書く
        let mut pos = vec![0usize; sorted.len()];
        loop {
            let mut best: Option<(usize, &(Value, u32))> = None;
            for i in 0..sorted.len() {
                let Some(row) = sorted[i].get(pos[i]) else { continue };
                if best.is_none_or(|(b, top)| maps[i].compare_rows(row, &maps[b], top, compare_keys) == Ordering::Less) {
                    best = Some((i, row));
                }
            }
            let Some((b, (_, row))) = best else { break };
            pos[b] += 1;
            sink.push(maps[b].keys.row(*row as usize), maps[b].states.row(*row as usize))?;
        }
        sink.finish()
    }
}

/// 集計結果の書き出し先（key= の変数と集計の列を、バッチにまとめて Parquet に書く）
struct GroupSink {
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    writer: OutputWriter,
    in_batch: usize,
}

impl GroupSink {
    fn create(schema: SchemaRef, spec: &GroupSpec, vars: &[Var], path: PathBuf) -> Result<Self> {
        let builders = spec
            .key_slots
            .iter()
            .map(|&s| ColumnBuilder::new(&vars[s].name, &vars[s].kind, vars[s].data_type.clone()))
            .chain(spec.aggs.iter().map(|a| ColumnBuilder::new(&a.name, &a.kind, a.data_type.clone())))
            .collect();
        let writer = OutputWriter::create(path, schema.clone())?;
        Ok(GroupSink { schema, builders, writer, in_batch: 0 })
    }

    fn push(&mut self, key: &[Value], states: &[AggState]) -> Result<()> {
        let (key_builders, state_builders) = self.builders.split_at_mut(key.len());
        for (builder, v) in key_builders.iter_mut().zip(key) {
            builder.append(v)?;
        }
        for (builder, s) in state_builders.iter_mut().zip(states) {
            builder.append(&s.result())?;
        }
        self.in_batch += 1;
        if self.in_batch == BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let columns = self.builders.iter_mut().map(ColumnBuilder::finish).collect::<Result<Vec<_>>>()?;
        self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        self.in_batch = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<(usize, Option<Finished>)> {
        if self.in_batch > 0 {
            self.flush()?;
        }
        let (summary, finished) = self.writer.finish_pending()?;
        Ok((summary.rows, finished))
    }
}

// ---------------------------------------------------------------------------
// スピル（spec §6 の M-2）
// ---------------------------------------------------------------------------

/// グループ1つのおおよそのバイト数（キーの値・集計の途中の状態と、そのほかの分）
fn group_bytes(key: &[Value], n_aggs: usize) -> usize {
    let heap: usize = key
        .iter()
        .map(|v| match v {
            Value::Str(SmallStr::Shared(s)) => s.len() + 16,
            Value::Vector(v) => v.len() * 4 + 16,
            Value::Other(_) => 64,
            _ => 0,
        })
        .sum();
    GROUP_OVERHEAD + std::mem::size_of_val(key) + n_aggs * std::mem::size_of::<AggState>() + heap
}

/// 中間ファイルのキーの並び。compare_keys で同じになる別の値（0.0 と -0.0 など）も区別して、
/// 「並びで同じ」と「ハッシュテーブルで同じキー」をそろえる（マージで合わせるのは本当に同じキーだけ）
pub(crate) fn merge_order(a: &[Value], b: &[Value]) -> Ordering {
    compare_keys(a, b).then_with(|| {
        for (x, y) in a.iter().zip(b) {
            let o = match (x, y) {
                (Value::Float(p), Value::Float(q)) => p.to_bits().cmp(&q.to_bits()),
                (Value::Other(p), Value::Other(q)) if p != q => format!("{p:?}").cmp(&format!("{q:?}")),
                _ => Ordering::Equal,
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    })
}

/// 集計1つの途中の状態を表す、中間ファイルの列の種類
fn state_kinds(func: AggFunc, kind: &Kind) -> Vec<Kind> {
    match AggState::new(func, kind) {
        AggState::SumInt(_) => vec![Kind::Int],
        AggState::SumFloat(_) => vec![Kind::Float],
        AggState::Min(_) | AggState::Max(_) => vec![kind.clone()],
        AggState::Mean { .. } => vec![Kind::Float, Kind::Int],
    }
}

/// 途中の状態を列の値にする
fn encode_state(s: &AggState, out: &mut Vec<Value>) {
    match s {
        AggState::SumInt(v) => out.push(v.map_or(Value::Null, Value::Int)),
        AggState::SumFloat(v) => out.push(v.map_or(Value::Null, Value::Float)),
        AggState::Min(v) | AggState::Max(v) => out.push(v.clone()),
        AggState::Mean { sum, n } => {
            out.push(Value::Float(*sum));
            out.push(Value::Int(*n));
        }
    }
}

/// 列の値から途中の状態に戻す（values は encode_state で並べた順）
fn decode_state(func: AggFunc, kind: &Kind, values: &mut impl Iterator<Item = Value>) -> AggState {
    let mut next = || values.next().expect("中間ファイルの列の数");
    match AggState::new(func, kind) {
        AggState::SumInt(_) => AggState::SumInt(match next() {
            Value::Int(i) => Some(i),
            _ => None,
        }),
        AggState::SumFloat(_) => AggState::SumFloat(match next() {
            Value::Float(f) => Some(f),
            _ => None,
        }),
        AggState::Min(_) => AggState::Min(next()),
        AggState::Max(_) => AggState::Max(next()),
        AggState::Mean { .. } => {
            let sum = match next() {
                Value::Float(f) => f,
                _ => 0.0,
            };
            let n = match next() {
                Value::Int(i) => i,
                _ => 0,
            };
            AggState::Mean { sum, n }
        }
    }
}

/// 中間ファイルの列の種類（キーの列、続いて集計の途中の状態の列）
fn run_kinds(key_kinds: &[Kind], spec: &GroupSpec) -> Vec<Kind> {
    key_kinds.iter().cloned().chain(spec.aggs.iter().flat_map(|a| state_kinds(a.func, &a.kind))).collect()
}

/// 中間ファイルを書く（キーの順に並んだグループを受け取る）
struct RunWriter {
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    writer: FileWriter<BufWriter<File>>,
    in_batch: usize,
    values: Vec<Value>,
}

impl RunWriter {
    fn create(path: &PathBuf, key_kinds: &[Kind], spec: &GroupSpec) -> Result<Self> {
        let kinds = run_kinds(key_kinds, spec);
        let schema: SchemaRef = Arc::new(Schema::new(
            kinds.iter().enumerate().map(|(i, k)| Field::new(format!("c{i}"), k.canonical_type(), true)).collect::<Vec<_>>(),
        ));
        let builders = kinds.iter().enumerate().map(|(i, k)| ColumnBuilder::new(&format!("c{i}"), k, k.canonical_type())).collect();
        let file = File::create(path).map_err(|e| spill_error(path, e))?;
        let writer = FileWriter::try_new(BufWriter::new(file), &schema)?;
        Ok(RunWriter { schema, builders, writer, in_batch: 0, values: Vec::new() })
    }

    fn push(&mut self, key: &[Value], states: &[AggState]) -> Result<()> {
        self.values.clear();
        self.values.extend_from_slice(key);
        for s in states {
            encode_state(s, &mut self.values);
        }
        for (b, v) in self.builders.iter_mut().zip(&self.values) {
            b.append(v)?;
        }
        self.in_batch += 1;
        if self.in_batch == BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let columns = self.builders.iter_mut().map(ColumnBuilder::finish).collect::<Result<Vec<_>>>()?;
        self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        self.in_batch = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if self.in_batch > 0 {
            self.flush()?;
        }
        self.writer.finish()?;
        Ok(())
    }
}

fn spill_error(path: &std::path::Path, e: std::io::Error) -> DataFusionError {
    DataFusionError::Execution(format!("GROUPBY の中間ファイル {} を作れません: {e}", path.display()))
}

/// 中間ファイルを1行（グループ）ずつ読む
struct RunReader {
    reader: FileReader<BufReader<File>>,
    kinds: Vec<Kind>,
    columns: Vec<ColumnReader>,
    row: usize,
    rows: usize,
}

impl RunReader {
    fn open(path: &PathBuf, kinds: Vec<Kind>) -> Result<Self> {
        let file = File::open(path).map_err(|e| spill_error(path, e))?;
        let reader = FileReader::try_new(BufReader::new(file), None)?;
        Ok(RunReader { reader, kinds, columns: Vec::new(), row: 0, rows: 0 })
    }

    /// 次のグループ（キーと途中の状態）
    fn next(&mut self, n_keys: usize, spec: &GroupSpec) -> Result<Option<(Vec<Value>, Vec<AggState>)>> {
        while self.row == self.rows {
            let Some(batch) = self.reader.next() else { return Ok(None) };
            let batch = batch?;
            self.columns = batch.columns().iter().zip(&self.kinds).map(|(a, k)| ColumnReader::new(a, k)).collect::<Result<_>>()?;
            self.row = 0;
            self.rows = batch.num_rows();
        }
        let row = self.row;
        self.row += 1;
        let mut values = self.columns.iter().map(|c| c.value(row)).collect::<Result<Vec<_>>>()?.into_iter();
        let key: Vec<Value> = values.by_ref().take(n_keys).collect();
        let states = spec.aggs.iter().map(|a| decode_state(a.func, &a.kind, &mut values)).collect();
        Ok(Some((key, states)))
    }
}

/// マージの順番待ちの1件（いちばん小さいキーが先に出るよう、順序を逆にする）
struct HeapItem {
    key: Vec<Value>,
    states: Vec<AggState>,
    source: usize,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> Ordering {
        merge_order(&other.key, &self.key).then_with(|| other.source.cmp(&self.source))
    }
}

/// 中間ファイルをキーの順にマージし、同じキーの途中の状態を合わせて1つずつ返す
struct Merger<'a> {
    readers: Vec<RunReader>,
    heap: BinaryHeap<HeapItem>,
    spec: &'a GroupSpec,
    n_keys: usize,
}

impl<'a> Merger<'a> {
    fn open(runs: &[PathBuf], table: &'a AggTable) -> Result<Self> {
        let kinds = run_kinds(&table.key_kinds, &table.spec);
        let n_keys = table.key_kinds.len();
        let mut m = Merger { readers: Vec::new(), heap: BinaryHeap::new(), spec: &table.spec, n_keys };
        for (i, path) in runs.iter().enumerate() {
            m.readers.push(RunReader::open(path, kinds.clone())?);
            m.refill(i)?;
        }
        Ok(m)
    }

    fn refill(&mut self, source: usize) -> Result<()> {
        if let Some((key, states)) = self.readers[source].next(self.n_keys, self.spec)? {
            self.heap.push(HeapItem { key, states, source });
        }
        Ok(())
    }

    fn next(&mut self) -> Result<Option<(Vec<Value>, Vec<AggState>)>> {
        let Some(first) = self.heap.pop() else { return Ok(None) };
        self.refill(first.source)?;
        let (key, mut states) = (first.key, first.states);
        while self.heap.peek().is_some_and(|top| merge_order(&top.key, &key) == Ordering::Equal) {
            let same = self.heap.pop().expect("直前に確かめた");
            self.refill(same.source)?;
            for (m, o) in states.iter_mut().zip(same.states) {
                m.merge(o)?;
            }
        }
        Ok(Some((key, states)))
    }
}

/// 中間ファイルが多ければ、MAX_MERGE_FILES 個ずつマージして減らす（何段かに分けてマージする）
fn reduce_runs(mut runs: Vec<PathBuf>, table: &AggTable) -> Result<Vec<PathBuf>> {
    while runs.len() > MAX_MERGE_FILES {
        let mut next = Vec::new();
        for chunk in runs.chunks(MAX_MERGE_FILES) {
            if chunk.len() == 1 {
                next.push(chunk[0].clone());
                continue;
            }
            let path = table.spill_path();
            let mut w = RunWriter::create(&path, &table.key_kinds, &table.spec)?;
            let mut merger = Merger::open(chunk, table)?;
            while let Some((key, states)) = merger.next()? {
                w.push(&key, &states)?;
            }
            w.finish()?;
            drop(merger);
            remove_runs(chunk);
            next.push(path);
        }
        runs = next;
    }
    Ok(runs)
}

/// 使い終わった中間ファイルを消す（消せなくても、work フォルダは終了時に消える）
fn remove_runs(runs: &[PathBuf]) {
    for r in runs {
        let _ = std::fs::remove_file(r);
    }
}

/// キーを左の列から順に比較する（NULL は最後。リファレンス 5章）
fn compare_keys(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b) {
        // 比較できない組み合わせ（NaN など）は同じとみなす
        match compare_nulls_last(x, y).unwrap_or(Ordering::Equal) {
            Ordering::Equal => continue,
            other => return other,
        }
    }
    Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::SmallStr;

    fn i(v: i64) -> Value {
        Value::Int(v)
    }

    /// 同じキーを1つにまとめ、キーの順に並べる。複数列・NULL・文字列・0.0 と -0.0 も
    #[test]
    fn グループの表() {
        let keys = [
            vec![i(2), Value::Str("い".into())],
            vec![Value::Null, Value::Null],
            vec![i(1), Value::Null],
            vec![i(1), Value::Str("とても長いので値の外に置く文字列".into())],
            vec![Value::Float(0.0), i(0)],
            vec![Value::Float(-0.0), i(0)],
        ];
        // 3 回ずつ加えた表を2つ作り、合わせる
        let table = || {
            let mut g = Groups::new(2, 1);
            for n in 0..18 {
                let (row, new) = g.row_of(keys[n % 6].iter(), || [AggState::SumInt(None)]);
                assert_eq!((row, new), (n % 6, n < 6));
                g.states.row_mut(row)[0].add(&i(1)).unwrap();
            }
            g
        };
        let (mut all, other) = (table(), table());
        all.absorb(other.keys, other.states).unwrap();
        assert_eq!(all.len(), 6);
        assert!((0..6).all(|r| all.find(&keys[r]) == Some(r) && all.states.row(r)[0].result() == i(6)));
        assert_eq!(all.find(&[i(9), i(9)]), None);
        assert_eq!(all.sorted(false).iter().map(|r| r.1).collect::<Vec<_>>(), [4, 5, 3, 2, 0, 1]);
        // 中間ファイルの並びは、0.0 と -0.0 も決まった順にする
        let order = all.sorted(true);
        assert!(order.windows(2).all(|w| merge_order(&keys[w[0].1 as usize], &keys[w[1].1 as usize]) == Ordering::Less));
    }

    #[test]
    fn 集計は_null_を無視する() {
        let mut sum = AggState::new(AggFunc::Sum, &Kind::Int);
        let mut mean = AggState::new(AggFunc::Mean, &Kind::Int);
        let mut min = AggState::new(AggFunc::Min, &Kind::Int);
        for v in [i(3), Value::Null, i(1), i(2)] {
            for s in [&mut sum, &mut mean, &mut min] {
                s.add(&v).unwrap();
            }
        }
        assert_eq!(sum.result(), i(6));
        assert_eq!(mean.result(), Value::Float(2.0));
        assert_eq!(min.result(), i(1));
    }

    #[test]
    fn すべて_null_なら結果は_null() {
        for func in [AggFunc::Sum, AggFunc::Min, AggFunc::Max, AggFunc::Mean] {
            let mut s = AggState::new(func, &Kind::Float);
            s.add(&Value::Null).unwrap();
            assert_eq!(s.result(), Value::Null, "{func:?}");
        }
    }

    #[test]
    fn 文字列の_min_max() {
        let s = |v: &str| Value::Str(SmallStr::from(v));
        let (mut min, mut max) = (AggState::new(AggFunc::Min, &Kind::Str), AggState::new(AggFunc::Max, &Kind::Str));
        for v in [s("b"), s("a"), Value::Null, s("c")] {
            min.add(&v).unwrap();
            max.add(&v).unwrap();
        }
        assert_eq!(min.result(), s("a"));
        assert_eq!(max.result(), s("c"));
    }

    #[test]
    fn 整数の合計の桁あふれはエラー() {
        let mut s = AggState::new(AggFunc::Sum, &Kind::Int);
        s.add(&i(i64::MAX)).unwrap();
        assert!(s.add(&i(1)).is_err());
    }

    #[test]
    fn キーの並びは_null_が最後() {
        let mut keys = vec![vec![i(2), i(1)], vec![Value::Null, i(9)], vec![i(1), i(5)], vec![i(2), Value::Null]];
        keys.sort_by(|a, b| compare_keys(a, b));
        assert_eq!(keys, vec![vec![i(1), i(5)], vec![i(2), i(1)], vec![i(2), Value::Null], vec![Value::Null, i(9)]]);
    }
}
