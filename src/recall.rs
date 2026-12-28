//! RECALL の表（spec §3.8・§6 の M-6・M-7）。
//!
//! キー → keep= の値。毎行、文の位置で引き（get）、行の終わりに書き戻す（put）。
//! - 持ち方（M-6）: キーの索引（キー → 行の番号）と、値を1本の並びに持つ。書き戻すときはその場で上書きする。
//! - ディスクへ逃がす（M-7。LSM 木）: 見積もりが予算を超えたら、表をキーの順に並べてファイル（256 行の塊と先頭のキー）に
//!   書き出し、表を空にして続ける。引くときは「メモリの表 → 新しいファイル → 古いファイル」の順に探し、最初に見つかった値が
//!   最後に書いた値。ファイルが MAX_RUNS 個になったら、まとめて1つにする（同じキーは新しい値だけを残す）。
//!   ファイルごとのブルームフィルタ（DiskTable が持つ）で、入っていないキーはディスクを読まずに飛ばす。

use std::borrow::Cow;
use std::cmp::Ordering;
use std::path::PathBuf;

use datafusion::error::Result;

use crate::group::{merge_order, SpillConfig};
use crate::inspect::Visit;
use crate::lookup::{disk_path, heap_bytes, key_bytes, remove_files, Bloom, DiskTable, KeyIndex, ReadCache, RowStore, BLOCK_ROWS};
use crate::rowfile::{RowFileReader, RowFileWriter};
use crate::value::{Kind, Value};

/// ファイルがこの数になったら、まとめて1つにする
const MAX_RUNS: usize = 8;

/// ディスクに書き出した表1つ
struct Run {
    table: DiskTable,
    cache: ReadCache,
}

/// RECALL 1つ分の表（ワーカーごと）
pub struct RecallTable {
    line: usize,
    /// ファイルの列の種類（キー、続いて keep=）
    kinds: Vec<Kind>,
    n_keys: usize,
    n_vars: usize,
    index: KeyIndex,
    values: RowStore,
    /// メモリの表のおおよそのバイト数
    bytes: usize,
    /// 統計: bytes のいちばん大きかった値
    pub peak: usize,
    spill: SpillConfig,
    /// ディスクに書き出した表（古い順）
    runs: Vec<Run>,
    /// 統計: キーの数（どこにも無かったキーを数える）
    pub keys: usize,
    /// 統計: ディスクに書き出した回数
    pub spills: usize,
    /// 統計: キーの数（u32 の番号に収まらない。42 億件）で書き出したことがあるか
    pub spilled_by_count: bool,
    /// 進み具合に、前に知らせた (メモリにあるキーの数, バイト数)
    told: (usize, usize),
}

impl RecallTable {
    pub fn new(line: usize, key_kinds: Vec<Kind>, var_kinds: Vec<Kind>, spill: SpillConfig) -> Self {
        let (n_keys, n_vars) = (key_kinds.len(), var_kinds.len());
        RecallTable {
            line,
            kinds: key_kinds.into_iter().chain(var_kinds).collect(),
            n_keys,
            n_vars,
            index: KeyIndex::new(n_keys),
            values: RowStore::new(n_vars),
            bytes: 0,
            peak: 0,
            spill,
            runs: Vec::new(),
            keys: 0,
            spills: 0,
            spilled_by_count: false,
            told: (0, 0),
        }
    }

    /// 進み具合に知らせる分: 前に呼んだときからの (メモリにあるキーの数の変化, バイト数の変化, ディスクに書き出したことがあるか)
    pub fn changed(&mut self) -> (i64, i64, bool) {
        let now = (self.index.len(), self.bytes);
        let before = std::mem::replace(&mut self.told, now);
        (now.0 as i64 - before.0 as i64, now.1 as i64 - before.1 as i64, self.spills > 0)
    }

    /// キーで引く（メモリの表 → 新しいファイル → 古いファイル）。どこにも無ければ None（キーの数に数える）
    pub fn get(&mut self, key: &[Value]) -> Result<Option<Cow<'_, [Value]>>> {
        if let Some(i) = self.index.get(key) {
            return Ok(Some(Cow::Borrowed(self.values.row(i as usize))));
        }
        for run in self.runs.iter_mut().rev() {
            // 入っていないキーは、ブルームフィルタでディスクを読まずに飛ばす（DiskTable::rows）
            if let Some(row) = run.table.rows(key, &mut run.cache)?.into_iter().next() {
                return Ok(Some(Cow::Owned(row)));
            }
        }
        // RECALL を実行した行は必ず行の終わりに書き戻すので、ここで新しいキーとして数える
        self.keys += 1;
        Ok(None)
    }

    /// キーで引く（デバッガで中身を見るため。統計は変えない）
    pub(crate) fn peek(&mut self, key: &[Value]) -> Result<Option<Vec<Value>>> {
        let keys = self.keys;
        let row = self.get(key)?.map(Cow::into_owned);
        self.keys = keys;
        Ok(row)
    }

    /// メモリの表のキーと値をたどる（デバッガで中身を見るため）
    pub(crate) fn scan(&self, visit: Visit<'_>) -> Result<()> {
        self.index.scan(|k, i| visit(k, &mut || vec![self.values.row(i as usize).to_vec()]))
    }

    /// 行の終わりに、キーに値を書き戻す（メモリの表に。予算を超えたらディスクへ書き出す）
    pub fn put(&mut self, key: Vec<Value>, values: Vec<Value>) -> Result<()> {
        let added_heap = heap_bytes(&values);
        match self.index.get(&key) {
            Some(i) => {
                let row = self.values.row_mut(i as usize);
                let old_heap = heap_bytes(row);
                for (slot, v) in row.iter_mut().zip(values) {
                    *slot = v;
                }
                self.bytes = (self.bytes + added_heap).saturating_sub(old_heap);
            }
            None => {
                self.bytes += key_bytes(&key) + std::mem::size_of_val(&values[..]) + added_heap;
                let next = self.index.len() as u32;
                self.index.get_or_insert(key, next);
                self.values.push(values);
            }
        }
        self.peak = self.peak.max(self.bytes);
        if self.index.len() >= self.spill.max_keys {
            // キーの番号（u32）に収まらなくなる前に書き出す（spec §6）
            self.spilled_by_count = true;
            self.flush()?;
        } else if self.bytes > self.spill.budget {
            self.flush()?;
        }
        Ok(())
    }

    /// メモリの表をキーの順に並べてファイルに書き出し、表を空にする
    fn flush(&mut self) -> Result<()> {
        let index = std::mem::replace(&mut self.index, KeyIndex::new(self.n_keys));
        let values = std::mem::replace(&mut self.values, RowStore::new(self.n_vars));
        self.bytes = 0;
        let mut entries = index.into_entries();
        if entries.is_empty() {
            return Ok(());
        }
        entries.sort_by(|(a, _), (b, _)| merge_order(a, b));
        let path = disk_path(&self.spill, "recall", self.line);
        let mut w = RowFileWriter::create(&path, &self.kinds, BLOCK_ROWS, Some(self.n_keys))?;
        let mut hashes = Vec::with_capacity(entries.len());
        let mut row = Vec::with_capacity(self.kinds.len());
        for (key, i) in entries {
            hashes.push(Bloom::hash(&key));
            row.clear();
            row.extend(key);
            row.extend_from_slice(values.row(i as usize));
            w.push(&row)?;
        }
        let firsts = w.finish()?;
        self.runs.push(Run { table: self.disk_table(path, firsts, &hashes), cache: ReadCache::default() });
        self.spills += 1;
        if self.runs.len() >= MAX_RUNS {
            self.compact()?;
        }
        Ok(())
    }

    fn disk_table(&self, path: PathBuf, firsts: Vec<Vec<Value>>, hashes: &[u64]) -> DiskTable {
        DiskTable { path, kinds: self.kinds.clone(), n_keys: self.n_keys, firsts, bloom: Bloom::from_hashes(hashes) }
    }

    /// ディスクの表をまとめて1つにする（同じキーは新しい表の値だけを残す）
    fn compact(&mut self) -> Result<()> {
        let runs = std::mem::take(&mut self.runs);
        let paths: Vec<PathBuf> = runs.iter().map(|r| r.table.path.clone()).collect();
        let n_keys = self.n_keys;
        let mut readers = paths.iter().map(|p| RowFileReader::open(p, self.kinds.clone())).collect::<Result<Vec<_>>>()?;
        let mut heads: Vec<Option<Vec<Value>>> = readers.iter_mut().map(|r| r.next_row()).collect::<Result<_>>()?;
        let path = disk_path(&self.spill, "recall", self.line);
        let mut w = RowFileWriter::create(&path, &self.kinds, BLOCK_ROWS, Some(n_keys))?;
        let mut hashes: Vec<u64> = Vec::new();
        loop {
            // いちばん小さいキー。同じキーが複数の表にあれば、新しい表（番号の大きい方）を選ぶ
            let mut best: Option<usize> = None;
            for (i, h) in heads.iter().enumerate() {
                let Some(row) = h else { continue };
                best = match best {
                    None => Some(i),
                    Some(b) => {
                        let cur = heads[b].as_ref().expect("選んだ表には行がある");
                        match merge_order(&row[..n_keys], &cur[..n_keys]) {
                            Ordering::Less | Ordering::Equal => Some(i),
                            Ordering::Greater => Some(b),
                        }
                    }
                };
            }
            let Some(b) = best else { break };
            let row = heads[b].take().expect("選んだ表には行がある");
            // 同じキーの古い表の行を読み飛ばす
            for i in 0..heads.len() {
                if heads[i].as_ref().is_some_and(|h| h[..n_keys] == row[..n_keys]) {
                    heads[i] = readers[i].next_row()?;
                }
            }
            heads[b] = readers[b].next_row()?;
            hashes.push(Bloom::hash(&row[..n_keys]));
            w.push(&row)?;
        }
        let firsts = w.finish()?;
        drop(readers);
        remove_files(&paths);
        self.runs.push(Run { table: self.disk_table(path, firsts, &hashes), cache: ReadCache::default() });
        Ok(())
    }

    /// すべてのキー（メモリの表とディスクの表。同じキーが2回出ることもある）を f に渡す（conflict= の確かめ用）。
    /// メモリの表は空になる
    pub fn for_each_key(&mut self, mut f: impl FnMut(&[Value]) -> Result<()>) -> Result<()> {
        for run in &self.runs {
            let mut r = RowFileReader::open(&run.table.path, self.kinds.clone())?;
            while let Some(row) = r.next_row()? {
                f(&row[..self.n_keys])?;
            }
        }
        let index = std::mem::replace(&mut self.index, KeyIndex::new(self.n_keys));
        self.values = RowStore::new(self.n_vars);
        for (key, _) in index.into_entries() {
            f(&key)?;
        }
        Ok(())
    }

    /// conflict= の確かめ用に、キーを（利用者のキー, 領域）の順に並べたものを作る。
    /// キーの先頭は _PARALLEL_ID_（領域の番号）。メモリに収まらなければ中間ファイルに書く（spec §6）
    pub fn conflict_keys(&mut self) -> Result<ConflictKeys> {
        let n_user = self.n_keys - 1;
        let kinds: Vec<Kind> = self.kinds[1..self.n_keys].iter().cloned().chain([Kind::Int]).collect();
        let mut keys = ConflictKeys { n_user, kinds, rows: Vec::new(), files: Vec::new(), line: self.line };
        let spill = self.spill.clone();
        let mut bytes = 0usize;
        self.for_each_key(|key| {
            let Value::Int(region) = key[0] else { return Ok(()) };
            let row: Vec<Value> = key[1..].iter().cloned().chain([Value::Int(region)]).collect();
            bytes += key_bytes(&row);
            keys.rows.push(row);
            if bytes > spill.budget {
                keys.write_run(&spill)?;
                bytes = 0;
            }
            Ok(())
        })?;
        keys.rows.sort_by(|a, b| conflict_order(a, b, n_user));
        Ok(keys)
    }
}

/// conflict= の確かめ用のキー（利用者のキー, 領域の番号）。rows は並べ済み、files は並べ済みの中間ファイル
pub struct ConflictKeys {
    n_user: usize,
    kinds: Vec<Kind>,
    rows: Vec<Vec<Value>>,
    files: Vec<PathBuf>,
    line: usize,
}

/// （利用者のキー, 領域の番号）の順
fn conflict_order(a: &[Value], b: &[Value], n_user: usize) -> Ordering {
    merge_order(&a[..n_user], &b[..n_user]).then_with(|| region_of(a).cmp(&region_of(b)))
}

fn region_of(row: &[Value]) -> i64 {
    match row.last() {
        Some(Value::Int(r)) => *r,
        _ => 0,
    }
}

/// マージするときに一度に開くファイルの数の上限
const MAX_MERGE_FILES: usize = 64;

impl ConflictKeys {
    /// たまった行を並べて中間ファイルに書く
    fn write_run(&mut self, spill: &SpillConfig) -> Result<()> {
        self.rows.sort_by(|a, b| conflict_order(a, b, self.n_user));
        let path = disk_path(spill, "conflict", self.line);
        let mut w = RowFileWriter::create(&path, &self.kinds, 8192, None)?;
        for row in self.rows.drain(..) {
            w.push(&row)?;
        }
        w.finish()?;
        self.files.push(path);
        Ok(())
    }

    /// 中間ファイルに書いたか（統計用）
    pub fn spilled(&self) -> bool {
        !self.files.is_empty()
    }
}

/// マージの読み手（メモリの行か、中間ファイル）
enum MergeSource {
    Memory(std::vec::IntoIter<Vec<Value>>),
    File(Box<RowFileReader>),
}

impl MergeSource {
    fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        match self {
            MergeSource::Memory(it) => Ok(it.next()),
            MergeSource::File(r) => r.next_row(),
        }
    }
}

struct MergeItem {
    row: Vec<Value>,
    source: usize,
    n_user: usize,
}

impl PartialEq for MergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for MergeItem {}
impl PartialOrd for MergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MergeItem {
    // BinaryHeap は大きい方から出すので、逆にする
    fn cmp(&self, other: &Self) -> Ordering {
        conflict_order(&other.row, &self.row, self.n_user).then_with(|| other.source.cmp(&self.source))
    }
}

/// 並べた読み手をマージして、（利用者のキー, 領域の番号）の順に f に渡す
fn merge_sources(mut sources: Vec<MergeSource>, n_user: usize, mut f: impl FnMut(Vec<Value>) -> Result<()>) -> Result<()> {
    let mut heap = std::collections::BinaryHeap::new();
    for (i, s) in sources.iter_mut().enumerate() {
        if let Some(row) = s.next_row()? {
            heap.push(MergeItem { row, source: i, n_user });
        }
    }
    while let Some(item) = heap.pop() {
        if let Some(row) = sources[item.source].next_row()? {
            heap.push(MergeItem { row, source: item.source, n_user });
        }
        f(item.row)?;
    }
    Ok(())
}

/// 同じ利用者のキーが2つ以上の領域に出てきたもの（conflict= の確かめの結果）
pub struct Conflicts {
    /// そのようなキーの数
    pub count: usize,
    /// 例: 領域の番号の組がいちばん小さいもの（同じなら、表示の文字列が小さいもの）。（領域 a, 領域 b, 利用者のキー）
    pub example: Option<(i64, i64, Vec<Value>)>,
}

/// ワーカーごとのキーを合わせて、同じ利用者のキーが2つ以上の領域に出てきたものを調べる。
/// show はキーの表示（例を選ぶときの比べ方に使う）
pub fn find_conflicts(lists: Vec<ConflictKeys>, spill: &SpillConfig, show: impl Fn(&[Value]) -> String) -> Result<Conflicts> {
    let mut result = Conflicts { count: 0, example: None };
    let Some(first) = lists.first() else { return Ok(result) };
    let (n_user, kinds, line) = (first.n_user, first.kinds.clone(), first.line);
    let mut memory = Vec::new();
    let mut files = Vec::new();
    for l in lists {
        if !l.rows.is_empty() {
            memory.push(l.rows);
        }
        files.extend(l.files);
    }
    // 中間ファイルが多ければ、何段かに分けてまとめる
    while files.len() + memory.len() > MAX_MERGE_FILES {
        let group: Vec<PathBuf> = files.drain(..MAX_MERGE_FILES.min(files.len())).collect();
        if group.len() < 2 {
            // ファイルが少なくメモリの塊が多いときは、メモリの塊を1つにまとめる
            let mut all: Vec<Vec<Value>> = memory.drain(..).flatten().collect();
            all.sort_by(|a, b| conflict_order(a, b, n_user));
            memory.push(all);
            files.extend(group);
            break;
        }
        let path = disk_path(spill, "conflict", line);
        let mut w = RowFileWriter::create(&path, &kinds, 8192, None)?;
        let sources = group.iter().map(|p| RowFileReader::open(p, kinds.clone()).map(|r| MergeSource::File(Box::new(r)))).collect::<Result<Vec<_>>>()?;
        merge_sources(sources, n_user, |row| w.push(&row))?;
        w.finish()?;
        remove_files(&group);
        files.push(path);
    }
    let mut sources: Vec<MergeSource> = memory.into_iter().map(|rows| MergeSource::Memory(rows.into_iter())).collect();
    for p in &files {
        sources.push(MergeSource::File(Box::new(RowFileReader::open(p, kinds.clone())?)));
    }
    // 今のキーと、出てきた領域のうち番号の小さい2つ
    let mut current: Option<(Vec<Value>, i64, Option<i64>)> = None;
    let finish = |cur: (Vec<Value>, i64, Option<i64>), result: &mut Conflicts| {
        let (key, a, b) = cur;
        let Some(b) = b else { return };
        result.count += 1;
        let better = match &result.example {
            None => true,
            Some((ea, eb, ek)) => match (a, b).cmp(&(*ea, *eb)) {
                Ordering::Less => true,
                Ordering::Equal => show(&key) < show(ek),
                Ordering::Greater => false,
            },
        };
        if better {
            result.example = Some((a, b, key));
        }
    };
    merge_sources(sources, n_user, |row| {
        let region = region_of(&row);
        match &mut current {
            Some((key, a, b)) if merge_order(key, &row[..n_user]) == Ordering::Equal => {
                if region != *a && b.is_none() {
                    *b = Some(region);
                }
            }
            _ => {
                if let Some(cur) = current.take() {
                    finish(cur, &mut result);
                }
                let mut row = row;
                row.pop();
                current = Some((row, region, None));
            }
        }
        Ok(())
    })?;
    if let Some(cur) = current.take() {
        finish(cur, &mut result);
    }
    remove_files(&files);
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::WorkDir;

    fn i(v: i64) -> Value {
        Value::Int(v)
    }

    #[test]
    fn ブルームフィルタは入れたキーを必ず見つける() {
        let hashes: Vec<u64> = (0..1000).map(|k| Bloom::hash(&[i(k)])).collect();
        let b = Bloom::from_hashes(&hashes);
        assert!((0..1000).all(|k| b.may_contain(&[i(k)])));
        // 入れていないキーを誤って「入っているかも」と言う割合は小さい
        let false_hits = (1000..11000).filter(|&k| b.may_contain(&[i(k)])).count();
        assert!(false_hits < 300, "{false_hits}");
    }

    /// 予算を小さくしてディスクへ逃がし、まとめも起こしても、引いた値とキーの数は、メモリだけの表と同じ
    #[test]
    fn ディスクへ逃がしても最後に書いた値を引く() {
        let dir = WorkDir::create(None).unwrap();
        let mk = |budget: usize| {
            RecallTable::new(1, vec![Kind::Int], vec![Kind::Int, Kind::Str], SpillConfig { dir: dir.path().to_path_buf(), budget, max_keys: crate::group::MAX_TABLE_KEYS })
        };
        let (mut mem, mut disk) = (mk(usize::MAX), mk(2000));
        // キーを行きつ戻りつさせながら、引いて1を足して書き戻す
        for step in 0..5000i64 {
            let key = vec![i((step * 37) % 701)];
            let a = mem.get(&key).unwrap().map(|c| c.into_owned());
            let b = disk.get(&key).unwrap().map(|c| c.into_owned());
            assert_eq!(a, b, "step {step}");
            let n = match &a {
                Some(v) => match v[0] {
                    Value::Int(n) => n + 1,
                    _ => unreachable!(),
                },
                None => 1,
            };
            let row = vec![i(n), Value::Str(format!("とても長い文字列の値_{step}").as_str().into())];
            mem.put(key.clone(), row.clone()).unwrap();
            disk.put(key, row).unwrap();
        }
        assert_eq!(mem.keys, 701);
        assert_eq!(disk.keys, 701);
        assert_eq!(mem.spills, 0);
        assert!(disk.spills > MAX_RUNS, "{}", disk.spills);
        assert!(disk.runs.len() < MAX_RUNS);
        // 全部のキー（重なりを除く）
        let mut seen = std::collections::HashSet::new();
        disk.for_each_key(|k| {
            seen.insert(k.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(seen.len(), 701);
    }

    /// conflict= の確かめ: 並べ替えて調べた結果（数と例）は、全部をメモリの表に入れて調べた結果と同じ。
    /// 予算を小さくして中間ファイルを 64 個より多くしても同じ
    #[test]
    fn conflict_の確かめは並べ替えても同じ() {
        let dir = WorkDir::create(None).unwrap();
        for budget in [usize::MAX, 600] {
            let spill = SpillConfig { dir: dir.path().to_path_buf(), budget, max_keys: crate::group::MAX_TABLE_KEYS };
            // ワーカー 3 つ。領域 r のキー k は (r * 13 + k * 7) % 5 != 0 のときだけ出てくる
            let mut lists = Vec::new();
            let mut brute: std::collections::HashMap<i64, Vec<i64>> = std::collections::HashMap::new();
            for w in 0..3i64 {
                let mut t = RecallTable::new(1, vec![Kind::Int, Kind::Int], vec![Kind::Int], spill.clone());
                for r in [w + 1, w + 4] {
                    for k in 0..400i64 {
                        if (r * 13 + k * 7) % 5 != 0 {
                            t.get(&[i(r), i(k)]).unwrap();
                            t.put(vec![i(r), i(k)], vec![i(1)]).unwrap();
                            brute.entry(k).or_default().push(r);
                        }
                    }
                }
                let keys = t.conflict_keys().unwrap();
                assert_eq!(keys.spilled(), budget != usize::MAX);
                lists.push(keys);
            }
            let files: usize = lists.iter().map(|l| l.files.len()).sum();
            if budget != usize::MAX {
                assert!(files > MAX_MERGE_FILES, "{files}");
            }
            let show = |k: &[Value]| format!("k = {:?}", k);
            let found = find_conflicts(lists, &spill, show).unwrap();
            // 前のやり方: キー → 領域のうち小さい2つ
            let mut hits: Vec<(i64, i64, i64)> = brute
                .iter()
                .filter_map(|(k, rs)| {
                    let mut rs = rs.clone();
                    rs.sort();
                    rs.dedup();
                    (rs.len() >= 2).then(|| (rs[0], rs[1], *k))
                })
                .collect();
            hits.sort_by(|x, y| (x.0, x.1).cmp(&(y.0, y.1)).then_with(|| show(&[i(x.2)]).cmp(&show(&[i(y.2)]))));
            assert_eq!(found.count, hits.len(), "{budget}");
            let (a, b, k) = hits[0];
            assert_eq!(found.example, Some((a, b, vec![i(k)])), "{budget}");
        }
    }
}
