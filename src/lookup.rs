//! LOOKUP・内側 FOREACH のハッシュテーブル（Rust 自前実装、spec §6）。
//!
//! 参照データから key= / keep= / sort= / where= の列だけを読み、where= を満たす行で表を作る。
//! - LOOKUP: キー → 1件。同じキーが再び現れたら sort= で比較し、順序上より先頭側のときだけ置き換える（リファレンス 2章）。
//! - 内側 FOREACH: キー → 該当する全レコード（sort= の順。同値は読み込み順）。
//!
//! 持ち方（spec §6 の M-3）: 1件ごとに Vec を作らず、keep= の値は1本の配列に行の順に並べ（1行 = keep= の列の数）、
//! 索引には「キー → 行の番号（u32）」だけを持つ。キーが1列なら、キーの値をそのまま索引に入れる。
//! sort= の値などの作る途中にだけ要るものは、作り終わったら捨てる。
//! ディスクの索引（spec §6 の M-4）: 表を作る途中で見積もりが予算を超えたら、メモリの表を捨て、参照データを初めから
//! 読み直して、並べ替えたファイル（work フォルダ）に置く。メモリには塊（1024 行）ごとの先頭のキーだけを持ち、
//! 引くときはその塊を読む（最近読んだ塊はワーカーごとに覚えておく）。結果と統計はメモリの表と同じで、遅くなるだけ。
//! PDV への反映（ヒット/ミスヒット）は実行側（exec）で行う。

use std::borrow::Cow;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

/// ハッシュテーブル。ハッシュ関数は高速な foldhash を使う（標準の SipHash は悪意ある入力への耐性を
/// 重視した分だけ遅い。ETL の参照データでは耐性は不要）
type FastMap<K, V> = HashMap<K, V, foldhash::fast::RandomState>;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::DataFrame;
use futures::StreamExt;

use crate::compile::{compile_where, expr_vars};
use crate::expr::truthy;
use crate::group::{merge_order, SpillConfig};
use crate::inspect::Visit;
use crate::rowfile::{RowFileReader, RowFileWriter};
use crate::parser::{Lookup, OrderKey};
use crate::pushdown::{split_where, SplitWhere};
use crate::value::{compare_non_null, ColumnReader, Kind, SmallStr, Value};

/// 同点の印が無いこと（tie_seq の値）
const NO_TIE: u32 = u32::MAX;

/// キー → 番号 の索引。キーが1列なら値をそのまま、複数列なら並びを持つ
pub(crate) enum KeyIndex {
    One(FastMap<Value, u32>),
    Many(FastMap<Box<[Value]>, u32>),
}

impl KeyIndex {
    pub(crate) fn new(n_keys: usize) -> Self {
        if n_keys == 1 {
            KeyIndex::One(FastMap::default())
        } else {
            KeyIndex::Many(FastMap::default())
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            KeyIndex::One(m) => m.len(),
            KeyIndex::Many(m) => m.len(),
        }
    }

    pub(crate) fn get(&self, key: &[Value]) -> Option<u32> {
        match self {
            KeyIndex::One(m) => m.get(key.first()?).copied(),
            KeyIndex::Many(m) => m.get(key).copied(),
        }
    }

    /// キーの番号。無ければ next を番号にして入れる（入れたら true）
    pub(crate) fn get_or_insert(&mut self, key: Vec<Value>, next: u32) -> (u32, bool) {
        fn put<K: std::hash::Hash + Eq>(e: Entry<'_, K, u32>, next: u32) -> (u32, bool) {
            match e {
                Entry::Occupied(o) => (*o.get(), false),
                Entry::Vacant(v) => {
                    v.insert(next);
                    (next, true)
                }
            }
        }
        match self {
            KeyIndex::One(m) => put(m.entry(key.into_iter().next().expect("キーは1列")), next),
            KeyIndex::Many(m) => put(m.entry(key.into_boxed_slice()), next),
        }
    }

    /// キーと番号を順に f に渡す（並びは決まらない。false を返したらやめる）
    pub(crate) fn scan(&self, mut f: impl FnMut(&[Value], u32) -> Result<bool>) -> Result<()> {
        match self {
            KeyIndex::One(m) => {
                for (k, i) in m {
                    if !f(std::slice::from_ref(k), *i)? {
                        break;
                    }
                }
            }
            KeyIndex::Many(m) => {
                for (k, i) in m {
                    if !f(k, *i)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// キーと番号をすべて取り出す（並びは決まらない）
    pub(crate) fn into_entries(self) -> Vec<(Vec<Value>, u32)> {
        match self {
            KeyIndex::One(m) => m.into_iter().map(|(k, i)| (vec![k], i)).collect(),
            KeyIndex::Many(m) => m.into_iter().map(|(k, i)| (k.into_vec(), i)).collect(),
        }
    }

    /// 番号が n のキー（パンドラの箱の例に使う。全体をたどるので、めったに呼ばない）
    fn key_of(&self, n: u32) -> Option<Vec<Value>> {
        match self {
            KeyIndex::One(m) => m.iter().find(|(_, i)| **i == n).map(|(k, _)| vec![k.clone()]),
            KeyIndex::Many(m) => m.iter().find(|(_, i)| **i == n).map(|(k, _)| k.to_vec()),
        }
    }
}

/// 1つの塊に入れる行数（値の配列を倍々に伸ばすと、伸ばすたびに古い配列と新しい配列が一時的に両方メモリに載るので、
/// 一定の行数ごとの塊に分けて持つ）
const CHUNK_ROWS: usize = 65536;

/// 行（stride 個ずつの値）を、塊に分けて行の順に並べたもの
pub(crate) struct RowStore<T = Value> {
    stride: usize,
    chunks: Vec<Vec<T>>,
    rows: usize,
}

impl<T> RowStore<T> {
    pub(crate) fn new(stride: usize) -> Self {
        RowStore { stride, chunks: Vec::new(), rows: 0 }
    }

    /// 1行を足す（値は stride 個）
    pub(crate) fn push(&mut self, row: impl IntoIterator<Item = T>) {
        if self.rows.is_multiple_of(CHUNK_ROWS) {
            self.chunks.push(Vec::new());
        }
        self.chunks.last_mut().expect("直前に足した").extend(row);
        self.rows += 1;
    }

    /// 行の数
    pub(crate) fn len(&self) -> usize {
        self.rows
    }

    /// 1行の値の数
    pub(crate) fn stride(&self) -> usize {
        self.stride
    }

    pub(crate) fn row(&self, r: usize) -> &[T] {
        let (c, o) = (r / CHUNK_ROWS, r % CHUNK_ROWS * self.stride);
        match self.chunks.get(c) {
            Some(chunk) => &chunk[o..o + self.stride],
            None => &[],
        }
    }

    pub(crate) fn row_mut(&mut self, r: usize) -> &mut [T] {
        let (c, o) = (r / CHUNK_ROWS, r % CHUNK_ROWS * self.stride);
        match self.chunks.get_mut(c) {
            Some(chunk) => &mut chunk[o..o + self.stride],
            None => &mut [],
        }
    }

    /// 値を行の順に取り出す（読み終わった塊から、メモリを返していく）
    pub(crate) fn into_values(self) -> impl Iterator<Item = T> {
        self.chunks.into_iter().flatten()
    }

    /// 最後の塊の余りを返す
    fn shrink_to_fit(&mut self) {
        if let Some(last) = self.chunks.last_mut() {
            last.shrink_to_fit();
        }
    }
}

impl RowStore<Value> {
    /// 2つの行を入れ替える
    fn swap_rows(&mut self, a: usize, b: usize) {
        for col in 0..self.stride {
            let x = std::mem::replace(&mut self.row_mut(a)[col], Value::Null);
            let y = std::mem::replace(&mut self.row_mut(b)[col], x);
            self.row_mut(a)[col] = y;
        }
    }
}

/// LOOKUP 用の表
pub struct LookupTable {
    store: LookupStore,
    /// キーの件数
    keys: usize,
    /// ディスクの索引にしたとき、その中間ファイルの数（統計）
    pub disk_runs: Option<usize>,
    /// ディスクの索引にした理由が、キー・行の数（42 億件。u32 の番号に収まらない）のとき true。予算のときは false
    pub disk_by_count: bool,
    /// 統計: 読み込んだ行数
    pub rows_read: usize,
    /// 統計: 参照データのファイルから実際に読んだバイト数（読み直したときは合計。分からなければ 0）
    pub bytes_read: u64,
    /// 統計: 表を作るときに使ったメモリの見積もり（ディスクの索引にしたときは、予算を超えたときの量）
    pub memory: usize,
    /// 統計: 同じキーが2回目以降に現れた行数
    pub duplicates: usize,
    /// 統計: そのうち sort= の比較で置き換えた回数
    pub replaced: usize,
    /// sort= で決まらず、最初に読んだ1件を選んだキーの数（spec §1 のパンドラの箱）
    pub ties: usize,
    /// その最初の例（キーの値）
    pub tie_example: Option<Vec<Value>>,
}

impl LookupTable {
    /// キーの件数
    pub fn len(&self) -> usize {
        self.keys
    }

    pub fn is_empty(&self) -> bool {
        self.keys == 0
    }

    /// キーで引き、ヒットすれば keep= の値の並びを返す（ディスクの索引なら cache に塊を覚える）
    pub fn get(&self, key: &[Value], cache: &mut ReadCache) -> Result<Option<Cow<'_, [Value]>>> {
        Ok(match &self.store {
            LookupStore::Memory { index, vars } => index.get(key).map(|i| Cow::Borrowed(vars.row(i as usize))),
            LookupStore::Disk(d) => d.rows(key, cache)?.into_iter().next().map(Cow::Owned),
        })
    }

    /// すべてのキーと行をたどる（デバッガで中身を見るため）
    pub(crate) fn scan(&self, visit: Visit<'_>) -> Result<()> {
        match &self.store {
            LookupStore::Memory { index, vars } => index.scan(|k, i| visit(k, &mut || vec![vars.row(i as usize).to_vec()])),
            LookupStore::Disk(d) => d.scan(visit),
        }
    }
}

/// LOOKUP の表の置き場所
enum LookupStore {
    /// キー → keep= の値の行の番号、keep= の値（行の番号の行）
    Memory { index: KeyIndex, vars: RowStore },
    Disk(DiskTable),
}

/// 新しいレコード（new）が、採用中のレコード（old）より順序上「先頭側」なら true を返す。
///
/// リファレンス 2章 のルール:
/// - 左の列から順に比較し、同値なら次の列へ
/// - NULL は比較されたら必ず負ける（asc / desc どちらでも最後尾）
/// - 両方 NULL は同値扱い
/// - 最後まで同値なら false（置き換えない = 最初に取得できた1件を残す）
pub fn is_better(new: &[Value], old: &[Value], order: &[OrderKey]) -> Result<bool> {
    Ok(order_cmp(new, old, order)? == Ordering::Less)
}

/// sort= に従った2つのレコードの前後関係（Less なら a が先頭側）。リファレンス 2章 のルールに従う。
/// 最後まで同値なら Equal（呼び出し側で読み込み順を保つ）。
pub fn order_cmp(a: &[Value], b: &[Value], order: &[OrderKey]) -> Result<Ordering> {
    for ((x, y), key) in a.iter().zip(b).zip(order) {
        match (x.is_null(), y.is_null()) {
            (true, true) => continue,
            (false, true) => return Ok(Ordering::Less), // NULL は必ず負ける（後ろ）
            (true, false) => return Ok(Ordering::Greater),
            (false, false) => {}
        }
        let ord = compare_non_null(x, y).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "sort= の列「{}」の値を比較できません: {x:?} と {y:?}",
                key.column
            ))
        })?;
        let ord = if key.desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }
    Ok(Ordering::Equal)
}

/// 参照データで読み込む列（key= / keep= / sort= / extra の順、重複を除く）
fn columns(spec: &Lookup, extra: &[String]) -> Vec<String> {
    let mut cols: Vec<String> = Vec::new();
    let all = spec
        .key
        .iter()
        .map(|k| &k.column)
        .chain(&spec.var)
        .chain(spec.order.iter().map(|o| &o.column))
        .chain(extra);
    for c in all {
        if !cols.contains(c) {
            cols.push(c.clone());
        }
    }
    cols
}

/// 参照データから必要な列だけを読み、where= を満たす行ごとに f(キー, sort= の値, keep= の値) を呼ぶ。
/// where= のうち変形できた部分は DataFusion に渡し、残りはエンジン内で評価する（SQL 方式の NULL、リファレンス 2章）。
/// キーに NULL を含む行はどの行ともヒットさせないので、f を呼ばずに読み飛ばす。読み込んだ行数・実際に読んだバイト数・最後まで読んだかを返す。
async fn for_each_record(
    source: DataFrame,
    spec: &Lookup,
    threads: usize,
    mut f: impl FnMut(Vec<Value>, Vec<Value>, Vec<Value>) -> Result<bool>,
) -> Result<(usize, u64, bool)> {
    let split = match &spec.where_ {
        None => SplitWhere::default(),
        Some(w) => split_where(w, source.schema().as_arrow()),
    };
    let source = match split.pushed {
        Some(e) => source.filter(e)?,
        None => source,
    };
    let mut residual_cols = Vec::new();
    if let Some(w) = &split.residual {
        expr_vars(w, &mut residual_cols);
    }

    let cols = columns(spec, &residual_cols);
    let index_of = |name: &str| cols.iter().position(|c| *c == name).unwrap();
    let key_idx: Vec<usize> = spec.key.iter().map(|k| index_of(&k.column)).collect();
    let var_idx: Vec<usize> = spec.var.iter().map(|c| index_of(c)).collect();
    let order_idx: Vec<usize> = spec.order.iter().map(|o| index_of(&o.column)).collect();

    let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
    let df = source.select_columns(&col_refs)?;
    let kinds: Vec<Kind> = df.schema().fields().iter().map(|f| Kind::of(f.data_type())).collect();
    // 残りの条件は読み込んだ1行（cols の並び）に対して評価する
    let where_ = match &split.residual {
        None => None,
        Some(w) => Some(compile_where(w, &cols, &kinds, &spec.dataset)?),
    };
    let convert = Arc::new(Convert { kinds, where_, all_idx: (0..cols.len()).collect(), key_idx, order_idx, var_idx });

    let mut rows_read = 0;
    // 行の順番どおりに読む（sort= が無いときの「最初に読んだ1件」や、内側 FOREACH の回る順がファイルの順になるように）
    let (mut stream, plan) = crate::exec::ordered_stream(df, 1).await?;
    // 値に直す作業は、読んだかたまり（バッチ）ごとに別のスレッドに配り、読んだ順に受け取って f に渡す（spec の案 D-1）。
    // 読む役も別にして、表に入れる作業と重ねる。待ち行列の長さまでしか先に読まない
    type Task = tokio::task::JoinHandle<Result<Converted>>;
    let mut tasks = (threads > 1).then(|| {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Task>>(threads * 2);
        let convert = convert.clone();
        let mut stream = std::mem::replace(&mut stream, futures::stream::empty().boxed());
        tokio::spawn(async move {
            while let Some(batch) = stream.next().await {
                let task = batch.map(|batch| {
                    let convert = convert.clone();
                    tokio::task::spawn_blocking(move || convert.batch(&batch))
                });
                let failed = task.is_err();
                // 受け取る側がやめていたら（予算を超えた・エラー）、読むのをやめる
                if tx.send(task).await.is_err() || failed {
                    break;
                }
            }
        });
        rx
    });
    loop {
        let converted = match &mut tasks {
            None => match stream.next().await {
                Some(batch) => convert.batch(&batch?)?,
                None => break,
            },
            Some(rx) => match rx.recv().await {
                Some(task) => task?.await.map_err(|e| DataFusionError::Execution(format!("参照データを読むスレッドが止まりました: {e}")))??,
                None => break,
            },
        };
        for (row, key_values, order_values, var_values) in converted.records {
            if !f(key_values, order_values, var_values)? {
                return Ok((rows_read + row as usize + 1, crate::exec::bytes_scanned(&plan), false));
            }
        }
        rows_read += converted.rows;
        crate::progress::table_rows(converted.rows);
    }
    Ok((rows_read, crate::exec::bytes_scanned(&plan), true))
}

/// 読んだバッチ1つ分を、値に直したもの。records は（バッチの中の行の番号, キー, sort= の値, keep= の値）
struct Converted {
    rows: usize,
    records: Vec<(u32, Vec<Value>, Vec<Value>, Vec<Value>)>,
}

/// 読んだバッチを値に直す道具（スレッドに配れるように、借りたものを持たない）
struct Convert {
    kinds: Vec<Kind>,
    where_: Option<crate::expr::CExpr>,
    all_idx: Vec<usize>,
    key_idx: Vec<usize>,
    order_idx: Vec<usize>,
    var_idx: Vec<usize>,
}

impl Convert {
    /// where= を満たさない行と、キーに NULL を含む行は入れない
    fn batch(&self, batch: &datafusion::arrow::record_batch::RecordBatch) -> Result<Converted> {
        let readers = batch
            .columns()
            .iter()
            .zip(&self.kinds)
            .map(|(a, k)| ColumnReader::new(a, k))
            .collect::<Result<Vec<_>>>()?;
        let mut records = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let get = |idx: &[usize]| -> Result<Vec<Value>> {
                idx.iter().map(|&c| readers[c].value(row)).collect()
            };
            if let Some(w) = &self.where_ {
                if !truthy(&w.eval(&get(&self.all_idx)?)?) {
                    continue;
                }
            }
            let key_values = get(&self.key_idx)?;
            if key_values.iter().any(|v| v.is_null()) {
                continue;
            }
            records.push((row as u32, key_values, get(&self.order_idx)?, get(&self.var_idx)?));
        }
        Ok(Converted { rows: batch.num_rows(), records })
    }
}

/// 参照データのキー・sort=・keep= の列の種類（ディスクの索引の列の型）
fn record_kinds(source: &DataFrame, spec: &Lookup) -> Result<(Vec<Kind>, Vec<Kind>, Vec<Kind>)> {
    let schema = source.schema();
    let kind = |name: &str| -> Result<Kind> { Ok(Kind::of(schema.field_with_unqualified_name(name)?.data_type())) };
    Ok((
        spec.key.iter().map(|k| kind(&k.column)).collect::<Result<_>>()?,
        spec.order.iter().map(|o| kind(&o.column)).collect::<Result<_>>()?,
        spec.var.iter().map(|v| kind(v)).collect::<Result<_>>()?,
    ))
}

/// 値の並びが、Value の大きさのほかに使うおおよそのバイト数（長い文字列など）
pub(crate) fn heap_bytes(values: &[Value]) -> usize {
    values
        .iter()
        .map(|v| match v {
            Value::Str(SmallStr::Shared(s)) => s.len() + 16,
            Value::Vector(v) => v.len() * 4 + 16,
            Value::Other(_) => 64,
            _ => 0,
        })
        .sum()
}

/// 索引のキー1件のおおよそのバイト数（ハッシュテーブルの1か所と空き・広げるときの分を含む）
pub(crate) fn key_bytes(key: &[Value]) -> usize {
    48 + std::mem::size_of_val(key) + heap_bytes(key)
}

/// 参照データ（DataFrame）から、LOOKUP 文の指定に従って表を作る。
/// 見積もりが spill.budget を超えたら、ディスクの索引にする（spec §6）
pub async fn build(source: DataFrame, spec: &Lookup, spill: &SpillConfig, threads: usize) -> Result<LookupTable> {
    let again = source.clone();
    let mut index = KeyIndex::new(spec.key.len());
    let mut vars = RowStore::new(spec.var.len());
    // 作る途中だけ持つもの: sort= の値と、同点の印（最初に同点になった順の番号）
    let mut orders = RowStore::new(spec.order.len());
    let mut tie_seq: Vec<u32> = Vec::new();
    let (mut duplicates, mut replaced, mut seq) = (0, 0, 0u32);
    let mut bytes = 0usize;
    // キーの数が u32 の番号に収まらなくなったら、ディスクの索引にする（spec §6）
    let mut by_count = false;

    let (rows_read, bytes_read, done) = for_each_record(source, spec, threads, |key_values, order_values, var_values| {
        if tie_seq.len() >= spill.max_keys && index.get(&key_values).is_none() {
            by_count = true;
            return Ok(false);
        }
        let next = tie_seq.len() as u32;
        let added = key_bytes(&key_values);
        let (i, inserted) = index.get_or_insert(key_values, next);
        if inserted {
            bytes += added + std::mem::size_of_val(&var_values[..]) + heap_bytes(&var_values) + std::mem::size_of_val(&order_values[..]) + heap_bytes(&order_values) + 4;
            vars.push(var_values);
            orders.push(order_values);
            tie_seq.push(NO_TIE);
            crate::progress::table_bytes(bytes);
            return Ok(bytes <= spill.budget);
        }
        duplicates += 1;
        let i = i as usize;
        match order_cmp(&order_values, orders.row(i), &spec.order)? {
            Ordering::Less => {
                replaced += 1;
                for (slot, v) in vars.row_mut(i).iter_mut().zip(var_values) {
                    *slot = v;
                }
                for (slot, v) in orders.row_mut(i).iter_mut().zip(order_values) {
                    *slot = v;
                }
                tie_seq[i] = NO_TIE;
            }
            // 同じ順位（sort= が無い場合も）: 最初に読んだ1件を残す
            Ordering::Equal => {
                if tie_seq[i] == NO_TIE {
                    tie_seq[i] = seq;
                    seq += 1;
                }
            }
            Ordering::Greater => {}
        }
        Ok(true)
    })
    .await?;
    drop(orders);
    if !done {
        // 予算を超えた: メモリの表を捨て、初めから読み直してディスクの索引にする
        crate::progress::table_restart();
        drop((index, vars, tie_seq));
        let mut table = build_disk_lookup(again, spec, spill, threads).await?;
        table.disk_by_count = by_count;
        table.bytes_read += bytes_read;
        table.memory = bytes;
        return Ok(table);
    }

    let ties = tie_seq.iter().filter(|&&s| s != NO_TIE).count();
    let tie_example = tie_seq
        .iter()
        .enumerate()
        .filter(|(_, s)| **s != NO_TIE)
        .min_by_key(|(_, s)| **s)
        .and_then(|(i, _)| index.key_of(i as u32));
    vars.shrink_to_fit();
    let keys = index.len();
    Ok(LookupTable { store: LookupStore::Memory { index, vars }, keys, disk_runs: None, disk_by_count: false, rows_read, bytes_read, memory: bytes, duplicates, replaced, ties, tie_example })
}

/// 内側 FOREACH 用の表（キー → 該当する全レコード。sort= の順に並べ済み）
pub struct GroupTable {
    store: GroupStore,
    keys: usize,
    /// ディスクの索引にしたとき、その中間ファイルの数（統計）
    pub disk_runs: Option<usize>,
    /// ディスクの索引にした理由が、キー・行の数（42 億件。u32 の番号に収まらない）のとき true。予算のときは false
    pub disk_by_count: bool,
    /// 統計: 読み込んだ行数
    pub rows_read: usize,
    /// 統計: 参照データのファイルから実際に読んだバイト数（読み直したときは合計。分からなければ 0）
    pub bytes_read: u64,
    /// 統計: 表を作るときに使ったメモリの見積もり（ディスクの索引にしたときは、予算を超えたときの量）
    pub memory: usize,
    /// 統計: 1つのキーに該当するレコードの最大件数
    pub max_group: usize,
}

impl GroupTable {
    /// キーの件数
    pub fn len(&self) -> usize {
        self.keys
    }

    pub fn is_empty(&self) -> bool {
        self.keys == 0
    }

    /// キーで引き、該当するレコードの keep= の値を sort= の順に返す（無ければ空。ディスクの索引なら cache に塊を覚える）
    pub fn get(&self, key: &[Value], cache: &mut ReadCache) -> Result<Vec<Cow<'_, [Value]>>> {
        Ok(match &self.store {
            GroupStore::Memory { index, starts, vars } => {
                let rows = match index.get(key) {
                    Some(g) => starts[g as usize] as usize..starts[g as usize + 1] as usize,
                    None => 0..0,
                };
                rows.map(|r| Cow::Borrowed(vars.row(r))).collect()
            }
            GroupStore::Disk(d) => d.rows(key, cache)?.into_iter().map(Cow::Owned).collect(),
        })
    }

    /// メモリの表で、キーに該当する行の番号（無ければ空。ディスクの索引でも空）
    pub(crate) fn range(&self, key: &[Value]) -> std::ops::Range<usize> {
        match &self.store {
            GroupStore::Memory { index, starts, .. } => match index.get(key) {
                Some(g) => starts[g as usize] as usize..starts[g as usize + 1] as usize,
                None => 0..0,
            },
            GroupStore::Disk(_) => 0..0,
        }
    }

    /// メモリの表の、キーごとの行の番号（ディスクの索引なら空）
    pub(crate) fn ranges(&self) -> Vec<std::ops::Range<usize>> {
        match &self.store {
            GroupStore::Memory { starts, .. } => starts.windows(2).map(|w| w[0] as usize..w[1] as usize).collect(),
            GroupStore::Disk(_) => Vec::new(),
        }
    }

    /// メモリの表の、r 番目の行の値
    pub(crate) fn row(&self, r: usize) -> &[Value] {
        match &self.store {
            GroupStore::Memory { vars, .. } => vars.row(r),
            GroupStore::Disk(_) => &[],
        }
    }

    /// メモリの表なら、行の最後の値を抜き出して行の順に返す（行はその分短くなる）。ディスクの索引なら None
    pub(crate) fn take_last_column(&mut self) -> Option<Vec<Value>> {
        let GroupStore::Memory { vars, .. } = &mut self.store else { return None };
        let stride = vars.stride();
        let old = std::mem::replace(vars, RowStore::new(stride - 1));
        let mut last = Vec::with_capacity(old.len());
        let mut row = Vec::with_capacity(stride);
        for v in old.into_values() {
            if row.len() + 1 == stride {
                last.push(v);
                vars.push(row.drain(..));
            } else {
                row.push(v);
            }
        }
        vars.shrink_to_fit();
        Some(last)
    }

    /// すべてのキーと行をたどる（デバッガで中身を見るため。1つのキーの行は MAX_ROWS まで）
    pub(crate) fn scan(&self, visit: Visit<'_>) -> Result<()> {
        match &self.store {
            GroupStore::Memory { index, starts, vars } => index.scan(|k, g| {
                let rows = starts[g as usize] as usize..starts[g as usize + 1] as usize;
                visit(k, &mut || rows.clone().take(crate::inspect::MAX_ROWS).map(|r| vars.row(r).to_vec()).collect())
            }),
            GroupStore::Disk(d) => d.scan(visit),
        }
    }
}

/// 内側 FOREACH の表の置き場所
enum GroupStore {
    /// キー → グループの番号、グループの番号 → keep= の値の行の始まり（最後に全体の行数を足す。
    /// グループ i は starts[i]..starts[i+1]）、keep= の値（グループごとに並べ、グループの中は sort= の順）
    Memory { index: KeyIndex, starts: Vec<u32>, vars: RowStore },
    Disk(DiskTable),
}

/// 参照データから、内側 FOREACH の指定に従ってハッシュテーブルを作る。
/// キーごとに sort= の順に並べる（同値は読み込み順のまま。NULL は最後尾。リファレンス 2章）。
/// 見積もりが spill.budget を超えたら、ディスクの索引にする（spec §6）
pub async fn build_group(source: DataFrame, spec: &Lookup, spill: &SpillConfig, threads: usize) -> Result<GroupTable> {
    let again = source.clone();
    let mut bytes = 0usize;
    let mut index = KeyIndex::new(spec.key.len());
    // 読み込んだ順の行: keep= の値・sort= の値・グループの番号
    let mut vars = RowStore::new(spec.var.len());
    let mut orders = RowStore::new(spec.order.len());
    let mut group_of: Vec<u32> = Vec::new();
    // 行の数が u32 の番号に収まらなくなったら、ディスクの索引にする（spec §6。キーの数は行の数以下）
    let mut by_count = false;
    let (rows_read, bytes_read, done) = for_each_record(source, spec, threads, |key_values, order_values, var_values| {
        if group_of.len() >= spill.max_keys {
            by_count = true;
            return Ok(false);
        }
        let next = index.len() as u32;
        let added = key_bytes(&key_values);
        let (g, inserted) = index.get_or_insert(key_values, next);
        if inserted {
            bytes += added;
        }
        // 1行ごと: keep= / sort= の値と、グループの番号・並べ替えの位置・印
        bytes += std::mem::size_of_val(&var_values[..]) + heap_bytes(&var_values) + std::mem::size_of_val(&order_values[..]) + heap_bytes(&order_values) + 9;
        group_of.push(g);
        vars.push(var_values);
        orders.push(order_values);
        crate::progress::table_bytes(bytes);
        Ok(bytes <= spill.budget)
    })
    .await?;
    if !done {
        // 予算を超えた: メモリの表を捨て、初めから読み直してディスクの索引にする
        crate::progress::table_restart();
        drop((index, vars, orders, group_of));
        let mut table = build_disk_group(again, spec, spill, threads).await?;
        table.disk_by_count = by_count;
        table.bytes_read += bytes_read;
        table.memory = bytes;
        return Ok(table);
    }

    // グループごとの行数から、グループの始まりを決める
    let n_groups = index.len();
    let mut starts = vec![0u32; n_groups + 1];
    for &g in &group_of {
        starts[g as usize + 1] += 1;
    }
    for g in 0..n_groups {
        starts[g + 1] += starts[g];
    }
    let max_group = starts.windows(2).map(|w| (w[1] - w[0]) as usize).max().unwrap_or(0);
    // 並べた後の位置 → 読み込んだ順の行（グループの中は読み込み順）
    let mut fill = starts.clone();
    let mut perm = vec![0u32; group_of.len()];
    for (row, &g) in group_of.iter().enumerate() {
        perm[fill[g as usize] as usize] = row as u32;
        fill[g as usize] += 1;
    }
    drop(fill);
    drop(group_of);
    // グループの中を sort= の順に（sort_by は安定ソートなので、同値は読み込み順のまま）
    if !spec.order.is_empty() {
        let mut error = None;
        for g in 0..n_groups {
            let slice = &mut perm[starts[g] as usize..starts[g + 1] as usize];
            slice.sort_by(|&a, &b| {
                order_cmp(orders.row(a as usize), orders.row(b as usize), &spec.order)
                    .unwrap_or_else(|e| {
                        error.get_or_insert(e);
                        Ordering::Equal
                    })
            });
        }
        if let Some(e) = error {
            return Err(e);
        }
    }
    drop(orders);
    permute_rows(&mut vars, &perm);
    vars.shrink_to_fit();
    let keys = index.len();
    Ok(GroupTable { store: GroupStore::Memory { index, starts, vars }, keys, disk_runs: None, disk_by_count: false, rows_read, bytes_read, memory: bytes, max_group })
}

/// 行を並べ替える: 並べ替えた後の位置 j の行は、元の perm[j] 番目の行（その場で入れ替える）
fn permute_rows(rows: &mut RowStore, perm: &[u32]) {
    if rows.stride == 0 {
        return;
    }
    let mut done = vec![false; perm.len()];
    for start in 0..perm.len() {
        if done[start] {
            continue;
        }
        let mut j = start;
        // 位置 j に元の perm[j] 番目を入れ替えで運ぶ。運ばれてきた元の start 番目の行は、輪の最後の位置に収まる
        while perm[j] as usize != start {
            let k = perm[j] as usize;
            done[j] = true;
            rows.swap_rows(j, k);
            j = k;
        }
        done[j] = true;
    }
}

// ---------------------------------------------------------------------------
// ディスクの索引（spec §6 の M-4）
// ---------------------------------------------------------------------------

/// ディスクの索引の塊1つの行数（引くたびに塊を1つ読むので、小さい方が速い。先頭のキーの一覧は大きくなる）
pub(crate) const BLOCK_ROWS: usize = 256;
/// ワーカーごとに覚えておく塊の数（表1つあたり）
const CACHE_BLOCKS: usize = 64;
/// 一度にマージする中間ファイルの数の上限（これより多ければ、何段かに分けてマージする）
const MAX_MERGE_FILES: usize = 64;
/// 並べ替える前の行1つが、値のほかに使うおおよそのバイト数（Vec の頭・メモリ確保の端数）
const ROW_OVERHEAD: usize = 64;

/// ファイルの名前の通し番号
static DISK_SEQ: AtomicU64 = AtomicU64::new(0);

pub(crate) fn disk_path(spill: &SpillConfig, what: &str, line: usize) -> PathBuf {
    let n = DISK_SEQ.fetch_add(1, AtomicOrdering::Relaxed);
    spill.dir.join(format!("_spill_{what}_{line}_{n}.arrow"))
}

/// ブルームフィルタの、キー1つあたりのビット数（誤って「入っているかも」と言う割合は約 1%）
const BLOOM_BITS_PER_KEY: usize = 10;
/// ブルームフィルタで調べる位置の数
const BLOOM_PROBES: u64 = 7;

/// ブルームフィルタ: 「このキーは入っていない」を、ディスクを読まずに判定する（入っているかも、は誤ることがある。spec §6）。
/// 大きさはキーの数で決まるので、ファイルを書きながらキーのハッシュ値だけをため（Bloom::hash）、書き終わってから作る
pub(crate) struct Bloom {
    bits: Vec<u64>,
    n_bits: u64,
}

impl Bloom {
    /// キーのハッシュ値（実行ごとに変わらない）
    pub(crate) fn hash(key: &[Value]) -> u64 {
        use std::hash::BuildHasher;
        foldhash::fast::FixedState::with_seed(0x5eed_0001).hash_one(key)
    }

    pub(crate) fn from_hashes(hashes: &[u64]) -> Self {
        let n_bits = (hashes.len() * BLOOM_BITS_PER_KEY).max(64) as u64;
        let mut b = Bloom { bits: vec![0; n_bits.div_ceil(64) as usize], n_bits };
        for &h in hashes {
            for p in Self::positions(n_bits, h) {
                b.bits[(p / 64) as usize] |= 1 << (p % 64);
            }
        }
        b
    }

    /// ハッシュ値から2つの値を作り、その組み合わせで調べる位置を決める
    fn positions(n_bits: u64, h: u64) -> impl Iterator<Item = u64> {
        // 2つ目は、1つ目をかき混ぜて作る（splitmix64）
        let mut z = h.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let h2 = (z ^ (z >> 31)) | 1;
        (0..BLOOM_PROBES).map(move |i| h.wrapping_add(i.wrapping_mul(h2)) % n_bits)
    }

    pub(crate) fn may_contain(&self, key: &[Value]) -> bool {
        Self::positions(self.n_bits, Self::hash(key)).all(|p| self.bits[(p / 64) as usize] & (1 << (p % 64)) != 0)
    }
}

/// ディスクの索引: キーの順に並べたファイル（キー・keep= の列）と、塊ごとの先頭のキーと、ブルームフィルタ
pub(crate) struct DiskTable {
    pub(crate) path: PathBuf,
    /// ファイルの列の種類（キー、続いて keep=）
    pub(crate) kinds: Vec<Kind>,
    pub(crate) n_keys: usize,
    /// 塊ごとの先頭の行のキー
    pub(crate) firsts: Vec<Vec<Value>>,
    /// ファイルにあるキーのブルームフィルタ
    pub(crate) bloom: Bloom,
}

impl DiskTable {
    /// ファイルを先頭からたどる（同じキーの行は続いているので、まとめて渡す）
    fn scan(&self, visit: Visit<'_>) -> Result<()> {
        let mut reader = RowFileReader::open(&self.path, self.kinds.clone())?;
        let mut next = reader.next_row()?;
        while let Some(mut key) = next.take() {
            let mut rows = vec![key.split_off(self.n_keys)];
            while let Some(mut row) = reader.next_row()? {
                if row[..self.n_keys] != key[..] {
                    next = Some(row);
                    break;
                }
                if rows.len() < crate::inspect::MAX_ROWS {
                    rows.push(row.split_off(self.n_keys));
                }
            }
            if !visit(&key, &mut || rows.clone())? {
                break;
            }
        }
        Ok(())
    }

    /// キーに当たる行の keep= の値（ファイルの順）
    pub(crate) fn rows(&self, key: &[Value], cache: &mut ReadCache) -> Result<Vec<Vec<Value>>> {
        // 入っていないキーは、ディスクを読まずに「無い」と分かる
        if !self.bloom.may_contain(key) {
            return Ok(Vec::new());
        }
        let nk = self.n_keys;
        // 先頭のキーが key より小さい最後の塊から読み始める（同じキーの行が前の塊の終わりから続いていることがある）
        let after = self.firsts.partition_point(|f| merge_order(f, key) == Ordering::Less);
        let mut block = after.saturating_sub(1);
        let mut out = Vec::new();
        while block < self.firsts.len() {
            if block >= after && merge_order(&self.firsts[block], key) == Ordering::Greater {
                break;
            }
            let b = cache.block(self, block)?;
            // 塊の中を二分探索する（当たった行だけを値にする）
            let key_at = |r: usize| -> Result<Vec<Value>> { b.columns[..nk].iter().map(|c| c.value(r)).collect() };
            let (mut lo, mut hi) = (0, b.rows);
            while lo < hi {
                let mid = (lo + hi) / 2;
                if merge_order(&key_at(mid)?, key) == Ordering::Less {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut r = lo;
            while r < b.rows {
                let k = key_at(r)?;
                if merge_order(&k, key) == Ordering::Greater {
                    break;
                }
                if k == key {
                    out.push(b.columns[nk..].iter().map(|c| c.value(r)).collect::<Result<Vec<_>>>()?);
                }
                r += 1;
            }
            if r < b.rows {
                break;
            }
            block += 1;
        }
        Ok(out)
    }
}

/// ディスクの索引から読んだ塊を覚えておく（ワーカーごと・表ごと。古く使ったものから捨てる）
#[derive(Default)]
pub struct ReadCache {
    reader: Option<RowFileReader>,
    blocks: VecDeque<(usize, Arc<Block>)>,
}

/// 読んだ塊（列の形のまま）
struct Block {
    columns: Vec<ColumnReader>,
    rows: usize,
}

impl ReadCache {
    fn block(&mut self, table: &DiskTable, i: usize) -> Result<Arc<Block>> {
        if let Some(pos) = self.blocks.iter().position(|(b, _)| *b == i) {
            let hit = self.blocks.remove(pos).expect("直前に見つけた");
            let rows = hit.1.clone();
            self.blocks.push_back(hit);
            return Ok(rows);
        }
        if self.reader.is_none() {
            self.reader = Some(RowFileReader::open(&table.path, table.kinds.clone())?);
        }
        let (columns, rows) = self.reader.as_mut().expect("直前に開いた").read_batch(i)?;
        let rows = Arc::new(Block { columns, rows });
        if self.blocks.len() == CACHE_BLOCKS {
            self.blocks.pop_front();
        }
        self.blocks.push_back((i, rows.clone()));
        Ok(rows)
    }
}

/// 中間ファイルの行の並べ方: キー、内側 FOREACH なら sort=、最後に読んだ順。
/// 行は「キー・sort=・keep=・読んだ順の番号」の並び
struct RowOrder<'a> {
    n_keys: usize,
    n_order: usize,
    /// 内側 FOREACH（sort= でも並べる）なら Some
    order: Option<&'a [OrderKey]>,
    /// sort= の比較のエラー（比べながらは返せないので覚えておく）
    error: RefCell<Option<DataFusionError>>,
}

impl RowOrder<'_> {
    fn cmp(&self, a: &[Value], b: &[Value]) -> Ordering {
        let (nk, no) = (self.n_keys, self.n_order);
        let by_key = merge_order(&a[..nk], &b[..nk]);
        if by_key != Ordering::Equal {
            return by_key;
        }
        if let Some(order) = self.order {
            match order_cmp(&a[nk..nk + no], &b[nk..nk + no], order) {
                Ok(Ordering::Equal) => {}
                Ok(o) => return o,
                Err(e) => {
                    self.error.borrow_mut().get_or_insert(e);
                }
            }
        }
        seq_of(a).cmp(&seq_of(b))
    }

    fn check(&self) -> Result<()> {
        match self.error.borrow_mut().take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// 行の最後の、読んだ順の番号
fn seq_of(row: &[Value]) -> i64 {
    match row.last() {
        Some(Value::Int(s)) => *s,
        _ => 0,
    }
}

/// 参照データを読み、一定量ずつ並べ替えた中間ファイルにし、それをマージして並べた行を順に f に渡す。
/// 読み込んだ行数・実際に読んだバイト数・中間ファイルの数を返す
async fn sorted_records(
    source: DataFrame,
    spec: &Lookup,
    spill: &SpillConfig,
    threads: usize,
    order: &RowOrder<'_>,
    kinds: &[Kind],
    mut f: impl FnMut(Vec<Value>) -> Result<()>,
) -> Result<(usize, u64, usize)> {
    let what = if order.order.is_some() { "foreach" } else { "lookup" };
    let mut runs: Vec<PathBuf> = Vec::new();
    let mut chunk: Vec<Vec<Value>> = Vec::new();
    let mut bytes = 0usize;
    let mut seq = 0i64;
    let write_chunk = |chunk: &mut Vec<Vec<Value>>, runs: &mut Vec<PathBuf>| -> Result<()> {
        chunk.sort_by(|a, b| order.cmp(a, b));
        order.check()?;
        let path = disk_path(spill, what, spec.line);
        let mut w = RowFileWriter::create(&path, kinds, 8192, 0)?;
        for row in chunk.drain(..) {
            w.push(&row)?;
        }
        w.finish()?;
        runs.push(path);
        Ok(())
    };
    let (rows_read, bytes_read, _) = for_each_record(source, spec, threads, |mut row, order_values, var_values| {
        row.extend(order_values);
        row.extend(var_values);
        row.push(Value::Int(seq));
        seq += 1;
        bytes += ROW_OVERHEAD + std::mem::size_of_val(&row[..]) + heap_bytes(&row);
        chunk.push(row);
        if bytes > spill.budget {
            write_chunk(&mut chunk, &mut runs)?;
            bytes = 0;
        }
        Ok(true)
    })
    .await?;
    if !chunk.is_empty() || runs.is_empty() {
        write_chunk(&mut chunk, &mut runs)?;
    }
    drop(chunk);
    let n_runs = runs.len();
    // 多ければ何段かに分けてマージする
    while runs.len() > MAX_MERGE_FILES {
        let mut next = Vec::new();
        for group in runs.chunks(MAX_MERGE_FILES) {
            let path = disk_path(spill, what, spec.line);
            let mut w = RowFileWriter::create(&path, kinds, 8192, 0)?;
            merge_runs(group, kinds, order, |row| w.push(&row))?;
            w.finish()?;
            remove_files(group);
            next.push(path);
        }
        runs = next;
    }
    merge_runs(&runs, kinds, order, &mut f)?;
    remove_files(&runs);
    Ok((rows_read, bytes_read, n_runs))
}

/// マージの順番待ちの1件（いちばん先の行が先に出るよう、順序を逆にする）
struct HeapItem<'a, 'b> {
    row: Vec<Value>,
    source: usize,
    order: &'a RowOrder<'b>,
}

impl PartialEq for HeapItem<'_, '_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for HeapItem<'_, '_> {}
impl PartialOrd for HeapItem<'_, '_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem<'_, '_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.order.cmp(&other.row, &self.row)
    }
}

/// 並べた中間ファイルをマージし、行を順に f に渡す
fn merge_runs(runs: &[PathBuf], kinds: &[Kind], order: &RowOrder<'_>, mut f: impl FnMut(Vec<Value>) -> Result<()>) -> Result<()> {
    let mut readers = runs.iter().map(|p| RowFileReader::open(p, kinds.to_vec())).collect::<Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::new();
    for (i, r) in readers.iter_mut().enumerate() {
        if let Some(row) = r.next_row()? {
            heap.push(HeapItem { row, source: i, order });
        }
    }
    while let Some(item) = heap.pop() {
        if let Some(row) = readers[item.source].next_row()? {
            heap.push(HeapItem { row, source: item.source, order });
        }
        f(item.row)?;
    }
    order.check()
}

/// 使い終わった中間ファイルを消す（消せなくても、work フォルダは終了時に消える）
pub(crate) fn remove_files(paths: &[PathBuf]) {
    for p in paths {
        let _ = std::fs::remove_file(p);
    }
}

/// LOOKUP のディスクの索引を作る。行を（キー, 読んだ順）に並べ、キーごとにメモリの表と同じ決まりで1件を選ぶ
async fn build_disk_lookup(source: DataFrame, spec: &Lookup, spill: &SpillConfig, threads: usize) -> Result<LookupTable> {
    let (key_kinds, order_kinds, var_kinds) = record_kinds(&source, spec)?;
    let (nk, no) = (key_kinds.len(), order_kinds.len());
    let kinds: Vec<Kind> = key_kinds.iter().chain(&order_kinds).chain(&var_kinds).cloned().chain([Kind::Int]).collect();
    let file_kinds: Vec<Kind> = key_kinds.iter().chain(&var_kinds).cloned().collect();
    let order = RowOrder { n_keys: nk, n_order: no, order: None, error: RefCell::new(None) };
    let path = disk_path(spill, "lookup_index", spec.line);
    let mut out = RowFileWriter::create(&path, &file_kinds, BLOCK_ROWS, nk)?;
    let (mut keys, mut duplicates, mut replaced, mut ties) = (0usize, 0usize, 0usize, 0usize);
    // 同点のキーの例: 同点になった行の読んだ順がいちばん早いもの（メモリの表と同じ）
    let mut tie_example: Option<(i64, Vec<Value>)> = None;
    // 今のキーで選んでいる行と、同点になった行の読んだ順
    let mut current: Option<(Vec<Value>, Option<i64>)> = None;
    let mut hashes: Vec<u64> = Vec::new();
    let mut finish_key = |row: Vec<Value>, tie: Option<i64>, out: &mut RowFileWriter| -> Result<()> {
        keys += 1;
        hashes.push(Bloom::hash(&row[..nk]));
        if let Some(s) = tie {
            ties += 1;
            if tie_example.as_ref().is_none_or(|(best, _)| s < *best) {
                tie_example = Some((s, row[..nk].to_vec()));
            }
        }
        let kept: Vec<Value> = row[..nk].iter().chain(&row[nk + no..row.len() - 1]).cloned().collect();
        out.push(&kept)
    };
    let (rows_read, bytes_read, n_runs) = sorted_records(source, spec, spill, threads, &order, &kinds, |row| {
        match &mut current {
            Some((best, tie)) if best[..nk] == row[..nk] => {
                duplicates += 1;
                match order_cmp(&row[nk..nk + no], &best[nk..nk + no], &spec.order)? {
                    Ordering::Less => {
                        replaced += 1;
                        *best = row;
                        *tie = None;
                    }
                    Ordering::Equal => {
                        tie.get_or_insert(seq_of(&row));
                    }
                    Ordering::Greater => {}
                }
            }
            _ => {
                if let Some((best, tie)) = current.take() {
                    finish_key(best, tie, &mut out)?;
                }
                current = Some((row, None));
            }
        }
        Ok(())
    })
    .await?;
    if let Some((best, tie)) = current.take() {
        finish_key(best, tie, &mut out)?;
    }
    let firsts = out.finish()?;
    let table = DiskTable { path, kinds: file_kinds, n_keys: nk, firsts, bloom: Bloom::from_hashes(&hashes) };
    Ok(LookupTable {
        store: LookupStore::Disk(table),
        keys,
        disk_runs: Some(n_runs), disk_by_count: false,
        rows_read,
        bytes_read,
        memory: 0,
        duplicates,
        replaced,
        ties,
        tie_example: tie_example.map(|(_, k)| k),
    })
}

/// 内側 FOREACH のディスクの索引を作る。行を（キー, sort=, 読んだ順）に並べてそのまま置く
async fn build_disk_group(source: DataFrame, spec: &Lookup, spill: &SpillConfig, threads: usize) -> Result<GroupTable> {
    let (key_kinds, order_kinds, var_kinds) = record_kinds(&source, spec)?;
    let (nk, no) = (key_kinds.len(), order_kinds.len());
    let kinds: Vec<Kind> = key_kinds.iter().chain(&order_kinds).chain(&var_kinds).cloned().chain([Kind::Int]).collect();
    let file_kinds: Vec<Kind> = key_kinds.iter().chain(&var_kinds).cloned().collect();
    let order = RowOrder { n_keys: nk, n_order: no, order: Some(&spec.order), error: RefCell::new(None) };
    let path = disk_path(spill, "foreach_index", spec.line);
    let mut out = RowFileWriter::create(&path, &file_kinds, BLOCK_ROWS, nk)?;
    let (mut keys, mut max_group, mut in_group) = (0usize, 0usize, 0usize);
    let mut last_key: Option<Vec<Value>> = None;
    let mut hashes: Vec<u64> = Vec::new();
    let (rows_read, bytes_read, n_runs) = sorted_records(source, spec, spill, threads, &order, &kinds, |row| {
        if last_key.as_deref() != Some(&row[..nk]) {
            keys += 1;
            hashes.push(Bloom::hash(&row[..nk]));
            in_group = 0;
            last_key = Some(row[..nk].to_vec());
        }
        in_group += 1;
        max_group = max_group.max(in_group);
        let kept: Vec<Value> = row[..nk].iter().chain(&row[nk + no..row.len() - 1]).cloned().collect();
        out.push(&kept)
    })
    .await?;
    let firsts = out.finish()?;
    let table = DiskTable { path, kinds: file_kinds, n_keys: nk, firsts, bloom: Bloom::from_hashes(&hashes) };
    Ok(GroupTable { store: GroupStore::Disk(table), keys, disk_runs: Some(n_runs), disk_by_count: false, rows_read, bytes_read, memory: 0, max_group })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(desc: bool) -> OrderKey {
        OrderKey { column: "x".into(), desc }
    }
    fn i(v: i64) -> Value {
        Value::Int(v)
    }
    fn null() -> Value {
        Value::Null
    }

    #[test]
    fn asc_は小さい方が先頭() {
        assert!(is_better(&[i(1)], &[i(2)], &[key(false)]).unwrap());
        assert!(!is_better(&[i(2)], &[i(1)], &[key(false)]).unwrap());
    }

    #[test]
    fn desc_は大きい方が先頭() {
        assert!(is_better(&[i(2)], &[i(1)], &[key(true)]).unwrap());
        assert!(!is_better(&[i(1)], &[i(2)], &[key(true)]).unwrap());
    }

    #[test]
    fn 同値なら置き換えない() {
        assert!(!is_better(&[i(1)], &[i(1)], &[key(false)]).unwrap());
        assert!(!is_better(&[i(1)], &[i(1)], &[key(true)]).unwrap());
    }

    #[test]
    fn null_は必ず負ける() {
        for desc in [false, true] {
            assert!(is_better(&[i(1)], &[null()], &[key(desc)]).unwrap());
            assert!(!is_better(&[null()], &[i(1)], &[key(desc)]).unwrap());
        }
    }

    #[test]
    fn null_同士は同値() {
        assert!(!is_better(&[null()], &[null()], &[key(false)]).unwrap());
    }

    #[test]
    fn 複数列は左から比較_同値なら次の列() {
        let order = [key(false), key(true)];
        assert!(is_better(&[i(1), i(9)], &[i(1), i(5)], &order).unwrap());
        assert!(is_better(&[i(1), i(0)], &[i(2), i(9)], &order).unwrap());
    }

    #[test]
    fn 複数列_両方null_なら次の列で比較() {
        let order = [key(false), key(false)];
        assert!(is_better(&[null(), i(1)], &[null(), i(2)], &order).unwrap());
    }

    #[test]
    fn 複数列_片方だけnull_なら後続の列は見ない() {
        let order = [key(false), key(false)];
        assert!(!is_better(&[null(), i(0)], &[i(5), i(9)], &order).unwrap());
    }

    #[test]
    fn order_指定なしなら置き換えない() {
        assert!(!is_better(&[], &[], &[]).unwrap());
    }

    #[test]
    fn 内側_foreach_の並べ替え_desc_null_は最後_同値は読み込み順() {
        // (order の値, 目印) を読み込み順に並べたもの
        let rows = [(i(1), "a"), (null(), "b"), (i(3), "c"), (i(1), "d"), (i(3), "e")];
        let mut v: Vec<(Value, &str)> = rows.to_vec();
        v.sort_by(|x, y| order_cmp(&[x.0.clone()], &[y.0.clone()], &[key(true)]).unwrap());
        let marks: Vec<&str> = v.iter().map(|x| x.1).collect();
        assert_eq!(marks, ["c", "e", "a", "d", "b"]);
    }

    #[test]
    fn 行の並べ替えはその場で入れ替える() {
        // 1行 2 列。並べ替えた後の位置 j には元の perm[j] 番目の行
        let rows = |v: &[i64]| v.iter().flat_map(|&x| [i(x), i(x * 10)]).collect::<Vec<_>>();
        for perm in [vec![0u32, 1, 2, 3, 4], vec![4, 3, 2, 1, 0], vec![2, 0, 1, 4, 3], vec![1, 2, 3, 4, 0]] {
            let mut store = RowStore::new(2);
            for x in 0..5 {
                store.push(rows(&[x]));
            }
            permute_rows(&mut store, &perm);
            let got: Vec<Value> = (0..5).flat_map(|r| store.row(r).to_vec()).collect();
            let want: Vec<i64> = perm.iter().map(|&p| p as i64).collect();
            assert_eq!(got, rows(&want), "{perm:?}");
        }
    }

    #[test]
    fn 塊の境目をまたいでも行を読み書きできる() {
        let n = CHUNK_ROWS + 10;
        let mut store = RowStore::new(2);
        for x in 0..n as i64 {
            store.push(vec![i(x), i(-x)]);
        }
        assert_eq!(store.chunks.len(), 2);
        assert_eq!(store.row(CHUNK_ROWS - 1), [i(CHUNK_ROWS as i64 - 1), i(1 - CHUNK_ROWS as i64)]);
        assert_eq!(store.row(CHUNK_ROWS), [i(CHUNK_ROWS as i64), i(-(CHUNK_ROWS as i64))]);
        // 塊をまたいで入れ替える
        store.swap_rows(1, n - 1);
        assert_eq!(store.row(1), [i(n as i64 - 1), i(1 - n as i64)]);
        assert_eq!(store.row(n - 1), [i(1), i(-1)]);
        // 逆順に並べ替える
        let perm: Vec<u32> = (0..n as u32).rev().collect();
        permute_rows(&mut store, &perm);
        assert_eq!(store.row(0), [i(1), i(-1)]);
        assert_eq!(store.row(n - 2), [i(n as i64 - 1), i(1 - n as i64)]);
        assert_eq!(store.row(5), [i(n as i64 - 6), i(6 - n as i64)]);
        // keep= の列が無い表（stride 0）は空の行
        let mut empty: RowStore = RowStore::new(0);
        empty.push(vec![]);
        assert!(empty.row(0).is_empty());
    }

    #[test]
    fn キーの索引は1列でも複数列でも引ける() {
        for n_keys in [1, 2] {
            let mut index = KeyIndex::new(n_keys);
            let key = |a: i64| (0..n_keys as i64).map(|c| i(a + c)).collect::<Vec<_>>();
            assert_eq!(index.get_or_insert(key(1), 0), (0, true));
            assert_eq!(index.get_or_insert(key(2), 1), (1, true));
            assert_eq!(index.get_or_insert(key(1), 2), (0, false));
            assert_eq!(index.get(&key(2)), Some(1));
            assert_eq!(index.get(&key(3)), None);
            assert_eq!(index.key_of(1), Some(key(2)));
            assert_eq!(index.len(), 2);
        }
    }
}
