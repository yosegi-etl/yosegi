//! ベクトルの鍵で引く表（リファレンス 19.5）。
//! LOOKUP / 内側 FOREACH の key= にベクトルの列を書くと、等しい行ではなく、近い行を近い順に返す。
//! 近さはコサイン類似度（cosine 関数と同じ値）で、keep= の cosine という名前で受け取る。
//! key= のほかの列（等しさの鍵）は今までどおりハッシュテーブルで絞り、その中を全部比べる（総当たり）。

use std::borrow::Cow;

use datafusion::arrow::datatypes::Schema;
use datafusion::error::Result;
use datafusion::prelude::DataFrame;

use crate::expr::{cosine, dot, sq_norm};
use crate::group::SpillConfig;
use crate::lookup::{build_group, GroupTable, ReadCache};
use crate::parser::Lookup;
use crate::value::{Kind, Value};

/// keep= に書く、近さの名前
pub fn is_cosine(name: &str) -> bool {
    name.eq_ignore_ascii_case("cosine")
}

/// key= のうち、参照データの列がベクトルのものの番号（無ければ空）
pub fn vector_keys(spec: &Lookup, schema: &Schema) -> Vec<usize> {
    let is_vector = |col: &str| schema.field_with_name(col).is_ok_and(|f| matches!(Kind::of(f.data_type()), Kind::Vector(_)));
    (0..spec.key.len()).filter(|&i| is_vector(&spec.key[i].column)).collect()
}

/// 表に持つ形の指定: key= は等しさの鍵だけ、keep= は cosine を除いた列の後ろにベクトルの列を足す。
/// key= にベクトルの列が無ければ None
pub fn stored_spec(spec: &Lookup, schema: &Schema) -> Option<Lookup> {
    let &at = vector_keys(spec, schema).first()?;
    let mut stored = Lookup { order: Vec::new(), rows: None, firstrow: None, rows_to: None, ..spec.clone() };
    let vector = stored.key.remove(at).column;
    let keep: Vec<usize> = (0..spec.var.len()).filter(|&i| !is_cosine(&spec.var[i])).collect();
    stored.var = keep.iter().map(|&i| spec.var[i].clone()).chain([vector.clone()]).collect();
    stored.var_names = keep.iter().map(|&i| spec.var_names[i].clone()).chain([vector]).collect();
    Some(stored)
}

/// ベクトルを行の順にすき間なく並べたもの（行 r は data[r * dim..][..dim]）
/// search=approx で、索引（HNSW）を作るキーの行数。これより少ないキーは、全部比べる（索引を作る時間のほうが長い）
pub const ANN_MIN_ROWS: usize = 50_000;
/// HNSW の細かさ（1行から張る線の数）、索引を作るときと探すときに覚えておく候補の数
const ANN_M: usize = 16;
const ANN_EF_BUILD: usize = 200;
const ANN_EF_SEARCH: usize = 200;

/// HNSW に渡す距離: 長さ 1 にそろえたベクトルどうしの「1 − 内積」。
/// 同じベクトルどうしは計算の誤差で内積が 1 を少し超えるので、0 より小さくしない
#[derive(Clone, Copy, Default)]
struct OneMinusDot;

impl hnsw_rs::prelude::Distance<f32> for OneMinusDot {
    fn eval(&self, a: &[f32], b: &[f32]) -> f32 {
        (1.0 - dot(a, b) as f32).max(0.0)
    }
}

type Ann = hnsw_rs::prelude::Hnsw<'static, f32, OneMinusDot>;

/// search=approx で作った索引の統計
#[derive(Debug, Clone, Default)]
pub struct AnnInfo {
    /// 索引の数（キーごと）と、索引に入れた行
    pub indexes: usize,
    pub rows: usize,
    /// 行が少なく、全部比べることにしたキーの数
    pub small_keys: usize,
    /// 索引を作るのにかかった秒
    pub secs: f64,
}

/// 長さ 1 にそろえた写し
fn unit(v: &[f32], sq: f64) -> Vec<f32> {
    let k = (1.0 / sq.sqrt()) as f32;
    v.iter().map(|x| x * k).collect()
}

/// キー（行の範囲）ごとに、行の多いものの索引を作る
fn build_ann(flat: &Flat, ranges: Vec<std::ops::Range<usize>>, min_rows: usize, threads: usize) -> (std::collections::HashMap<usize, Ann>, AnnInfo) {
    use rayon::prelude::*;
    let started = std::time::Instant::now();
    let mut info = AnnInfo::default();
    let mut ann = std::collections::HashMap::new();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(threads.max(1)).build().expect("スレッドを作る");
    for range in ranges {
        let rows: Vec<usize> = range.clone().filter(|&r| flat.sq[r] > 0.0 && flat.sq[r].is_finite()).collect();
        if rows.len() < min_rows.max(2) {
            info.small_keys += 1;
            continue;
        }
        let index = Ann::new(ANN_M, rows.len(), 16, ANN_EF_BUILD, OneMinusDot);
        pool.install(|| {
            // 長さ 1 にそろえた写しを少しずつ作って入れる（索引は自分の写しを持つ）
            for part in rows.chunks(8192) {
                let units: Vec<Vec<f32>> = part.par_iter().map(|&r| unit(flat.vector(r), flat.sq[r])).collect();
                let data: Vec<(&[f32], usize)> = units.iter().zip(part).map(|(u, &r)| (u.as_slice(), r)).collect();
                index.parallel_insert_slice(&data);
            }
        });
        info.indexes += 1;
        info.rows += rows.len();
        ann.insert(range.start, index);
    }
    info.secs = started.elapsed().as_secs_f64();
    (ann, info)
}

/// search=approx の索引の、おおよそのバイト数（進み具合に出す目安。測った値ではない）。
/// 索引は、行ごとに、長さ 1 にそろえたベクトルの写し（dim × 4 バイト）と、近い行へのつながりを持つ。
/// つながりは、いちばん下の層で最大 2 × ANN_M 本、上の層の分を合わせて約 2.2 × ANN_M 本、1本 32 バイトくらいと見る
fn ann_bytes(rows: usize, dim: usize) -> usize {
    rows * (dim * 4 + 64 + ANN_M * 22 / 10 * 32)
}

struct Flat {
    dim: usize,
    data: Vec<f32>,
    /// 行ごとの、長さの2乗（NULL と長さ 0 のベクトルは 0。比べる相手にしない）
    sq: Vec<f64>,
}

impl Flat {
    fn vector(&self, r: usize) -> &[f32] {
        &self.data[r * self.dim..(r + 1) * self.dim]
    }
}

pub struct NearTable {
    /// 等しさの鍵 → 行（keep= の値。ディスクの索引のときは、後ろにベクトルが付く）
    pub group: GroupTable,
    /// 表に持つ形の指定（stored_spec）
    pub spec: Lookup,
    flat: Option<Flat>,
    /// search=approx の索引（キーの行の範囲の始まり → 索引。行の少ないキーの分は無い）
    ann: std::collections::HashMap<usize, Ann>,
    /// search=approx と書いてあれば、その統計（索引を1つも作らなかったときも Some）
    pub ann_info: Option<AnnInfo>,
    /// 統計: ベクトルの長さ
    pub dim: usize,
    /// 統計: ベクトルが NULL で、比べる相手にしなかった行
    pub null_rows: usize,
}

/// 見つかった1行: 近さと、keep= の値（cosine を除いた並び）
pub struct Hit<'a> {
    pub cosine: f64,
    pub values: Cow<'a, [Value]>,
}

impl Hit<'_> {
    /// keep= の並びの値にする（at 番目に近さを入れる）
    pub fn into_row(self, at: Option<usize>) -> Vec<Value> {
        let mut row = self.values.into_owned();
        if let Some(at) = at {
            row.insert(at, Value::Float(self.cosine));
        }
        row
    }
}

/// 近い順に limit 行までを選ぶ入れ物。行は、番号の小さい順に入れる
struct Top {
    limit: usize,
    items: Vec<(f64, usize)>,
    /// items がこの数になったら、limit 行に減らす
    cap: usize,
    /// 減らした後の、残した中でいちばん遠い近さ（これ以下の行は、もう入らない）
    floor: f64,
}

impl Top {
    fn new(limit: usize) -> Self {
        Top { limit, items: Vec::new(), cap: limit.saturating_mul(2).max(limit.saturating_add(64)), floor: f64::NEG_INFINITY }
    }

    #[inline]
    fn push(&mut self, c: f64, r: usize) {
        // 同じ近さなら先に入れた行（番号の小さい行）を残すので、floor と同じ近さの行は入れない
        if c <= self.floor {
            return;
        }
        if self.limit == 1 {
            // いちばん近い1行だけ
            self.items.clear();
            self.items.push((c, r));
            self.floor = c;
            return;
        }
        self.items.push((c, r));
        if self.items.len() >= self.cap {
            self.items.select_nth_unstable_by(self.limit, by_near);
            self.items.truncate(self.limit);
            self.floor = self.items.iter().map(|x| x.0).fold(f64::INFINITY, f64::min);
        }
    }

    fn finish(mut self) -> Vec<(f64, usize)> {
        top(&mut self.items, self.limit);
        self.items
    }
}

/// 入力の行をまとめて探すときの、一度に比べる入力の行数と、参照データの行数。
/// 入力の1行ごとに参照データの全部を読み直すと、メモリの読み込みが追いつかない（参照データが大きいと数倍遅くなる）。
/// 参照データを少しずつ区切り、その区切りを入力の何行かで続けて使う
const QUERY_CHUNK: usize = 128;
const BASE_BLOCK: usize = 256;

/// 近い順（同じ近さなら、読み込んだ順）
fn by_near(a: &(f64, usize), b: &(f64, usize)) -> std::cmp::Ordering {
    b.0.total_cmp(&a.0).then(a.1.cmp(&b.1))
}

impl NearTable {
    /// 表の行の値の名前（デバッガの表示用）
    pub fn columns(&self) -> Vec<String> {
        let n = self.spec.var.len() - self.flat.is_some() as usize;
        self.spec.var[..n].to_vec()
    }

    /// 等しさの鍵 key に該当する行のうち、ベクトル q に近いものを、近い順に limit 行まで返す。
    /// ベクトルが NULL・長さ 0 の行は相手にしない（q がそうなら、1行も返さない）
    pub fn nearest(&self, key: &[Value], q: &[f32], limit: usize, cache: &mut ReadCache) -> Result<Vec<Hit<'_>>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(flat) = &self.flat else {
            // ディスクの索引: 行の最後の値がベクトル
            let rows = self.group.get(key, cache)?;
            let mut scored: Vec<(f64, usize)> = Vec::with_capacity(rows.len());
            for (i, row) in rows.iter().enumerate() {
                if let Some(Value::Vector(v)) = row.last() {
                    if let Some(c) = cosine(q, v) {
                        scored.push((c, i));
                    }
                }
            }
            top(&mut scored, limit);
            return Ok(scored.into_iter().map(|(c, i)| Hit { cosine: c, values: Cow::Owned(rows[i][..rows[i].len() - 1].to_vec()) }).collect());
        };
        let qq = sq_norm(q);
        let score = |r: usize| -> Option<f64> {
            let norm = (qq * flat.sq[r]).sqrt();
            (norm > 0.0 && norm.is_finite()).then(|| (dot(q, &flat.data[r * flat.dim..(r + 1) * flat.dim]) / norm).clamp(-1.0, 1.0))
        };
        let range = self.group.range(key);
        // 近似: 索引で候補を選び、近さは正確に計算し直す
        if let Some(index) = self.ann.get(&range.start) {
            if qq <= 0.0 || !qq.is_finite() {
                return Ok(Vec::new());
            }
            let found = index.search(&unit(q, qq), limit, ANN_EF_SEARCH.max(limit.saturating_mul(2)));
            let mut scored: Vec<(f64, usize)> = found.into_iter().filter_map(|n| score(n.d_id).map(|c| (c, n.d_id))).collect();
            top(&mut scored, limit);
            return Ok(scored.into_iter().map(|x| self.hit(x)).collect());
        }
        let mut top = Top::new(limit);
        for r in range {
            if let Some(c) = score(r) {
                top.push(c, r);
            }
        }
        Ok(top.finish().into_iter().map(|x| self.hit(x)).collect())
    }

    /// nearest_many の結果の1行を、keep= の値にする
    pub fn hit(&self, (c, r): (f64, usize)) -> Hit<'_> {
        Hit { cosine: c, values: Cow::Borrowed(self.group.row(r)) }
    }

    /// 入力の行をまとめて探す（結果は nearest と同じ）。queries は入力の行ごとの（等しさの鍵, 探すベクトル）で、
    /// 鍵かベクトルが NULL の行は None。結果は行ごとの（近さ, 表の行の番号）。ディスクの索引なら None（1行ずつ探す）
    pub fn nearest_many(&self, queries: &[Option<(Vec<Value>, std::sync::Arc<[f32]>)>], limit: usize) -> Option<Vec<Vec<(f64, usize)>>> {
        // 索引があるときは、1行ずつ索引で探す
        if !self.ann.is_empty() {
            return None;
        }
        let flat = self.flat.as_ref()?;
        let mut tops: Vec<Top> = queries.iter().map(|_| Top::new(limit)).collect();
        let ranges: Vec<std::ops::Range<usize>> = queries.iter().map(|q| q.as_ref().map_or(0..0, |(key, _)| self.group.range(key))).collect();
        let qq: Vec<f64> = queries.iter().map(|q| q.as_ref().map_or(0.0, |(_, v)| sq_norm(v))).collect();
        // 比べる行の範囲（等しさの鍵のグループ）が同じ入力の行をまとめる
        let mut order: Vec<usize> = (0..queries.len()).filter(|&i| limit > 0 && !ranges[i].is_empty() && qq[i] > 0.0).collect();
        order.sort_by_key(|&i| (ranges[i].start, i));
        for same in order.chunk_by(|&a, &b| ranges[a] == ranges[b]) {
            let range = ranges[same[0]].clone();
            for chunk in same.chunks(QUERY_CHUNK) {
                let mut start = range.start;
                while start < range.end {
                    let end = (start + BASE_BLOCK).min(range.end);
                    for &i in chunk {
                        let (q, top) = (&queries[i].as_ref().expect("None は外した").1, &mut tops[i]);
                        for r in start..end {
                            let norm = (qq[i] * flat.sq[r]).sqrt();
                            if norm > 0.0 && norm.is_finite() {
                                top.push((dot(q, &flat.data[r * flat.dim..(r + 1) * flat.dim]) / norm).clamp(-1.0, 1.0), r);
                            }
                        }
                    }
                    start = end;
                }
            }
        }
        Some(tops.into_iter().map(Top::finish).collect())
    }
}

/// 近い順に並べ、limit 行までにする
fn top(scored: &mut Vec<(f64, usize)>, limit: usize) {
    if limit < scored.len() {
        scored.select_nth_unstable_by(limit, by_near);
        scored.truncate(limit);
    }
    scored.sort_unstable_by(by_near);
}

/// 参照データから、ベクトルの鍵で引く表を作る（stored は stored_spec の結果）
pub async fn build(source: DataFrame, stored: Lookup, schema: &Schema, spill: &SpillConfig, threads: usize) -> Result<NearTable> {
    build_with(source, stored, schema, spill, threads, ANN_MIN_ROWS).await
}

/// build の本体。ann_min_rows は、索引を作るキーの行数（テストで小さくする）
pub async fn build_with(source: DataFrame, stored: Lookup, schema: &Schema, spill: &SpillConfig, threads: usize, ann_min_rows: usize) -> Result<NearTable> {
    let vector = stored.var.last().expect("最後はベクトルの列");
    let dim = match schema.field_with_name(vector).map(|f| Kind::of(f.data_type())) {
        Ok(Kind::Vector(n)) => n,
        _ => unreachable!("stored_spec がベクトルの列を選んでいる"),
    };
    let mut group = build_group(source, &stored, spill, threads).await?;
    let mut null_rows = 0;
    // メモリの表なら、ベクトルを行から抜いて、すき間なく並べる（比べるのが速い）
    let flat = group.take_last_column().map(|vectors| {
        let mut flat = Flat { dim, data: Vec::with_capacity(vectors.len() * dim), sq: Vec::with_capacity(vectors.len()) };
        for v in vectors {
            match v {
                Value::Vector(v) if v.len() == dim => {
                    flat.sq.push(sq_norm(&v));
                    flat.data.extend_from_slice(&v);
                }
                _ => {
                    null_rows += 1;
                    flat.sq.push(0.0);
                    flat.data.resize(flat.data.len() + dim, 0.0);
                }
            }
        }
        flat
    });
    // search=approx: 行の多いキーの索引を作る（時間がかかるので、待ちを止めないスレッドで）
    let (flat, ann, ann_info) = match (stored.approx, flat) {
        (Some(true), Some(flat)) => {
            let ranges = group.ranges();
            // 索引の分を、作り始める前に見積もりに足す（作るのに時間がかかるので、その間も見えるように）
            let indexed: usize = ranges.iter().map(|r| r.len()).filter(|&n| n >= ann_min_rows.max(2)).sum();
            crate::progress::table_more_bytes(ann_bytes(indexed, dim));
            let (flat, ann, info) = tokio::task::spawn_blocking(move || {
                let (ann, info) = build_ann(&flat, ranges, ann_min_rows, threads);
                (flat, ann, info)
            })
            .await
            .map_err(|e| datafusion::error::DataFusionError::Execution(format!("索引を作る処理が止まりました: {e}")))?;
            (Some(flat), ann, Some(info))
        }
        (Some(true), None) => (None, Default::default(), Some(AnnInfo::default())),
        (_, flat) => (flat, Default::default(), None),
    };
    Ok(NearTable { group, spec: stored, flat, ann, ann_info, dim, null_rows })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 決まった手順で作った、ばらばらの向きのベクトル
    fn vectors(n: usize, dim: usize) -> Vec<f32> {
        let mut x = 12345u64;
        (0..n * dim)
            .map(|_| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((x >> 40) as f32 / (1u64 << 24) as f32) - 0.5
            })
            .collect()
    }

    #[test]
    fn 索引で探した結果は_全部比べた結果とほぼ同じになる() {
        let (n, dim) = (3000, 24);
        let data = vectors(n + 100, dim);
        let flat = Flat { dim, sq: (0..n).map(|r| sq_norm(&data[r * dim..(r + 1) * dim])).collect(), data: data[..n * dim].to_vec() };
        let (ann, info) = build_ann(&flat, vec![0..n], 1000, 4);
        assert_eq!((info.indexes, info.rows, info.small_keys), (1, n, 0));
        // 行の少ないキーには索引を作らない
        let (none, info) = build_ann(&flat, vec![0..n], n + 1, 4);
        assert!(none.is_empty() && info.small_keys == 1);

        let index = &ann[&0];
        let mut same = 0;
        for q in 0..100 {
            let v = &data[(n + q) * dim..(n + q + 1) * dim];
            let qq = sq_norm(v);
            let exact = (0..n).map(|r| (dot(v, flat.vector(r)) / (qq * flat.sq[r]).sqrt(), r)).max_by(|a, b| a.0.total_cmp(&b.0)).unwrap();
            let found = index.search(&unit(v, qq), 5, ANN_EF_SEARCH);
            assert_eq!(found.len(), 5);
            same += found.iter().any(|x| x.d_id == exact.1) as usize;
        }
        assert!(same >= 90, "100 件のうち、いちばん近い行が入っていたのは {same} 件");
    }
}
