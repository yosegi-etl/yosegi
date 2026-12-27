//! Parquet のデータセットの、行の更新（UPDATE 文。利用者の構想 2026-12-24）。
//!
//! 元の行には触れずに、**更新分をファイルの後ろに繋ぎ**、読むときに合わせる（merge-on-read）:
//!
//! ```text
//! 売上.parquet
//!   Row Group …          元の行（版 1）
//!   古い目次             （残る。読む側は、最後の目次しか見ない）
//!   更新分（版 2）       小さな Parquet が丸ごと入る。列は「行番号」と、変えた列だけ
//!   更新分（版 3）
//!   目次                 Row Group は元のものだけ。付加情報 yosegi.updates に、更新分の場所
//! ```
//!
//! - **ほかの道具（Spark・DuckDB など）からは、元の行（版 1）だけが見える。** 更新分は、ふつうの目次に載せないため
//!   （載せると、更新の行が余分な行として見えて、件数も中身も狂う）
//! - 更新の行は、変える行の**行番号**（データセットの中で 0 から数えた番号）を持つ。変えない列は、更新分に入れない
//!   （「NULL に変えた」と「変えていない」は、列があるかどうかで見分けられる）
//! - 版は、更新するたびに 1 つ増える（最初の更新が版 2）。読むときに版を選べば、その時点の姿になる
//! - 足すのは src/append.rs の仕組み（途中の印 .rollback・後ろの排他・失敗したら元の長さに切り詰め）。
//!   APPEND で行を足しても、付加情報はそのまま引き継がれる。OUTPUT で書き直すと、版は無くなる（版 1 に戻る）

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::arrow::array::{Array, ArrayRef, Int64Array, UInt32Array};
use datafusion::arrow::compute::{interleave, sort_to_indices, take};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use datafusion::parquet::file::properties::WriterProperties;

use crate::append::Append;

fn err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

/// 目次の付加情報の名前: 更新分の一覧（JSON）
pub const UPDATES_KEY: &str = "yosegi.updates";
/// 更新分の中の、行番号の列の名前
pub const ROW_COLUMN: &str = "__yosegi_row";

/// 更新分の中の Row Group 1つの行の数。読むときは、行番号の範囲が重なる Row Group だけを読む（小さいほど、無駄に読む行が減る）
const SEGMENT_GROUP_ROWS: usize = 64 * 1024;

/// 更新分1つ
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    /// 版（最初の更新が 2）
    pub version: u32,
    /// ファイルの中の位置と長さ（バイト）
    pub offset: u64,
    pub length: u64,
    /// 更新した行の数
    pub rows: u64,
    /// 変えた列
    pub columns: Vec<String>,
    /// 行を消した分か（DELETE 文。列は持たず、消した行の行番号だけ）
    pub deleted: bool,
    /// 行を足した印か（INSERT 文。足した行は、ふつうの Row Group としてファイルに入っている。ここには、中身は無い:
    /// offset は、足した最初の行の行番号。length は 0。rows は、足した行の数）。前の版を読むときは、この行番号から後ろを読まない
    pub inserted: bool,
}

/// 目次に書いてある、更新分の一覧（版の順）
pub fn list(metadata: &ParquetMetaData) -> Result<Vec<Update>> {
    let Some(text) = metadata.file_metadata().key_value_metadata().into_iter().flatten().find(|kv| kv.key == UPDATES_KEY).and_then(|kv| kv.value.as_deref()) else {
        return Ok(Vec::new());
    };
    let bad = || err(format!("更新分の一覧（{UPDATES_KEY}）を読めません"));
    let value: serde_json::Value = serde_json::from_str(text).map_err(|_| bad())?;
    value
        .as_array()
        .ok_or_else(bad)?
        .iter()
        .map(|u| {
            let number = |name: &str| u.get(name).and_then(serde_json::Value::as_u64);
            let columns = u.get("columns")?.as_array()?.iter().map(|c| c.as_str().map(str::to_string)).collect::<Option<Vec<_>>>()?;
            Some(Update { version: u32::try_from(number("version")?).ok()?, offset: number("offset")?, length: number("length")?, rows: number("rows")?, columns, deleted: u.get("deleted").and_then(serde_json::Value::as_bool).unwrap_or(false), inserted: u.get("inserted").and_then(serde_json::Value::as_bool).unwrap_or(false) })
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(bad)
}

/// 更新分の一覧を、付加情報に書く形（JSON）にする
fn to_text(updates: &[Update]) -> String {
    let items: Vec<serde_json::Value> = updates.iter().map(|u| serde_json::json!({ "version": u.version, "offset": u.offset, "length": u.length, "rows": u.rows, "columns": u.columns, "deleted": u.deleted, "inserted": u.inserted })).collect();
    serde_json::Value::Array(items).to_string()
}

/// INSERT 文で rows 行を足したことを、新しい版として、更新分の一覧（old のもの）に足した形（目次の付加情報に書く名前と値）と、その版
pub fn with_insert(old: &ParquetMetaData, rows: u64) -> Result<((&'static str, String), u32)> {
    let mut updates = list(old)?;
    let version = updates.last().map_or(2, |u| u.version + 1);
    let start: i64 = old.row_groups().iter().map(|g| g.num_rows()).sum();
    updates.push(Update { version, offset: start as u64, length: 0, rows, columns: Vec::new(), deleted: false, inserted: true });
    Ok(((UPDATES_KEY, to_text(&updates)), version))
}

/// ファイルの、更新分の一覧
pub fn list_of(path: &Path) -> Result<Vec<Update>> {
    let file = crate::append::Readable::open(path).map_err(|e| err(format!("{} を開けません: {e}", path.display())))?;
    list(&ParquetMetaDataReader::new().parse_and_finish(&file)?)
}

/// 更新分を1つ繋ぐ。rows は変える行の行番号、values は変えた列（rows と同じ行数。列の名前と型は、元の列と同じ）。
/// 同じ行番号が2回あれば、後のものが勝つ。返すのは、できた版
pub fn append(path: &Path, rows: &Int64Array, values: &RecordBatch) -> Result<u32> {
    if rows.len() != values.num_rows() {
        return Err(err(format!("{}: 更新の行番号と値の数が合いません", path.display())));
    }
    append_segment(path, rows, &values.schema(), values.columns(), false)
}

/// 行を消した分を1つ繋ぐ（DELETE 文）。rows は消す行の行番号。元の行はファイルに残り、前の版を選べば読める。返すのは、できた版
pub fn append_delete(path: &Path, rows: &Int64Array) -> Result<u32> {
    append_segment(path, rows, &Schema::empty(), &[], true)
}

fn append_segment(path: &Path, rows: &Int64Array, value_schema: &Schema, value_columns: &[ArrayRef], deleted: bool) -> Result<u32> {
    append_parts(path, &[Part { rows: rows.clone(), schema: Arc::new(value_schema.clone()), columns: value_columns.to_vec(), deleted }])
}

/// 1つの版に入れる分（更新した行と値、または、消した行）
struct Part {
    rows: Int64Array,
    schema: SchemaRef,
    columns: Vec<ArrayRef>,
    deleted: bool,
}

/// いくつかの分を、1つの版として繋ぐ（1つのステップの UPDATE と DELETE は、同じ版になる）
fn append_parts(path: &Path, parts: &[Part]) -> Result<u32> {
    let shown = path.display();
    let (append, mut tail, mut at) = Append::begin_raw(path)?;
    let old = append.old();
    let mut updates = list(old)?;
    let version = updates.last().map_or(2, |u| u.version + 1);
    for Part { rows, schema: value_schema, columns: value_columns, deleted } in parts {
    let deleted = *deleted;
    let base = datafusion::parquet::arrow::parquet_to_arrow_schema(old.file_metadata().schema_descr(), old.file_metadata().key_value_metadata())?;
    let total: i64 = old.row_groups().iter().map(|g| g.num_rows()).sum();
    for field in value_schema.fields() {
        let Ok(original) = base.field_with_name(field.name()) else {
            return Err(err(format!("{shown}: 列「{}」が、データセットにありません（UPDATE で変えられるのは、今ある列だけ）", field.name())));
        };
        if original.data_type() != field.data_type() {
            return Err(err(format!("{shown}: 列「{}」の型が、データセットの列と違います（データセット: {}、更新: {}）", field.name(), original.data_type(), field.data_type())));
        }
    }
    if let Some(bad) = rows.iter().flatten().find(|r| *r < 0 || *r >= total) {
        return Err(err(format!("{shown}: 行番号 {bad} の行は、ありません（行は {total} 行）")));
    }
    if rows.null_count() > 0 {
        return Err(err(format!("{shown}: 行番号の無い行は、更新できません")));
    }
    // 行番号の順に並べ、同じ行番号は後のものだけを残す
    let order = sort_to_indices(rows, None, None)?;
    let mut keep: Vec<u32> = Vec::with_capacity(order.len());
    for &i in order.values() {
        match keep.last_mut() {
            Some(last) if rows.value(*last as usize) == rows.value(i as usize) => *last = (*last).max(i),
            _ => keep.push(i),
        }
    }
    let keep = UInt32Array::from(keep);
    let mut fields = vec![Field::new(ROW_COLUMN, DataType::Int64, false)];
    fields.extend(value_schema.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)));
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let mut columns: Vec<ArrayRef> = vec![take(rows, &keep, None)?];
    for column in value_columns {
        columns.push(take(column, &keep, None)?);
    }
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    // 更新分は、小さな Parquet として丸ごと書く（位置は、その中で 0 から）
    let mut segment: Vec<u8> = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut segment, schema, Some(WriterProperties::builder().set_max_row_group_row_count(Some(SEGMENT_GROUP_ROWS)).build()))?;
    writer.write(&batch)?;
    writer.close()?;
    tail.write_all(&segment)?;
    updates.push(Update { version, offset: at, length: segment.len() as u64, rows: batch.num_rows() as u64, columns: value_schema.fields().iter().map(|f| f.name().clone()).collect(), deleted, inserted: false });
    at += segment.len() as u64;
    }
    append.commit_with(tail, &[], Some((UPDATES_KEY, to_text(&updates))))?;
    Ok(version)
}

/// ファイルの中の、更新分1つの部分（小さな Parquet）を、1つのファイルとして読む
struct Slice {
    file: Arc<crate::append::Readable>,
    offset: u64,
    length: u64,
}

impl datafusion::parquet::file::reader::Length for Slice {
    fn len(&self) -> u64 {
        self.length
    }
}

impl datafusion::parquet::file::reader::ChunkReader for Slice {
    type T = std::io::Take<<crate::append::Readable as datafusion::parquet::file::reader::ChunkReader>::T>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        use std::io::Read;
        Ok(self.file.get_read(self.offset + start)?.take(self.length.saturating_sub(start)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<Bytes> {
        self.file.get_bytes(self.offset + start, length)
    }
}

/// 小さい更新分（行がこれより少ないもの）は、開いたときにメモリに読んでおく（読むたびに開き直す手間のほうが大きいため）
const SMALL_SEGMENT_ROWS: u64 = 64 * 1024;
/// メモリに読んでおく小さい更新分の、行の数の合計の上限（これを超えた分は、小さくても、読むたびに前から読む）
const SMALL_TOTAL_ROWS: u64 = 1024 * 1024;

/// 読むときに元の行に重ねる、更新分の一覧（選んだ版まで）。
/// 更新分は行番号の順に書いてあるので、元の行を前から読むのに合わせて、更新分も前から読んで突き合わせる（Merger）。
/// 大きい更新分は、メモリに展開しない（持つのは、今読んでいる行のまとまり1つだけ）。小さい更新分だけ、丸ごとメモリに持つ。
/// どちらも、同じ突き合わせで重ねる（古い版から順に当てるので、後の版が勝つ）
pub struct Overlay {
    /// 重ねた版（更新が無ければ 1）
    pub version: u32,
    path: std::path::PathBuf,
    /// 重ねる更新分（古い版から。後のものが勝つ）と、小さい更新分ならその中身（0 番の列が行番号）
    segments: Vec<(Update, Option<RecordBatch>)>,
    /// 列の名前 → その列の更新が当たっている Row Group の印（調べたものを覚えておく）
    touched: std::sync::Mutex<HashMap<String, Vec<bool>>>,
    /// 選んだ版より後で足した行（INSERT）の、最初の行番号。ここから後ろの行は、読まない（最新を読むときは None）
    limit: Option<i64>,
}

impl Overlay {
    /// path の更新分のうち、version 以下のもの（None なら最新まで）を重ねる用意をする（読むのは目次だけ）
    pub fn load(path: &Path, version: Option<u32>) -> Result<Overlay> {
        let file = crate::append::Readable::open(path).map_err(|e| err(format!("{} を開けません: {e}", path.display())))?;
        let updates = list(&ParquetMetaDataReader::new().parse_and_finish(&file)?)?;
        if let Some(v) = version {
            let last = updates.last().map_or(1, |u| u.version);
            if v < 1 || v > last {
                return Err(err(format!("{}: 版 {v} はありません（ある版は 1 〜 {last}）", path.display())));
            }
        }
        let limit = version.and_then(|v| updates.iter().filter(|u| u.inserted && u.version > v).map(|u| u.offset as i64).min());
        let mut overlay = Overlay { version: 1, path: path.to_path_buf(), segments: Vec::new(), touched: Default::default(), limit };
        let file = Arc::new(file);
        let mut small_rows = 0u64;
        for update in updates.into_iter().filter(|u| version.is_none_or(|v| u.version <= v)) {
            overlay.version = update.version;
            // 行を足した印: 重ねる中身は無い
            if update.inserted {
                continue;
            }
            // 小さい更新分は、ここで丸ごと読んでおく
            let mut loaded = None;
            if update.rows < SMALL_SEGMENT_ROWS && small_rows + update.rows <= SMALL_TOTAL_ROWS {
                small_rows += update.rows;
                let builder = overlay.reader(&file, &update)?;
                let schema = builder.schema().clone();
                let batches = builder.build()?.collect::<std::result::Result<Vec<_>, _>>()?;
                loaded = Some(datafusion::arrow::compute::concat_batches(&schema, &batches)?);
            }
            overlay.segments.push((update, loaded));
        }
        Ok(overlay)
    }

    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    /// 重ねる更新分の行の数と、消した行の数（統計に出す）
    pub fn counts(&self) -> (u64, u64) {
        let rows = |deleted: bool| self.segments.iter().filter(|(u, _)| u.deleted == deleted).map(|(u, _)| u.rows).sum();
        (rows(false), rows(true))
    }

    fn open(&self) -> Result<Arc<crate::append::Readable>> {
        Ok(Arc::new(crate::append::Readable::open(&self.path).map_err(|e| err(format!("{} を開けません: {e}", self.path.display())))?))
    }

    fn reader(&self, file: &Arc<crate::append::Readable>, update: &Update) -> Result<ParquetRecordBatchReaderBuilder<Slice>> {
        Ok(ParquetRecordBatchReaderBuilder::try_new(Slice { file: file.clone(), offset: update.offset, length: update.length })?.with_batch_size(8192))
    }

    /// column の更新が当たっている Row Group の印（starts は、Row Group ごとの最初の行番号）。
    /// 更新分の行番号の列だけを、前から読んで調べる（メモリには持たない）
    fn touched_groups(&self, column: &str, starts: &[i64]) -> Result<Vec<bool>> {
        if let Some(known) = self.touched.lock().expect("更新の当たりのロック").get(column) {
            return Ok(known.clone());
        }
        let mut touched = vec![false; starts.len()];
        let mut file = None;
        let mut mark = |rows: &Int64Array| {
            for row in rows.values() {
                let g = starts.partition_point(|s| s <= row);
                if g > 0 {
                    touched[g - 1] = true;
                }
            }
        };
        let bad = || err(format!("{}: 更新分の行番号を読めません", self.path.display()));
        for (update, loaded) in self.segments.iter().filter(|(u, _)| !u.deleted && u.columns.iter().any(|c| c == column)) {
            if let Some(batch) = loaded {
                mark(batch.column(0).as_any().downcast_ref::<Int64Array>().ok_or_else(bad)?);
                continue;
            }
            let file = match &file {
                Some(f) => f,
                None => file.insert(self.open()?),
            };
            let builder = self.reader(file, update)?;
            let mask = datafusion::parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), [0]);
            for batch in builder.with_projection(mask).build()? {
                let batch = batch?;
                mark(batch.column(0).as_any().downcast_ref::<Int64Array>().ok_or_else(bad)?);
            }
        }
        drop(mark);
        self.touched.lock().expect("更新の当たりのロック").insert(column.to_string(), touched.clone());
        Ok(touched)
    }

    /// 行番号が from 以上 to 未満の元の行に、更新分を突き合わせるもの。columns は、読む列（これに無い列の更新は、読まない）
    pub fn merger(&self, columns: &[String], from: i64, to: i64) -> Result<Merger> {
        let mut cursors = Vec::new();
        let mut file = None;
        for (update, loaded) in &self.segments {
            if !update.deleted && !update.columns.iter().any(|c| columns.contains(c)) {
                continue;
            }
            // 小さい更新分: メモリにある中身を、そのまま突き合わせる（読む列だけにする）
            if let Some(batch) = loaded {
                let schema = batch.schema();
                let keep: Vec<usize> = (0..schema.fields().len()).filter(|i| *i == 0 || columns.contains(schema.field(*i).name())).collect();
                cursors.push(Cursor { reader: None, batch: Some(batch.project(&keep)?), at: 0, names: keep.iter().skip(1).map(|i| schema.field(*i).name().clone()).collect(), deleted: update.deleted });
                continue;
            }
            let file = match &file {
                Some(f) => f,
                None => file.insert(self.open()?),
            };
            let builder = self.reader(file, update)?;
            // 読む列: 行番号（0 番）と、読む列のうち、この更新分が持っているもの
            let schema = builder.schema().clone();
            let keep: Vec<usize> = (0..schema.fields().len()).filter(|i| *i == 0 || columns.contains(schema.field(*i).name())).collect();
            let mask = datafusion::parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), keep.iter().copied());
            // 更新分の中の Row Group のうち、行番号の範囲が重なるものだけを読む（行番号の順に書いてあり、統計に最小・最大がある）
            let groups: Vec<usize> = builder
                .metadata()
                .row_groups()
                .iter()
                .enumerate()
                .filter(|(_, g)| match g.column(0).statistics() {
                    Some(datafusion::parquet::file::statistics::Statistics::Int64(s)) => s.max_opt().is_none_or(|max| *max >= from) && s.min_opt().is_none_or(|min| *min < to),
                    _ => true,
                })
                .map(|(i, _)| i)
                .collect();
            let reader = builder.with_projection(mask).with_row_groups(groups).build()?;
            cursors.push(Cursor { reader: Some(reader), batch: None, at: 0, names: keep.iter().skip(1).map(|i| schema.field(*i).name().clone()).collect(), deleted: update.deleted });
        }
        Ok(Merger { cursors, path: self.path.clone() })
    }
}

/// 更新分1つを、行番号の順に前から読んでいる所
struct Cursor {
    /// ファイルから前から読む更新分なら、その読み手。メモリにある小さい更新分なら None（batch が全部）
    reader: Option<datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
    /// 今読んでいる行のまとまり（0 番の列が行番号）と、その中の位置
    batch: Option<RecordBatch>,
    at: usize,
    /// batch の 1 番からの列の名前
    names: Vec<String>,
    deleted: bool,
}

impl Cursor {
    /// 今の行のまとまり（読み終えていれば次を読む）。もう無ければ None
    fn current(&mut self) -> Result<Option<(RecordBatch, Int64Array)>> {
        loop {
            if let Some(batch) = &self.batch {
                if self.at < batch.num_rows() {
                    let rows = batch.column(0).as_any().downcast_ref::<Int64Array>().ok_or_else(|| err("更新分の行番号を読めません".to_string()))?.clone();
                    return Ok(Some((batch.clone(), rows)));
                }
            }
            match self.reader.as_mut().and_then(|r| r.next()) {
                Some(batch) => {
                    self.batch = Some(batch?);
                    self.at = 0;
                }
                None => return Ok(None),
            }
        }
    }
}

/// 元の行（行番号の順に来る）に、更新分を突き合わせて重ねる
pub struct Merger {
    cursors: Vec<Cursor>,
    path: std::path::PathBuf,
}

impl Merger {
    /// 元の行のまとまり batch（rows は、その行の行番号。小さい順）に、更新分を重ねる。
    /// 返すのは、重ねた行と、残っている行の印（この中に消した行が無ければ None）
    pub fn apply(&mut self, batch: &RecordBatch, rows: &Int64Array) -> Result<(RecordBatch, Option<datafusion::arrow::array::BooleanArray>)> {
        let n = rows.len();
        if n == 0 || self.cursors.is_empty() {
            return Ok((batch.clone(), None));
        }
        let numbers = rows.values();
        let (lo, hi) = (numbers[0], numbers[n - 1]);
        if numbers.windows(2).any(|w| w[0] >= w[1]) {
            return Err(err(format!("{}: 行番号が順に並んでいません", self.path.display())));
        }
        // 行番号 → この行のまとまりの中の位置（続き番号なら引き算。飛んでいれば探す）
        let dense = hi - lo == n as i64 - 1;
        let position = |row: i64| if dense { Some((row - lo) as usize) } else { numbers.binary_search(&row).ok() };
        let schema = batch.schema();
        // 列ごと: 値を取ってくる元（0 番が元の列、1 番からが更新分）と、行ごとの (元の番号, その中の位置)。更新が当たった列だけ作る
        let mut sources: Vec<Vec<ArrayRef>> = batch.columns().iter().map(|c| vec![c.clone()]).collect();
        let mut picks: Vec<Option<Vec<(usize, usize)>>> = vec![None; batch.num_columns()];
        let mut dead: Option<Vec<bool>> = None;
        for cursor in &mut self.cursors {
            let targets: Vec<Option<usize>> = cursor.names.iter().map(|name| schema.index_of(name).ok()).collect();
            while let Some((segment, numbers_in)) = cursor.current()? {
                let values = numbers_in.values();
                // lo より前の行は、もう来ない（読み飛ばした Row Group の行）
                let a = cursor.at + values[cursor.at..].partition_point(|r| *r < lo);
                let b = a + values[a..].partition_point(|r| *r <= hi);
                for (i, target) in targets.iter().enumerate() {
                    let Some(c) = target else { continue };
                    if a == b {
                        break;
                    }
                    sources[*c].push(segment.column(i + 1).slice(a, b - a));
                    let source = sources[*c].len() - 1;
                    let pick = picks[*c].get_or_insert_with(|| (0..n).map(|i| (0, i)).collect());
                    for k in a..b {
                        if let Some(at) = position(values[k]) {
                            pick[at] = (source, k - a);
                        }
                    }
                }
                if cursor.deleted {
                    for k in a..b {
                        if let Some(at) = position(values[k]) {
                            dead.get_or_insert_with(|| vec![false; n])[at] = true;
                        }
                    }
                }
                cursor.at = b;
                if b < values.len() {
                    break; // 続きは、hi より後の行
                }
            }
        }
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
        for ((column, sources), pick) in batch.columns().iter().zip(&sources).zip(&picks) {
            columns.push(match pick {
                None => column.clone(),
                Some(pick) => {
                    let sources: Vec<&dyn Array> = sources.iter().map(|a| a.as_ref()).collect();
                    interleave(&sources, pick)?
                }
            });
        }
        let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(n));
        let alive = dead.map(|d| d.into_iter().map(|x| Some(!x)).collect());
        Ok((RecordBatch::try_new_with_options(schema, columns, &options)?, alive))
    }
}

// ───────────── 重ねて読む（STREAM・LOOKUP・エディタの表示） ─────────────

/// DataFusion のふつうの Parquet の読み込みと同じ型にそろえる（文字列・バイト列は、View の型）
fn view_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        other => other.clone(),
    }
}

/// 更新分を重ねて読む表。with_rows なら、最後に行番号の列（ROW_COLUMN）が付く（UPDATE 文が、どの行かを覚えるのに使う）
#[derive(Debug)]
struct UpdatedTable {
    path: std::path::PathBuf,
    /// ファイルの列（ファイルに書いてある型のまま）
    base: SchemaRef,
    /// 読んだ人に見せる列（base の型を view_type でそろえ、with_rows なら行番号を足したもの）
    schema: SchemaRef,
    overlay: Arc<Overlay>,
    /// ファイルの目次（Row Group の統計で読み飛ばすのに使う）
    meta: Arc<ParquetMetaData>,
    /// 読む Row Group（parallel=rowgroup）。None なら全部
    groups: Option<Vec<usize>>,
    /// 条件と Row Group の統計で読み飛ばした Row Group の数（実行計画を作ったときに入る）
    pruned: Arc<std::sync::atomic::AtomicUsize>,
}

/// Row Group の統計（最小値・最大値・NULL の数）を、DataFusion の読み飛ばしの仕組みに渡す
struct GroupStats<'a> {
    meta: &'a ParquetMetaData,
    base: &'a Schema,
}

impl GroupStats<'_> {
    fn converter(&self, column: &datafusion::common::Column) -> Option<datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter<'_>> {
        datafusion::parquet::arrow::arrow_reader::statistics::StatisticsConverter::try_new(&column.name, self.base, self.meta.file_metadata().schema_descr()).ok()
    }
}

impl datafusion::common::pruning::PruningStatistics for GroupStats<'_> {
    fn min_values(&self, column: &datafusion::common::Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_mins(self.meta.row_groups()).ok()
    }
    fn max_values(&self, column: &datafusion::common::Column) -> Option<ArrayRef> {
        self.converter(column)?.row_group_maxes(self.meta.row_groups()).ok()
    }
    fn num_containers(&self) -> usize {
        self.meta.num_row_groups()
    }
    fn null_counts(&self, column: &datafusion::common::Column) -> Option<ArrayRef> {
        Some(Arc::new(self.converter(column)?.row_group_null_counts(self.meta.row_groups()).ok()?))
    }
    fn row_counts(&self) -> Option<ArrayRef> {
        Some(Arc::new(datafusion::arrow::array::UInt64Array::from(self.meta.row_groups().iter().map(|g| g.num_rows() as u64).collect::<Vec<_>>())))
    }
    fn contained(&self, _: &datafusion::common::Column, _: &std::collections::HashSet<datafusion::common::ScalarValue>) -> Option<datafusion::arrow::array::BooleanArray> {
        None
    }
}

impl UpdatedTable {
    /// 条件 filters と Row Group の統計から、読まなくてよい Row Group の印を作る。
    /// 統計は元の値のものなので、**条件が見る列に更新が当たっている Row Group は、読み飛ばさない**
    /// （消した行は、どのみち出さないので、読み飛ばしてよい）
    fn prunable(&self, state: &dyn datafusion::catalog::Session, filters: &[datafusion::logical_expr::Expr]) -> Vec<bool> {
        let n = self.meta.num_row_groups();
        let mut skip = vec![false; n];
        let mut starts = Vec::with_capacity(n);
        let mut at = 0i64;
        for g in self.meta.row_groups() {
            starts.push(at);
            at += g.num_rows();
        }
        let Ok(df_schema) = datafusion::common::DFSchema::try_from(self.schema.as_ref().clone()) else { return skip };
        let stats = GroupStats { meta: &self.meta, base: &self.base };
        for filter in filters {
            // 読み飛ばせるかどうか分からない条件は、使わない（読んでから、上で見る）
            let Ok(expr) = state.create_physical_expr(filter.clone(), &df_schema) else { continue };
            let Ok(predicate) = datafusion::physical_optimizer::pruning::PruningPredicate::try_new(expr, self.schema.clone()) else { continue };
            let Ok(may_match) = predicate.prune(&stats) else { continue };
            let mut touched = vec![false; n];
            for column in filter.column_refs() {
                // 当たりを調べられなければ、読み飛ばさない
                let hits = self.overlay.touched_groups(&column.name, &starts).unwrap_or_else(|_| vec![true; n]);
                for (t, hit) in touched.iter_mut().zip(hits) {
                    *t |= hit;
                }
            }
            for g in 0..n {
                skip[g] |= !may_match[g] && !touched[g];
            }
        }
        skip
    }
}

/// 更新分を重ねて読むファイル（開いて、更新分をメモリに展開したもの）。Row Group を選んで、何度でも読める
pub struct Source {
    path: std::path::PathBuf,
    base: SchemaRef,
    schema: SchemaRef,
    overlay: Arc<Overlay>,
    meta: Arc<ParquetMetaData>,
}

impl Source {
    /// path を、version の時点の姿（None なら最新）で読む用意をする。with_rows なら、行番号の列を付ける
    pub fn open(path: &Path, version: Option<u32>, with_rows: bool) -> Result<Source> {
        let file = crate::append::Readable::open(path).map_err(|e| err(format!("{} を開けません: {e}", path.display())))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let base: SchemaRef = builder.schema().clone();
        let mut fields: Vec<Field> = base.fields().iter().map(|f| f.as_ref().clone().with_data_type(view_type(f.data_type()))).collect();
        if with_rows {
            fields.push(Field::new(ROW_COLUMN, DataType::Int64, false));
        }
        let overlay = Arc::new(Overlay::load(path, version)?);
        Ok(Source { path: path.to_path_buf(), base, schema: Arc::new(Schema::new(fields)), overlay, meta: builder.metadata().clone() })
    }

    /// Row Group の数
    pub fn row_groups(&self) -> usize {
        self.meta.num_row_groups()
    }

    /// 重ねる更新分の行の数と、消した行の数、重ねた版
    pub fn counts(&self) -> (u64, u64) {
        self.overlay.counts()
    }

    /// 重ねた版（更新分が無ければ 1）
    pub fn version(&self) -> u32 {
        self.overlay.version
    }

    /// groups の Row Group だけ（None なら全部）を読む DataFrame と、読み飛ばした Row Group の数の入れ物
    pub fn read(&self, ctx: &datafusion::prelude::SessionContext, groups: Option<Vec<usize>>) -> Result<(datafusion::prelude::DataFrame, Arc<std::sync::atomic::AtomicUsize>)> {
        let pruned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // 選んだ版より後で足した行（INSERT）は、Row Group ごと読まない（足した行は、いつも新しい Row Group に入る）
        let groups = match self.overlay.limit {
            Some(limit) => {
                let mut start = 0i64;
                let mut before = Vec::new();
                for (g, group) in self.meta.row_groups().iter().enumerate() {
                    if start < limit {
                        before.push(g);
                    }
                    start += group.num_rows();
                }
                Some(match groups {
                    Some(wanted) => wanted.into_iter().filter(|g| before.contains(g)).collect(),
                    None => before,
                })
            }
            None => groups,
        };
        let table = UpdatedTable { path: self.path.clone(), base: self.base.clone(), schema: self.schema.clone(), overlay: self.overlay.clone(), meta: self.meta.clone(), groups, pruned: pruned.clone() };
        Ok((ctx.read_table(Arc::new(table))?, pruned))
    }
}

impl std::fmt::Debug for Overlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Overlay(版 {})", self.version)
    }
}

/// path を、version の時点の姿（None なら最新）で読む。with_rows なら、行番号の列を付ける
pub fn read(ctx: &datafusion::prelude::SessionContext, path: &Path, version: Option<u32>, with_rows: bool) -> Result<datafusion::prelude::DataFrame> {
    Ok(Source::open(path, version, with_rows)?.read(ctx, None)?.0)
}

#[async_trait::async_trait]
impl datafusion::catalog::TableProvider for UpdatedTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    // 条件は、Row Group を読み飛ばすのにだけ使う（行ごとの判定は、更新分を重ねた後の値で、エンジンが上で見る）
    fn supports_filters_pushdown(&self, filters: &[&datafusion::logical_expr::Expr]) -> Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        Ok(vec![datafusion::logical_expr::TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let columns = projection.cloned().unwrap_or(all);
        let schema: SchemaRef = Arc::new(self.schema.project(&columns)?);
        let skip = self.prunable(state, filters);
        let wanted: Vec<usize> = self.groups.clone().unwrap_or_else(|| (0..skip.len()).collect());
        let groups: Vec<usize> = wanted.iter().copied().filter(|g| !skip.get(*g).copied().unwrap_or(false)).collect();
        self.pruned.store(wanted.len() - groups.len(), std::sync::atomic::Ordering::Relaxed);
        // 読む行番号の範囲（更新分のうち、ここに重なる所だけを読む）
        let mut at = 0i64;
        let mut range: Option<(i64, i64)> = None;
        for (g, group) in self.meta.row_groups().iter().enumerate() {
            if groups.contains(&g) {
                range = Some((range.map_or(at, |r| r.0), at + group.num_rows()));
            }
            at += group.num_rows();
        }
        let names: Vec<String> = self.base.fields().iter().map(|f| f.name().clone()).collect();
        let part = UpdatedStream { path: self.path.clone(), n_base: self.base.fields().len(), schema: schema.clone(), columns, overlay: self.overlay.clone(), groups, range: range.unwrap_or((0, 0)), names };
        Ok(Arc::new(datafusion::physical_plan::streaming::StreamingTableExec::try_new(schema, vec![Arc::new(part)], None, Vec::new(), false, None)?))
    }
}

#[derive(Debug)]
struct UpdatedStream {
    path: std::path::PathBuf,
    /// ファイルの列の数（これと同じ番号の列は、行番号）
    n_base: usize,
    /// 出す列
    schema: SchemaRef,
    /// 出す列の番号（表の列の番号）
    columns: Vec<usize>,
    overlay: Arc<Overlay>,
    /// 読む Row Group
    groups: Vec<usize>,
    /// 読む行番号の範囲（以上・未満）
    range: (i64, i64),
    /// ファイルの列の名前
    names: Vec<String>,
}

impl datafusion::physical_plan::streaming::PartitionStream for UpdatedStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::physical_plan::SendableRecordBatchStream {
        use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
        use datafusion::parquet::arrow::{ProjectionMask, RowNumber};
        let mut builder = datafusion::physical_plan::stream::RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = builder.tx();
        let (path, n_base, schema, columns, overlay, groups) = (self.path.clone(), self.n_base, self.schema.clone(), self.columns.clone(), self.overlay.clone(), self.groups.clone());
        let (range, names) = (self.range, self.names.clone());
        builder.spawn_blocking(move || {
            let file = crate::append::Readable::open(&path).map_err(|e| err(format!("{} を開けません: {e}", path.display())))?;
            let row_number = Arc::new(Field::new(ROW_COLUMN, DataType::Int64, false).with_extension_type(RowNumber));
            let options = ArrowReaderOptions::new().with_virtual_columns(vec![row_number])?;
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)?;
            // ファイルから読む列（番号の順）
            let mut wanted: Vec<usize> = columns.iter().copied().filter(|c| *c < n_base).collect();
            wanted.sort_unstable();
            wanted.dedup();
            let mask = ProjectionMask::roots(reader.parquet_schema(), wanted.iter().copied());
            let wanted_names: Vec<String> = wanted.iter().map(|c| names[*c].clone()).collect();
            let mut merger = overlay.merger(&wanted_names, range.0, range.1)?;
            for batch in reader.with_projection(mask).with_row_groups(groups).build()? {
                let batch = batch?;
                // 最後の列が行番号
                let rows = batch.column(batch.num_columns() - 1).as_any().downcast_ref::<Int64Array>().ok_or_else(|| err(format!("{}: 行番号を読めません", path.display())))?.clone();
                let read = batch.project(&(0..wanted.len()).collect::<Vec<_>>())?;
                let (merged, alive) = merger.apply(&read, &rows)?;
                let mut out: Vec<ArrayRef> = Vec::with_capacity(columns.len());
                for (c, field) in columns.iter().zip(schema.fields()) {
                    if *c == n_base {
                        out.push(Arc::new(rows.clone()));
                        continue;
                    }
                    let column = merged.column(wanted.binary_search(c).expect("読む列に入れた"));
                    out.push(if column.data_type() == field.data_type() { column.clone() } else { datafusion::arrow::compute::cast(column, field.data_type())? });
                }
                let options = datafusion::arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows.len()));
                let mut batch = RecordBatch::try_new_with_options(schema.clone(), out, &options)?;
                // 消した行（DELETE 文）は、出さない
                if let Some(alive) = alive {
                    batch = datafusion::arrow::compute::filter_record_batch(&batch, &alive)?;
                }
                if tx.blocking_send(Ok(batch)).is_err() {
                    break; // 読む側が、もう要らないと言った
                }
            }
            Ok(())
        });
        builder.build()
    }
}

// ───────────── UPDATE 文の書き先 ─────────────

/// UPDATE 文の書き先の印（データセットのファイルの名前の拡張子を変えたもの）→ 本当のファイル。
/// 出力先は「場所」で配っているので、OUTPUT（ファイルを置き換える）と見分けるための印
static TARGETS: std::sync::Mutex<Option<HashMap<std::path::PathBuf, (std::path::PathBuf, bool)>>> = std::sync::Mutex::new(None);

/// path を UPDATE（delete なら DELETE）するときの印の場所（覚えておく）
/// keep= の列の並びが違う UPDATE 文は、別の書き先になる（印の名前に、列の並びから作った番号を付ける）。
/// 1つのステップの書き先は、いくつあっても PENDING でまとめて、1つの版として繋ぐ
pub fn target_for(path: &Path, delete: bool, keep: &[String]) -> std::path::PathBuf {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for name in keep {
        name.to_lowercase().hash(&mut hasher);
    }
    let mark = path.with_extension(if delete { "parquet_delete".to_string() } else { format!("parquet_update_{:016x}", hasher.finish()) });
    TARGETS.lock().expect("UPDATE の書き先のロック").get_or_insert_with(HashMap::new).insert(mark.clone(), (path.to_path_buf(), delete));
    mark
}

/// mark が UPDATE・DELETE の書き先の印なら、(本当のファイル, DELETE か)
pub fn target(mark: &Path) -> Option<(std::path::PathBuf, bool)> {
    if mark.extension().is_none_or(|e| !e.to_string_lossy().starts_with("parquet_update_") && e != "parquet_delete") {
        return None;
    }
    TARGETS.lock().expect("UPDATE の書き先のロック").as_ref()?.get(mark).cloned()
}

/// 更新する値を、データセットの列の型に直せるか（同じ種類の型どうしだけ。数を文字にするような直し方はしない）
fn castable(from: &DataType, to: &DataType) -> bool {
    let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    let binary = |t: &DataType| matches!(t, DataType::Binary | DataType::LargeBinary | DataType::BinaryView);
    let float = |t: &DataType| matches!(t, DataType::Float32 | DataType::Float64);
    from == to || (text(from) && text(to)) || (binary(from) && binary(to)) || (from.is_integer() && to.is_integer()) || (float(from) && float(to)) || (from.is_integer() && float(to))
}

/// 1つのステップで、同じファイルに繋ぐ分をまとめる: ファイル → (まだ確定していない書き先の数, 確定した分)。
/// UPDATE と DELETE が同じステップにあるとき、書き先は2つになるが、最後の1つが確定したときに、1つの版として繋ぐ
static PENDING: std::sync::Mutex<Option<HashMap<std::path::PathBuf, (usize, Vec<Part>)>>> = std::sync::Mutex::new(None);

/// UPDATE 文が送ってきた行（行番号と、変える列）を溜めて、ステップの終わりに更新分として繋ぐ
pub struct UpdateOut {
    path: std::path::PathBuf,
    /// 行番号の列の番号（送られてくる行の中で）
    row_index: usize,
    /// 変える列: (送られてくる行の中の番号, データセットの列)
    columns: Vec<(usize, Field)>,
    rows: Vec<Int64Array>,
    values: Vec<RecordBatch>,
    /// できる版（行が 1 つも来なければ、版は増えない）
    version: u32,
    /// DELETE 文（行を消す。変える列は無い）
    delete: bool,
    /// 確定した（Drop で、まとめかけの分を捨てない）
    done: bool,
}

impl Drop for UpdateOut {
    /// 確定せずに捨てられたら（エラー・中断）、同じファイルのまとめかけの分も捨てる（何も繋がない）
    fn drop(&mut self) {
        if !self.done {
            if let Some(map) = PENDING.lock().expect("UPDATE のまとめのロック").as_mut() {
                map.remove(&self.path);
            }
        }
    }
}

impl UpdateOut {
    /// schema は、UPDATE 文が送る列（行番号と、変える列）
    pub fn create(schema: &SchemaRef, path: std::path::PathBuf, delete: bool) -> Result<UpdateOut> {
        let file = std::fs::File::open(&path).map_err(|e| err(format!("{} を開けません: {e}", path.display())))?;
        let old = ParquetMetaDataReader::new().parse_and_finish(&file)?;
        let base = datafusion::parquet::arrow::parquet_to_arrow_schema(old.file_metadata().schema_descr(), old.file_metadata().key_value_metadata())?;
        let version = list(&old)?.last().map_or(2, |u| u.version + 1);
        let row_index = schema.index_of(ROW_COLUMN).map_err(|_| err("UPDATE: 行番号がありません".to_string()))?;
        let mut columns = Vec::new();
        for (i, field) in schema.fields().iter().enumerate().filter(|(i, _)| *i != row_index) {
            let Some(column) = base.fields().iter().find(|f| crate::names::same(f.name(), field.name())) else {
                let names: Vec<&str> = base.fields().iter().map(|f| f.name().as_str()).collect();
                return Err(err(format!("UPDATE: 列「{}」が、データセットにありません（UPDATE で変えられるのは、今ある列だけ。ある列: {}）", field.name(), names.join(", "))));
            };
            if !castable(field.data_type(), column.data_type()) {
                return Err(err(format!("UPDATE: 列「{}」の型が、データセットの列と合いません（データセットの列: {}、変数: {}）", column.name(), column.data_type(), field.data_type())));
            }
            if columns.iter().any(|(_, f): &(usize, Field)| f.name() == column.name()) {
                return Err(err(format!("UPDATE: 列「{}」が2回書かれています", column.name())));
            }
            columns.push((i, column.as_ref().clone().with_nullable(true)));
        }
        if columns.is_empty() && !delete {
            return Err(err("UPDATE: 変える列がありません".to_string()));
        }
        PENDING.lock().expect("UPDATE のまとめのロック").get_or_insert_with(HashMap::new).entry(path.clone()).or_insert((0, Vec::new())).0 += 1;
        Ok(UpdateOut { path, row_index, columns, rows: Vec::new(), values: Vec::new(), version, delete, done: false })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let rows = datafusion::arrow::compute::cast(batch.column(self.row_index), &DataType::Int64)?;
        self.rows.push(rows.as_any().downcast_ref::<Int64Array>().expect("Int64 に直した").clone());
        if self.delete {
            return Ok(());
        }
        let schema: SchemaRef = Arc::new(Schema::new(self.columns.iter().map(|(_, f)| f.clone()).collect::<Vec<_>>()));
        let options = datafusion::arrow::compute::CastOptions { safe: false, ..Default::default() };
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (i, field) in &self.columns {
            let column = batch.column(*i);
            columns.push(if column.data_type() == field.data_type() {
                column.clone()
            } else {
                datafusion::arrow::compute::cast_with_options(column, field.data_type(), &options)
                    .map_err(|e| err(format!("UPDATE: 列「{}」の値を、データセットの列の型（{}）に直せません: {e}", field.name(), field.data_type())))?
            });
        }
        self.values.push(RecordBatch::try_new(schema, columns)?);
        Ok(())
    }

    /// 統計に添える説明
    pub fn note(&self) -> String {
        match self.rows.is_empty() {
            true if self.delete => "消す行が無かったので、版は増えません".to_string(),
            true => "変える行が無かったので、版は増えません".to_string(),
            false if self.delete => format!("版 {} ができます。消した行は、前の版には残ります", self.version),
            false => format!("版 {} ができます。前の版の行は、そのまま残ります", self.version),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn delete(&self) -> bool {
        self.delete
    }

    /// 更新分を繋ぐ（行が 1 つも無ければ、何もしない）
    /// 同じステップの、同じファイルのほかの書き先（UPDATE と DELETE）がまだ確定していなければ、分を預けて待ち、
    /// 最後の1つが確定したときに、まとめて1つの版として繋ぐ
    pub fn commit(mut self) -> Result<()> {
        self.done = true;
        let mut part = None;
        if !self.rows.is_empty() {
            let rows: Vec<&dyn Array> = self.rows.iter().map(|r| r as &dyn Array).collect();
            let rows = datafusion::arrow::compute::concat(&rows)?.as_any().downcast_ref::<Int64Array>().expect("行番号").clone();
            part = Some(match self.values.first() {
                Some(first) if !self.delete => {
                    let values = datafusion::arrow::compute::concat_batches(&first.schema(), &self.values)?;
                    Part { rows, schema: values.schema(), columns: values.columns().to_vec(), deleted: false }
                }
                _ => Part { rows, schema: Arc::new(Schema::empty()), columns: Vec::new(), deleted: true },
            });
        }
        let parts = {
            let mut pending = PENDING.lock().expect("UPDATE のまとめのロック");
            let map = pending.get_or_insert_with(HashMap::new);
            let entry = map.entry(self.path.clone()).or_insert((1, Vec::new()));
            entry.1.extend(part);
            entry.0 = entry.0.saturating_sub(1);
            if entry.0 > 0 {
                return Ok(());
            }
            map.remove(&self.path).map(|(_, parts)| parts).unwrap_or_default()
        };
        if parts.is_empty() {
            return Ok(());
        }
        append_parts(&self.path, &parts)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Float64Array, StringArray};
    use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
    use datafusion::parquet::arrow::RowNumber;
    use datafusion::prelude::*;

    /// 元の行（番号 1〜6・名前・額）を、Row Group 2 個で書く
    fn write_base(path: &Path) -> SchemaRef {
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("番号", DataType::Int64, true), Field::new("名前", DataType::Utf8, true), Field::new("額", DataType::Float64, true)]));
        let mut writer = ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema.clone(), Some(WriterProperties::builder().set_max_row_group_size(3).build())).unwrap();
        let names: Vec<String> = (1..=6).map(|i| format!("名{i}")).collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from((1..=6).collect::<Vec<i64>>())), Arc::new(StringArray::from(names)), Arc::new(Float64Array::from((1..=6).map(|i| i as f64).collect::<Vec<_>>()))]).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        schema
    }

    /// 更新分を重ねて、全部の行を読む（行番号つきで読んで、重ねる）
    fn read(path: &Path, version: Option<u32>) -> String {
        let overlay = Overlay::load(path, version).unwrap();
        let mut merger = overlay.merger(&["番号".to_string(), "名前".to_string(), "額".to_string()], 0, i64::MAX).unwrap();
        let row_number = Arc::new(Field::new("行番号", DataType::Int64, false).with_extension_type(RowNumber));
        let options = ArrowReaderOptions::new().with_virtual_columns(vec![row_number]).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(std::fs::File::open(path).unwrap(), options).unwrap().build().unwrap();
        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            let rows = batch.column(batch.num_columns() - 1).as_any().downcast_ref::<Int64Array>().unwrap().clone();
            let (merged, _) = merger.apply(&batch.project(&[0, 1, 2]).unwrap(), &rows).unwrap();
            for r in 0..merged.num_rows() {
                out.push((0..3).map(|c| if merged.column(c).is_null(r) { "NULL".to_string() } else { datafusion::arrow::util::display::array_value_to_string(merged.column(c), r).unwrap() }).collect::<Vec<_>>().join(","));
            }
        }
        out.join(" ")
    }

    #[tokio::test]
    async fn 更新分を繋いで_読むときに合わせる() {
        let dir = crate::library::WorkDir::create(None).unwrap();
        let path = dir.path().join("売上.parquet");
        write_base(&path);
        const BASE: &str = "1,名1,1.0 2,名2,2.0 3,名3,3.0 4,名4,4.0 5,名5,5.0 6,名6,6.0";
        assert_eq!(read(&path, None), BASE);
        assert_eq!(list_of(&path).unwrap(), []);

        // 版 2: 2 行目と 5 行目（行番号 1・4）の「額」を変える。NULL にも変えられる
        let values = |fields: Vec<(&str, ArrayRef)>| RecordBatch::try_from_iter(fields).unwrap();
        let v = append(&path, &Int64Array::from(vec![4, 1]), &values(vec![("額", Arc::new(Float64Array::from(vec![Some(50.0), None])))])).unwrap();
        assert_eq!(v, 2);
        assert_eq!(read(&path, None), "1,名1,1.0 2,名2,NULL 3,名3,3.0 4,名4,4.0 5,名5,50.0 6,名6,6.0");
        // 版 3: 別の列と、同じ行の同じ列（後の版が勝つ）。同じ行番号が2回あれば、後のものが勝つ
        let v = append(&path, &Int64Array::from(vec![1, 5, 5]), &values(vec![("名前", Arc::new(StringArray::from(vec!["二", "捨てる", "六"]))), ("額", Arc::new(Float64Array::from(vec![22.0, 0.0, 66.0])))])).unwrap();
        assert_eq!(v, 3);
        assert_eq!(read(&path, None), "1,名1,1.0 2,二,22.0 3,名3,3.0 4,名4,4.0 5,名5,50.0 6,六,66.0");
        // 版を選んで読む: その時点の姿
        assert_eq!(read(&path, Some(1)), BASE);
        assert_eq!(read(&path, Some(2)), "1,名1,1.0 2,名2,NULL 3,名3,3.0 4,名4,4.0 5,名5,50.0 6,名6,6.0");
        assert_eq!(read(&path, Some(3)), read(&path, None));
        assert!(Overlay::load(&path, Some(4)).err().unwrap().to_string().contains("版 4 はありません（ある版は 1 〜 3）"));
        let listed = list_of(&path).unwrap();
        assert_eq!(listed.iter().map(|u| (u.version, u.rows, u.columns.join("+"))).collect::<Vec<_>>(), [(2, 2, "額".to_string()), (3, 2, "名前+額".to_string())]);

        // ほかの道具の読み方（DataFusion のふつうの Parquet の読み込み）: 元の行だけが、そのまま見える
        let ctx = SessionContext::new();
        let df = ctx.read_parquet(path.to_str().unwrap(), ParquetReadOptions::default()).await.unwrap();
        assert_eq!(df.clone().count().await.unwrap(), 6);
        let batches = df.sort(vec![col("番号").sort(true, true)]).unwrap().collect().await.unwrap();
        let seen: Vec<String> = batches.iter().flat_map(|b| (0..b.num_rows()).map(|r| (0..3).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(",")).collect::<Vec<_>>()).collect();
        assert_eq!(seen.join(" "), BASE);

        // 書けない更新: 無い列・型の違う列・無い行。ファイルは、そのまま（途中の印も残らない）
        let len = std::fs::metadata(&path).unwrap().len();
        for (rows, batch, want) in [
            (vec![0], values(vec![("無い", Arc::new(Float64Array::from(vec![1.0])) as ArrayRef)]), "列「無い」が、データセットにありません"),
            (vec![0], values(vec![("額", Arc::new(StringArray::from(vec!["x"])) as ArrayRef)]), "列「額」の型が、データセットの列と違います"),
            (vec![6], values(vec![("額", Arc::new(Float64Array::from(vec![1.0])) as ArrayRef)]), "行番号 6 の行は、ありません（行は 6 行）"),
        ] {
            let e = append(&path, &Int64Array::from(rows), &batch).err().unwrap().to_string();
            assert!(e.contains(want), "{e}");
        }
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        assert!(!crate::append::rollback_path(&path).exists());
        assert_eq!(read(&path, None), "1,名1,1.0 2,二,22.0 3,名3,3.0 4,名4,4.0 5,名5,50.0 6,六,66.0");
    }

    /// 大きめのファイル: 更新分が、いくつもの Row Group と行のまとまりにまたがる。Row Group を選んで読んでも、同じ結果
    #[tokio::test]
    async fn 更新分を_前から突き合わせる() {
        const N: i64 = 200_000;
        let dir = crate::library::WorkDir::create(None).unwrap();
        let path = dir.path().join("大.parquet");
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("番号", DataType::Int64, true), Field::new("額", DataType::Float64, true)]));
        let mut writer = ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema.clone(), Some(WriterProperties::builder().set_max_row_group_row_count(Some(50_000)).build())).unwrap();
        writer.write(&RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from((0..N).collect::<Vec<_>>())), Arc::new(Float64Array::from((0..N).map(|i| i as f64).collect::<Vec<_>>()))]).unwrap()).unwrap();
        writer.close().unwrap();
        // 版 2: 3 行に 1 行の額を -1 に（約 6.7 万行。更新分の中の Row Group は 2 個になる）
        let rows: Vec<i64> = (0..N).filter(|i| i % 3 == 0).collect();
        let values = RecordBatch::try_from_iter(vec![("額", Arc::new(Float64Array::from(vec![-1.0; rows.len()])) as ArrayRef)]).unwrap();
        append(&path, &Int64Array::from(rows), &values).unwrap();
        // 版 3: 7 行に 1 行を消す。6 行に 1 行の額を -2 に（版 2 と重なる行は、後の版が勝つ）
        append_delete(&path, &Int64Array::from((0..N).filter(|i| i % 7 == 0).collect::<Vec<_>>())).unwrap();
        let rows: Vec<i64> = (0..N).filter(|i| i % 6 == 0).collect();
        let values = RecordBatch::try_from_iter(vec![("額", Arc::new(Float64Array::from(vec![-2.0; rows.len()])) as ArrayRef)]).unwrap();
        append(&path, &Int64Array::from(rows), &values).unwrap();
        // 版 5: 2 行に 1 行の額を -5 に（大きい更新分。前の版の小さい更新分より後なので、こちらが勝つ）
        let rows: Vec<i64> = (0..N).filter(|i| i % 2 == 0).collect();
        let values = RecordBatch::try_from_iter(vec![("額", Arc::new(Float64Array::from(vec![-5.0; rows.len()])) as ArrayRef)]).unwrap();
        append(&path, &Int64Array::from(rows), &values).unwrap();
        // 大きい更新分（版 2・5）は前から読み、小さい更新分（版 3・4）はメモリに持つ
        let loaded: Vec<bool> = Overlay::load(&path, None).unwrap().segments.iter().map(|(_, b)| b.is_some()).collect();
        assert_eq!(loaded, [false, true, true, false]);
        let expected = |i: i64, version: u32| -> Option<f64> {
            if version >= 3 && i % 7 == 0 {
                return None;
            }
            Some(if version >= 5 && i % 2 == 0 {
                -5.0
            } else if version >= 4 && i % 6 == 0 { -2.0 } else if version >= 2 && i % 3 == 0 { -1.0 } else { i as f64 })
        };
        let ctx = SessionContext::new();
        for version in [1, 2, 3, 4, 5] {
            let source = Source::open(&path, Some(version), true).unwrap();
            assert_eq!(source.row_groups(), 4);
            // 全部を読む・Row Group を 1 つずつ読む・飛ばして読む
            for groups in [None, Some(vec![0]), Some(vec![2]), Some(vec![3]), Some(vec![1, 3])] {
                let (df, _) = source.read(&ctx, groups.clone()).unwrap();
                let batches = df.collect().await.unwrap();
                let mut seen: Vec<(i64, f64, i64)> = Vec::new();
                for b in &batches {
                    let id = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let amount = b.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
                    let row = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
                    seen.extend((0..b.num_rows()).map(|r| (id.value(r), amount.value(r), row.value(r))));
                }
                let wanted: Vec<i64> = groups.map_or((0..4).collect(), |g| g.into_iter().map(|g| g as i64).collect());
                let want: Vec<(i64, f64, i64)> = (0..N).filter(|i| wanted.contains(&(i / 50_000))).filter_map(|i| expected(i, version).map(|v| (i, v, i))).collect();
                assert_eq!(seen.len(), want.len(), "版 {version}");
                assert!(seen == want, "版 {version}: 中身が違います");
            }
        }
        // 額の列を読まなければ、額の更新分は読まない（消した行だけが効く）
        let source = Source::open(&path, None, false).unwrap();
        let (df, _) = source.read(&ctx, None).unwrap();
        assert_eq!(df.select_columns(&["番号"]).unwrap().count().await.unwrap() as i64, N - (N + 6) / 7);
        assert_eq!(source.counts(), ((N + 2) as u64 / 3 + (N + 5) as u64 / 6 + (N + 1) as u64 / 2, (N + 6) as u64 / 7));
    }
}
