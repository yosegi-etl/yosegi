//! HIVE 形式の Parquet（HIVE のライブラリ（HIVE_W ／ HIVE_A）のデータセットを出力先にした OUTPUT・APPEND・GROUPBY。リファレンス 13章）。
//!
//! Spark・Hive・Athena・DuckDB などが読める形（Hive 形式）で、フォルダに分けて書く:
//!   フォルダ/年=2026/月=12/part-00000-<実行の番号>.parquet
//! - 分ける列（今あるフォルダの分け方。初めて書くときは partition= に書いた列）の値ごとに、フォルダを分ける。分ける列は、ファイルの中には入れない
//!   （フォルダの名前から分かるため。Spark の書き方と同じ）
//! - APPEND は、新しいファイルを足すだけ（今あるファイルには触れない）
//! - OUTPUT は、新しいファイルを書き終えて置いた後に、前からあった「列=値」のフォルダの中の .parquet を消す
//!   （データとして読むファイルの全部。ほかの道具が書いたものも。メモ・_SUCCESS などは消さない。src/hive.rs の is_data_file）

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::error::{DataFusionError, Result};

use crate::output::{Finished, OutputWriter};

fn err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

/// 値が NULL・空のときのフォルダの名前（Hive の決まり）
const NULL_NAME: &str = "__HIVE_DEFAULT_PARTITION__";
/// 1つの出力で作れるフォルダ（分ける列の値の組）の数の上限（その数だけファイルを同時に開くため）
const MAX_PARTITIONS: usize = 1024;

/// 書き出し先（分ける列と、書くフォルダ）
#[derive(Debug)]
pub struct Target {
    /// フォルダを分ける列（この順に、フォルダが深くなる。空なら、分けずにフォルダの直下に書く）
    pub partition: Vec<String>,
    /// 今あるフォルダの名前での、列の書き方（partition と同じ並び。初めて書くときは空で、列の名前から作る）
    pub dirs: Vec<String>,
    /// 出力先のデータセットの名前（エラー表示用）
    pub dataset: String,
    /// データセットのフォルダ（この下に「列=値」のフォルダを作る）
    pub folder: PathBuf,
    /// APPEND 文の出力先（今あるファイルを残して、足す）
    pub append: bool,
}

/// 書き出し先のフォルダ → 分け方（Libraries::output_path が覚え、OutputWriter::create が使う）
static TARGETS: Mutex<Option<HashMap<PathBuf, Arc<Target>>>> = Mutex::new(None);

/// 行を足す先のフォルダ → 今あるファイルの列の形（行を足すステップ（APPEND … INSERT）が覚え、PartitionOut::create が 1 度だけ使う）。
/// 足すファイルの文字列の列を、今あるファイルと同じ持ち方（Utf8 ／ Utf8View）で書くため
/// （持ち方が混ざると、ファイルに書いてある列の形をそのまま突き合わせる道具が、フォルダをまとめて読めない）
static LIKES: Mutex<Option<HashMap<PathBuf, SchemaRef>>> = Mutex::new(None);

pub fn like_for(folder: &Path, file: SchemaRef) {
    LIKES.lock().expect("列の形の表のロック").get_or_insert_with(HashMap::new).insert(folder.to_path_buf(), file);
}

pub fn target(path: &Path) -> Option<Arc<Target>> {
    TARGETS.lock().expect("書き出し先の表のロック").as_ref()?.get(path).cloned()
}

/// HIVE のライブラリ（HIVE_W ／ HIVE_A）のデータセット dataset の書き出し先（フォルダ folder）を覚える。
/// partition は、フォルダを分ける列（今あるフォルダの分け方か、初めて書くときの partition=）
/// dirs は、今あるフォルダの名前での、列の書き方（partition と同じ並び。初めて書くときは空）
pub fn target_for_lib(folder: &Path, dataset: &str, partition: Vec<String>, dirs: Vec<String>, append: bool) {
    let target = Arc::new(Target { partition, dirs, dataset: dataset.to_string(), folder: folder.to_path_buf(), append });
    TARGETS.lock().expect("書き出し先の表のロック").get_or_insert_with(HashMap::new).insert(folder.to_path_buf(), target);
}

/// 値を、フォルダの名前に書く（Hive の決まりで、名前に使えない文字を %XX にする）
fn escape(value: &str) -> String {
    if value.is_empty() {
        return NULL_NAME.to_string();
    }
    let mut out = String::new();
    for c in value.chars() {
        let special = matches!(c, '"' | '#' | '%' | '\'' | '*' | '/' | ':' | '=' | '?' | '\\' | '{' | '[' | ']' | '^' | '<' | '>' | '|') || (c as u32) < 0x20 || c as u32 == 0x7F;
        if special {
            out.push_str(&format!("%{:02X}", c as u32));
        } else {
            out.push(c);
        }
    }
    out
}

/// 今ある「列=値/…/名前.parquet」の、データとして読むファイル（分ける列の数だけ下のフォルダ）
fn existing_parts(folder: &Path, depth: usize) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(folder) else { return out };
    for path in entries.flatten().map(|e| e.path()) {
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        if depth > 0 {
            if path.is_dir() && name.contains('=') && !crate::hive::hidden(&name) {
                out.extend(existing_parts(&path, depth - 1));
            }
        } else if path.is_file() && crate::hive::is_data_file(&name) {
            out.push(path);
        }
    }
    out
}

/// 分けて書く書き出し役
pub struct PartitionOut {
    target: Arc<Target>,
    /// ファイルに書く列（分ける列を除いたもの）と、その列の番号
    file_schema: SchemaRef,
    keep: Vec<usize>,
    /// 分ける列の番号（定義の順）
    by: Vec<usize>,
    /// フォルダ（年=2026/月=12）→ 書き出し役
    writers: HashMap<String, OutputWriter>,
    /// 作った順（ファイルの番号）
    order: Vec<String>,
    /// この実行の番号（ファイルの名前に入れて、前からあるファイルと重ならないようにする）
    run: String,
    /// OUTPUT のとき: 書き終えた後に消す、前からあったファイル
    old: Vec<PathBuf>,
}

impl PartitionOut {
    pub fn create(schema: &SchemaRef, target: Arc<Target>) -> Result<Self> {
        let def_file = &target.dataset;
        let mut by = Vec::new();
        for name in &target.partition {
            let Some((i, field)) = schema.fields().iter().enumerate().find(|(_, f)| crate::names::same(f.name(), name)) else {
                let have = schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(" ");
                return Err(err(format!("{def_file}: 分ける列「{name}」が、書き出す行にありません（ある列: {have}）")));
            };
            let ok = matches!(field.data_type(), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Date32 | DataType::Boolean);
            if !ok {
                return Err(err(format!("{def_file}: 分ける列「{name}」の型では、フォルダを分けられません（分けられるのは、整数・文字列・日付・真偽値の列）")));
            }
            by.push(i);
        }
        let keep: Vec<usize> = (0..schema.fields().len()).filter(|i| !by.contains(i)).collect();
        if keep.is_empty() {
            return Err(err(format!("{def_file}: 書き出す列が、分ける列だけです（ファイルに入れる列が、1つは要ります）")));
        }
        // 行を足すとき: 文字列の列は、今あるファイルと同じ持ち方で書く
        let like = LIKES.lock().expect("列の形の表のロック").as_mut().and_then(|m| m.remove(&target.folder)).filter(|_| target.append);
        let text = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
        let file_schema: SchemaRef = Arc::new(Schema::new(
            keep.iter()
                .map(|&i| {
                    let field = schema.field(i).clone();
                    match like.as_ref().and_then(|l| l.fields().iter().find(|f| crate::names::same(f.name(), field.name()))) {
                        Some(same) if text(field.data_type()) && text(same.data_type()) => field.with_data_type(same.data_type().clone()),
                        _ => field,
                    }
                })
                .collect::<Vec<_>>(),
        ));
        let old = if target.append { Vec::new() } else { existing_parts(&target.folder, by.len()) };
        let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
        let run = format!("{nanos:x}-{:x}", std::process::id());
        Ok(Self { target, file_schema, keep, by, writers: HashMap::new(), order: Vec::new(), run, old })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        // 行ごとのフォルダの名前を作り、同じフォルダの行をまとめる
        let mut groups: Vec<(String, Vec<u32>)> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        let mut last: Option<(String, usize)> = None;
        for row in 0..batch.num_rows() {
            let mut dir = String::new();
            for (n, &i) in self.by.iter().enumerate() {
                let column = batch.column(i);
                let value = if column.is_null(row) { NULL_NAME.to_string() } else { escape(&array_value_to_string(column, row)?) };
                if n > 0 {
                    dir.push('/');
                }
                match self.target.dirs.get(n) {
                    Some(written) => dir.push_str(written),
                    None => dir.push_str(&escape(&self.target.partition[n])),
                }
                dir.push('=');
                dir.push_str(&value);
            }
            // 同じ値が続くことが多いので、直前と同じなら表を引かない
            let g = match &last {
                Some((d, g)) if *d == dir => *g,
                _ => {
                    let g = *index.entry(dir.clone()).or_insert_with(|| {
                        groups.push((dir.clone(), Vec::new()));
                        groups.len() - 1
                    });
                    last = Some((dir, g));
                    g
                }
            };
            groups[g].1.push(row as u32);
        }
        let narrow = batch.project(&self.keep)?;
        // 文字列の持ち方を、書くファイルの形に合わせる（行を足すときだけ、違うことがある）
        let narrow = if narrow.schema().fields().iter().zip(self.file_schema.fields()).all(|(a, b)| a.data_type() == b.data_type()) {
            narrow
        } else {
            let columns = narrow.columns().iter().zip(self.file_schema.fields()).map(|(c, f)| datafusion::arrow::compute::cast(c, f.data_type())).collect::<std::result::Result<Vec<_>, _>>()?;
            RecordBatch::try_new(self.file_schema.clone(), columns)?
        };
        for (dir, rows) in groups {
            let part = if rows.len() == batch.num_rows() { narrow.clone() } else { take_record_batch(&narrow, &UInt32Array::from(rows))? };
            self.writer(&dir)?.write(&part)?;
        }
        Ok(())
    }

    fn writer(&mut self, dir: &str) -> Result<&mut OutputWriter> {
        if !self.writers.contains_key(dir) {
            if self.writers.len() >= MAX_PARTITIONS {
                return Err(err(format!(
                    "{}: 分ける列の値の組が {MAX_PARTITIONS} 個を超えました（値の種類が多すぎる列で分けていないか確かめてください。例: 日付ではなく年月で分ける）",
                    self.target.dataset
                )));
            }
            let folder = self.target.folder.join(dir);
            std::fs::create_dir_all(&folder).map_err(|e| err(format!("{}: フォルダを作れません（{}）: {e}", self.target.dataset, folder.display())))?;
            let file = folder.join(format!("part-{:05}-{}.parquet", self.order.len(), self.run));
            self.writers.insert(dir.to_string(), OutputWriter::create(file, self.file_schema.clone())?);
            self.order.push(dir.to_string());
        }
        Ok(self.writers.get_mut(dir).expect("直前に入れた"))
    }

    /// 最後まで書く。返すのは、(置き換える前のファイルたち, 書き終えた後に消す前からあったファイル, 作ったフォルダの数)
    pub fn finish(mut self) -> Result<(Vec<Finished>, Vec<PathBuf>, usize)> {
        let mut finished = Vec::new();
        for dir in &self.order {
            let writer = self.writers.remove(dir).expect("作った書き出し役");
            let (_, done) = writer.finish_pending()?;
            finished.extend(done);
        }
        Ok((finished, std::mem::take(&mut self.old), self.order.len()))
    }

    pub fn folder(&self) -> &Path {
        &self.target.folder
    }

    pub fn append(&self) -> bool {
        self.target.append
    }
}
