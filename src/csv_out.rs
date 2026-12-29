//! CSV の書き出し（CSV_W ／ CSV_A のライブラリのデータセットを出力先にした OUTPUT・APPEND・GROUPBY。リファレンス 14.5）。
//!
//! - 出力先の名前から、書き出す CSV の場所（フォルダ/名前.csv）を決めて、書き方を覚える（[`target_for_lib`]）。
//! - 書き出し役（src/output.rs の OutputWriter）は、場所から書き方を引く（[`target`]）
//!   （OUTPUT・GROUPBY … のどれも、書き出し役を作る所に手を入れずに CSV に書けるようにするため）。
//! - 書くのは、書き出す行の列の全部。値は、文字にしたものをそのまま書く。文字列でない列は、決まった形で文字にして、
//!   どの列をどんな形で書いたかを覚える（[`take_converted`]。パンドラの箱に入れる）。
//! - Parquet と同じく、一時ファイル（〜.csv.tmp）に書き、最後まで書けたら本来の名前に置き換える。APPEND は、今あるファイルの後ろに、じかに足す。

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef, TimeUnit};
use datafusion::error::{DataFusionError, Result};

use crate::parser::{CsvDef, CsvEncoding, CsvOutEncoding, CsvType};

/// 誤りの知らせ（行番号を前に足しても、そのまま読める形にする）
fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

fn file_name(path: &Path) -> String {
    path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

/// CSV の書き方（CSV_W ／ CSV_A の文のオプション）
#[derive(Debug, Clone, PartialEq)]
pub struct CsvOutDef {
    pub encoding: CsvOutEncoding,
    pub header: bool,
    pub delimiter: u8,
    pub quote: u8,
    /// NULL のときに書く文字（書かなければ空の欄）
    pub null: String,
}

/// 書き出し先の CSV と、その書き方
pub struct Target {
    pub def: CsvOutDef,
    /// 出力先のデータセットの名前（エラー表示用）
    pub dataset: String,
    /// 書き出す CSV（フォルダ/名前.csv）
    path: PathBuf,
    /// APPEND 文の出力先（今あるファイルの後ろに足す）
    pub append: bool,
}

/// 文字でない列を、文字にして書いた覚え書き（パンドラの箱に入れる）
pub struct Converted {
    pub column: String,
    /// 元の型（整数・日付 …）
    pub ty: &'static str,
    /// 書いた形の説明
    pub form: &'static str,
    /// 文字にした値の数（NULL は数えない）
    pub count: u64,
    /// 最初に書いた文字
    pub example: String,
}

/// 書き出す CSV の場所 → 書き方
static TARGETS: Mutex<Option<HashMap<PathBuf, Arc<Target>>>> = Mutex::new(None);

/// 書いた CSV の場所 → 文字にして書いた列（書き終えたときに入れ、実行の終わりに取り出す）
static CONVERTED: Mutex<Option<HashMap<PathBuf, Vec<Converted>>>> = Mutex::new(None);

/// その場所の CSV に、文字にして書いた列（取り出すと、無くなる）
pub fn take_converted(path: &Path) -> Vec<Converted> {
    CONVERTED.lock().expect("文字にして書いた列").as_mut().and_then(|m| m.remove(path)).unwrap_or_default()
}

/// その場所が、CSV の書き出し先なら、その書き方
pub fn target(path: &Path) -> Option<Arc<Target>> {
    let targets = TARGETS.lock().expect("CSV の書き出し先");
    let targets = targets.as_ref()?;
    if let Some(found) = targets.get(path) {
        return Some(found.clone());
    }
    // 書き方の違う同じ場所（../ や、区切りの違い）。書いた後のファイルを見るときに使う
    let same = std::fs::canonicalize(path).ok()?;
    targets.iter().find(|(p, _)| std::fs::canonicalize(p).is_ok_and(|c| c == same)).map(|(_, t)| t.clone())
}

/// CSV_W ／ CSV_A のライブラリのデータセット dataset の書き出し先 path（フォルダ/名前.csv）を覚える。
/// def は、そのライブラリの CSV の書き方（区切り・見出し・引用符・NULL のときの文字）
pub fn target_for_lib(path: &Path, dataset: &str, def: &CsvDef, encoding: CsvOutEncoding, append: bool) {
    let def = CsvOutDef { encoding, header: def.header, delimiter: def.delimiter, quote: def.quote, null: def.null.clone().unwrap_or_default() };
    let target = Target { def, dataset: dataset.to_string(), path: path.to_path_buf(), append };
    TARGETS.lock().expect("CSV の書き出し先").get_or_insert_with(HashMap::new).insert(path.to_path_buf(), Arc::new(target));
}

/// OUTPUT CSV 'ファイル' の書き出し先を確かめて、覚える。name は、表示用の名前（CSV 'ファイル'）
pub fn target_for_file(file: &crate::parser::CsvFile, name: &str) -> Result<PathBuf> {
    let path = PathBuf::from(&file.path);
    if path.is_dir() {
        return Err(plan_err(format!("フォルダなので、書けません: {}（ファイルの名前まで書きます）", file.path)));
    }
    if let Some(folder) = path.parent().filter(|f| !f.as_os_str().is_empty() && !f.is_dir()) {
        return Err(plan_err(format!("フォルダが存在しません: {}（先に作っておきます）", folder.display())));
    }
    target_for_lib(&path, name, &file.def, file.encoding, false);
    Ok(path)
}

/// 書いた CSV を、書いた文字のまま読むための読み方（どの列も文字列。エディタの「結果」）
pub fn as_text_def(def: &CsvOutDef) -> CsvDef {
    CsvDef {
        encoding: if def.encoding == CsvOutEncoding::Sjis { CsvEncoding::Sjis } else { CsvEncoding::Utf8 },
        header: def.header,
        delimiter: def.delimiter,
        quote: def.quote,
        null: Some(def.null.clone()).filter(|n| !n.is_empty()),
        ..CsvDef::text()
    }
}

/// 列の型の種類
fn kind_of(ty: &DataType) -> Option<(CsvType, bool)> {
    use DataType::*;
    // (種類, 型が決まっていない列（NULL だけ）か)
    Some(match ty {
        Null => (CsvType::Str, true),
        Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64 => (CsvType::Int, false),
        Float16 | Float32 | Float64 => (CsvType::Float, false),
        Boolean => (CsvType::Bool, false),
        Date32 | Date64 => (CsvType::Date, false),
        Timestamp(..) => (CsvType::DateTime, false),
        Utf8 | LargeUtf8 | Utf8View => (CsvType::Str, false),
        _ => return None,
    })
}

/// 書き出す1つの列（1バッチ分）
enum Column {
    Null,
    Int(Int64Array),
    Float(Float64Array),
    Bool(BooleanArray),
    Date(Date32Array),
    DateTime(TimestampMicrosecondArray),
    Str(StringArray),
}

impl Column {
    fn new(array: &ArrayRef) -> Result<Self> {
        fn to<T: Array + Clone + 'static>(array: &ArrayRef, ty: &DataType) -> Result<T> {
            let cast = cast(array, ty)?;
            Ok(cast.as_any().downcast_ref::<T>().expect("変換した型").clone())
        }
        Ok(match kind_of(array.data_type()) {
            Some((_, true)) | None => Column::Null,
            Some((CsvType::Int, _)) => Column::Int(to(array, &DataType::Int64)?),
            Some((CsvType::Float, _)) => Column::Float(to(array, &DataType::Float64)?),
            Some((CsvType::Bool, _)) => Column::Bool(to(array, &DataType::Boolean)?),
            Some((CsvType::Date, _)) => Column::Date(to(array, &DataType::Date32)?),
            Some((CsvType::DateTime, _)) => Column::DateTime(to(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?),
            Some((CsvType::Str, _)) => Column::Str(to(array, &DataType::Utf8)?),
        })
    }

    /// row 行目の値を out に足す。NULL なら false（何も足さない）
    fn put(&self, row: usize, out: &mut String) -> bool {
        match self {
            Column::Null => return false,
            Column::Int(a) if a.is_valid(row) => out.push_str(&a.value(row).to_string()),
            Column::Float(a) if a.is_valid(row) => {
                // 画面の表示と同じ丸め（有効数字 15 桁）。整数の値は「880」と書く（.0 は付けない）
                let text = crate::display::format_f64(a.value(row));
                out.push_str(text.strip_suffix(".0").unwrap_or(&text));
            }
            Column::Bool(a) if a.is_valid(row) => out.push_str(if a.value(row) { "true" } else { "false" }),
            Column::Date(a) if a.is_valid(row) => out.push_str(&crate::date::format_ymd(a.value(row))),
            Column::DateTime(a) if a.is_valid(row) => out.push_str(&crate::date::format_datetime(a.value(row))),
            Column::Str(a) if a.is_valid(row) => out.push_str(a.value(row)),
            _ => return false,
        }
        true
    }
}

/// CSV を書く役
pub struct CsvOut {
    /// いま書いているファイル（finish() 後は None）
    file: Option<BufWriter<File>>,
    /// 作ったファイル: (一時ファイル, 本来の名前)。今あるファイルの後ろに、じかに足しているときは None
    part: Option<(PathBuf, PathBuf)>,
    /// 最後まで書いた（finish した）。していなければ、破棄するときに一時ファイルを消す
    done: bool,
    /// 今あるファイルの後ろに、じかに足しているとき: (ファイル, 足す前の長さ)。失敗したら、この長さに戻す
    undo: Option<(PathBuf, u64)>,
    target: Arc<Target>,
    /// 書く列の名前（書き出す行の列の全部。その順）
    names: Vec<String>,
    /// 列ごとの、文字にして書いた覚え書き（文字列でない列だけ）
    converted: Vec<Option<Converted>>,
    /// 1バッチ分の文字（使い回す）
    text: String,
    field: String,
}

impl CsvOut {
    /// ファイルを作り、見出しを書く。書き出す行（schema）の列の全部を、その順に書く
    pub fn create(schema: &SchemaRef, target: Arc<Target>) -> Result<Self> {
        let dataset = &target.dataset;
        let (mut names, mut converted) = (Vec::new(), Vec::new());
        for field in schema.fields() {
            let Some((kind, untyped)) = kind_of(field.data_type()) else {
                return Err(plan_err(format!("{dataset}: 列「{}」は、CSV に書けない型です（ベクトルなど。keep= で外します）", field.name())));
            };
            names.push(field.name().clone());
            let form = match kind {
                _ if untyped => None,
                CsvType::Str => None,
                CsvType::Int => Some("数字の並び"),
                CsvType::Float => Some("有効数字 15 桁までの数"),
                CsvType::Bool => Some("true / false"),
                CsvType::Date => Some("YYYY-MM-DD の形"),
                CsvType::DateTime => Some("YYYY-MM-DD HH:MM:SS の形"),
            };
            converted.push(form.map(|form| Converted { column: field.name().clone(), ty: kind.label(), form, count: 0, example: String::new() }));
        }
        if names.is_empty() {
            return Err(plan_err(format!("{dataset}: 書き出す列がありません")));
        }
        let mut out = CsvOut { file: None, part: None, done: false, undo: None, target: target.clone(), names, converted, text: String::new(), field: String::new() };
        // APPEND: 今あるファイル（中身があるもの）の後ろに、じかに足す。無ければ・空なら、ふつうに新しく作る
        if target.append && std::fs::metadata(&target.path).is_ok_and(|m| m.is_file() && m.len() > 0) {
            out.open_tail()?;
            return Ok(out);
        }
        // 行が1つも無くても、ファイル（見出しだけ）は作る
        out.open_new()?;
        Ok(out)
    }

    /// 見出しの行（行の終わりは付けない）
    fn header_line(&self) -> String {
        let def = &self.target.def;
        let mut text = String::new();
        for (i, name) in self.names.iter().enumerate() {
            if i > 0 {
                text.push(def.delimiter as char);
            }
            push_field(&mut text, name, def);
        }
        text
    }

    /// 今あるファイルの後ろに足す用意をする。見出しのある書き方なら、今ある見出しが、書き出す列と同じかを確かめる
    fn open_tail(&mut self) -> Result<()> {
        use std::io::{BufRead, Read, Seek, SeekFrom};
        let target = self.target.clone();
        let (def, dataset, path) = (&target.def, &target.dataset, &target.path);
        let name = file_name(path);
        let at = |what: &str, e: std::io::Error| plan_err(format!("{dataset}: 今ある「{name}」{what}: {e}"));
        let mut file = std::fs::OpenOptions::new().read(true).write(true).open(path).map_err(|e| at("を開けません（ほかのアプリで開いていないか確かめてください）", e))?;
        let len = file.metadata().map_err(|e| at("を調べられません", e))?.len();
        if def.header {
            let mut first = Vec::new();
            std::io::BufReader::new(&mut file).take(1 << 20).read_until(b'\n', &mut first).map_err(|e| at("の見出しを読めません", e))?;
            let first = first.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&first);
            let line = match def.encoding {
                CsvOutEncoding::Sjis => encoding_rs::SHIFT_JIS.decode(first).0.into_owned(),
                _ => String::from_utf8_lossy(first).into_owned(),
            };
            let (have, want) = (line.trim_end_matches(['\r', '\n']), self.header_line());
            // 文字が違っても、読んだときの列の名前（見出しを、名前に書ける形に直したもの）が同じなら、同じ列（行を足すステップは、その名前で列を作る）
            let same_columns = || crate::csv::header_columns(path, &as_text_def(def)).is_ok_and(|h| h == self.names);
            if have != want && !same_columns() {
                return Err(plan_err(format!(
                    "{dataset}: 今ある「{name}」の見出しが、書き出す列と違うので、後ろに足せません（今ある見出し: {have} ／ 書き出す列: {want}）。keep= で、列と並びを今ある見出しに合わせます"
                )));
            }
        }
        // 最後の行が改行で終わっていなければ、改行を足してから続ける
        let mut last = [0u8; 1];
        file.seek(SeekFrom::End(-1)).and_then(|_| file.read_exact(&mut last)).map_err(|e| at("の終わりを読めません", e))?;
        file.seek(SeekFrom::End(0)).map_err(|e| at("の終わりに移れません", e))?;
        self.undo = Some((path.to_path_buf(), len));
        self.file = Some(BufWriter::with_capacity(1 << 20, file));
        if last[0] != b'\n' {
            self.flush_text("\r\n".to_string())?;
        }
        Ok(())
    }

    /// 一時ファイルを作り、BOM と見出しを書く
    fn open_new(&mut self) -> Result<()> {
        let target = self.target.clone();
        let (def, path) = (&target.def, target.path.clone());
        let mut tmp = path.clone().into_os_string();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        let file = File::create(&tmp).map_err(|e| plan_err(format!("{}: 書き出すファイルを作れません（{}）: {e}", target.dataset, tmp.display())))?;
        self.part = Some((tmp, path));
        let mut file = BufWriter::with_capacity(1 << 20, file);
        if def.encoding == CsvOutEncoding::Utf8Bom {
            file.write_all(b"\xEF\xBB\xBF")?;
        }
        self.file = Some(file);
        if def.header {
            let mut text = std::mem::take(&mut self.text);
            text.push_str(&self.header_line());
            text.push_str("\r\n");
            self.flush_text(text)?;
        }
        Ok(())
    }

    /// 本来の名前と、その一時ファイル（じかに足しているときは、どちらも今あるファイル）
    pub fn first(&self) -> (PathBuf, PathBuf) {
        match (&self.undo, &self.part) {
            (Some((path, _)), _) => (path.clone(), path.clone()),
            (None, Some((tmp, path))) => (path.clone(), tmp.clone()),
            (None, None) => (self.target.path.clone(), self.target.path.clone()),
        }
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let target = self.target.clone();
        let def = &target.def;
        let columns: Vec<Column> = batch.columns().iter().map(Column::new).collect::<Result<_>>()?;
        let mut text = std::mem::take(&mut self.text);
        let mut field = std::mem::take(&mut self.field);
        let mut converted = std::mem::take(&mut self.converted);
        for row in 0..batch.num_rows() {
            for (i, column) in columns.iter().enumerate() {
                if i > 0 {
                    text.push(def.delimiter as char);
                }
                field.clear();
                if column.put(row, &mut field) {
                    push_field(&mut text, &field, def);
                    // 文字でない値を、文字にして書いた（最初の値を覚える）
                    if let Some(Some(note)) = converted.get_mut(i) {
                        if note.count == 0 {
                            note.example = field.clone();
                        }
                        note.count += 1;
                    }
                } else {
                    text.push_str(&def.null);
                }
            }
            text.push_str("\r\n");
        }
        self.field = field;
        self.converted = converted;
        self.flush_text(text)
    }

    /// ためた文字を、文字コードに合わせてファイルに書く
    fn flush_text(&mut self, mut text: String) -> Result<()> {
        let file = self.file.as_mut().expect("書いているファイルがある");
        match self.target.def.encoding {
            CsvOutEncoding::Utf8 | CsvOutEncoding::Utf8Bom => file.write_all(text.as_bytes())?,
            CsvOutEncoding::Sjis => {
                let (bytes, _, failed) = encoding_rs::SHIFT_JIS.encode(&text);
                if failed {
                    let bad = text.chars().find(|c| encoding_rs::SHIFT_JIS.encode(c.encode_utf8(&mut [0; 4])).2).unwrap_or('?');
                    return Err(DataFusionError::Execution(format!(
                        "{}: Shift_JIS（encoding=sjis）では書けない文字「{bad}」があります（encoding=utf8_bom にすると、どの文字も書けて、Excel でも開けます）",
                        self.target.dataset
                    )));
                }
                file.write_all(&bytes)?;
            }
        }
        text.clear();
        self.text = text;
        Ok(())
    }

    /// 最後まで書いて、ファイルを閉じる。返すのは、作ったファイル: (一時ファイル, 本来の名前) か、
    /// じかに足したときの (ファイル, 足す前の長さ)。この後で取りやめるときは、呼んだ側が [`truncate`] で戻す
    #[allow(clippy::type_complexity)]
    pub fn finish(mut self) -> Result<(Option<(PathBuf, PathBuf)>, Option<(PathBuf, u64)>)> {
        if let Some(mut file) = self.file.take() {
            file.flush()?;
        }
        self.done = true;
        let notes: Vec<Converted> = std::mem::take(&mut self.converted).into_iter().flatten().filter(|n| n.count > 0).collect();
        if !notes.is_empty() {
            CONVERTED.lock().expect("文字にして書いた列").get_or_insert_with(HashMap::new).insert(self.target.path.clone(), notes);
        }
        Ok((self.part.take(), self.undo.take()))
    }
}

/// じかに足したファイルを、足す前の長さに戻す
pub fn truncate(path: &Path, len: u64) {
    if let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) {
        let _ = file.set_len(len);
    }
}

impl Drop for CsvOut {
    /// 最後まで書かずに破棄された（途中でエラーになった）ら、一時ファイルを消す
    fn drop(&mut self) {
        if !self.done {
            self.file = None; // 先に閉じる
            if let Some((tmp, _)) = &self.part {
                let _ = std::fs::remove_file(tmp);
            }
            // じかに足していたら、足す前の長さに戻す
            if let Some((path, len)) = &self.undo {
                truncate(path, *len);
            }
        }
    }
}

/// 1つの欄を足す。区切りの文字・引用符・改行があれば、引用符で囲む（中の引用符は2つ重ねる）
fn push_field(text: &mut String, value: &str, def: &CsvOutDef) {
    let (delimiter, quote) = (def.delimiter as char, def.quote as char);
    if !value.contains([delimiter, quote, '\r', '\n']) {
        text.push_str(value);
        return;
    }
    text.push(quote);
    for c in value.chars() {
        if c == quote {
            text.push(quote);
        }
        text.push(c);
    }
    text.push(quote);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 欄を囲む() {
        let def = CsvOutDef { encoding: CsvOutEncoding::Utf8, header: true, delimiter: b',', quote: b'"', null: String::new() };
        let field = |v: &str| {
            let mut text = String::new();
            push_field(&mut text, v, &def);
            text
        };
        assert_eq!(field("東京"), "東京");
        assert_eq!(field(" 前後の空白 "), " 前後の空白 ");
        assert_eq!(field("a,b"), "\"a,b\"");
        assert_eq!(field("彼は\"はい\"と言った"), "\"彼は\"\"はい\"\"と言った\"");
        assert_eq!(field("1行目\n2行目"), "\"1行目\n2行目\"");
    }
}
