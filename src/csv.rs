//! CSV の取り込み（.ysgio の CSV 定義。spec §3B）。
//!
//! 定義（列の名前・型・読み方）にそって、CSV を DataFusion の DataFrame として読む。
//! 読んだ後は Parquet と同じ扱い（STREAM・LOOKUP・内側 FOREACH・データセットの並び）。
//! - 列はいったん全部を文字列として読み、宣言の型にエンジンで直す（型どおりに読めない値は NULL にして数え、パンドラの箱で知らせる）
//! - 見出しがあれば、見出しの名前と宣言の名前が一致するかを確かめる（列のずれに気づくため）

use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use chrono::{NaiveDate, NaiveDateTime};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringArray, TimestampMicrosecondBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::*;

use crate::parser::{CsvColumn, CsvDef, CsvEncoding, CsvParser, CsvType};

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// 定義ファイルの名前（エラー表示用）
fn file_name(path: &Path) -> String {
    path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

/// 読めなかった値の記録（データセット・列ごと。パンドラの箱に入れる）
#[derive(Debug, Clone, PartialEq)]
pub struct CsvNote {
    pub dataset: String,
    pub column: String,
    pub kind: CsvNoteKind,
    pub count: u64,
    /// 最初の値
    pub example: String,
}

/// 記録の種類
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CsvNoteKind {
    /// 宣言の型として読めず、NULL にした
    Parse(CsvType),
    /// Shift_JIS として読めないバイトがあり、「�」にした（文字化け）
    Mojibake,
    /// Excel のエラーのセル（#N/A など）を、NULL にした
    CellError,
    /// 項目の数が、列の数より少ない行: 足りない項目を NULL にした（SAS の MISSOVER に当たる）
    ShortRow,
    /// 項目の数が、列の数より多い行: 多い項目を捨てた
    LongRow,
}

/// 1回の実行の、読めなかった値の記録
#[derive(Debug, Default)]
pub struct CsvNotes(Mutex<Vec<CsvNote>>, Mutex<Vec<String>>, Mutex<Vec<ReadFile>>, Mutex<Vec<(String, String)>>);

/// 読んだ CSV のファイルと、読み始めたときの大きさ・更新日時（読んでいる間の書き換えを見つける。spec §3B.3）
#[derive(Debug)]
struct ReadFile {
    dataset: String,
    path: PathBuf,
    meta: Option<FileMeta>,
}

/// ファイルの大きさと更新日時
type FileMeta = (u64, std::time::SystemTime);

fn file_meta(path: &Path) -> Option<FileMeta> {
    let m = std::fs::metadata(path).ok()?;
    Some((m.len(), m.modified().ok()?))
}

/// 読んでいる間に書き換わった（消えた）CSV のファイル
#[derive(Debug, PartialEq)]
pub struct ChangedFile {
    pub dataset: String,
    /// ファイル名
    pub file: String,
    /// 変わり方（「大きさ 120 → 150 バイト、更新日時 … → …」「消えました」）
    pub detail: String,
}

impl CsvNotes {
    fn add(&self, dataset: &str, column: &str, kind: CsvNoteKind, count: u64, example: &str) {
        let mut notes = self.0.lock().unwrap();
        match notes.iter_mut().find(|n| n.dataset == dataset && n.column == column && n.kind == kind) {
            Some(n) => n.count += count,
            None => notes.push(CsvNote { dataset: dataset.into(), column: column.into(), kind, count, example: example.into() }),
        }
    }

    /// UTF-8 として読めず、Shift_JIS と判断したデータセットを記録する（統計に出す）
    fn add_sjis(&self, dataset: &str) {
        let mut list = self.1.lock().unwrap();
        if !list.iter().any(|d| d == dataset) {
            list.push(dataset.to_string());
        }
    }

    /// 値が多いので DB に送らなかった条件（データセットと、条件の説明）を記録する（統計に出す）
    pub(crate) fn add_unsent(&self, dataset: &str, what: String) {
        let mut list = self.3.lock().unwrap();
        let note = (dataset.to_string(), what);
        if !list.contains(&note) {
            list.push(note);
        }
    }

    pub fn take_unsent(&self) -> Vec<(String, String)> {
        std::mem::take(&mut self.3.lock().unwrap())
    }

    /// 読み始めるファイルを記録する（同じファイルは最初の1回だけ）
    fn add_read(&self, dataset: &str, path: &Path) {
        let mut list = self.2.lock().unwrap();
        if !list.iter().any(|f| f.path == path) {
            list.push(ReadFile { dataset: dataset.to_string(), path: path.to_path_buf(), meta: file_meta(path) });
        }
    }

    /// 読み始めてから今までに、書き換わった・消えたファイル（取り出した分は消える）
    pub fn take_changed(&self) -> Vec<ChangedFile> {
        let time = |t: std::time::SystemTime| chrono::DateTime::<chrono::Local>::from(t).format("%Y-%m-%d %H:%M:%S%.3f").to_string();
        std::mem::take(&mut *self.2.lock().unwrap())
            .into_iter()
            .filter_map(|f| {
                let before = f.meta?;
                let detail = match file_meta(&f.path) {
                    None => "消えました".to_string(),
                    Some(now) if now == before => return None,
                    Some((size, modified)) => {
                        let mut parts = Vec::new();
                        if size != before.0 {
                            parts.push(format!("大きさ {} → {size} バイト", before.0));
                        }
                        if modified != before.1 {
                            parts.push(format!("更新日時 {} → {}", time(before.1), time(modified)));
                        }
                        parts.join("、")
                    }
                };
                Some(ChangedFile { dataset: f.dataset, file: file_name(&f.path), detail })
            })
            .collect()
    }

    /// Shift_JIS と判断したデータセット（取り出した分は消える）
    pub fn take_sjis(&self) -> Vec<String> {
        std::mem::take(&mut self.1.lock().unwrap())
    }

    /// 記録を取り出す（取り出した分は消える）
    pub fn take(&self) -> Vec<CsvNote> {
        std::mem::take(&mut self.0.lock().unwrap())
    }
}

/// CSV のライブラリの CSV を読む（リファレンス 14章）。列は parser= の決め方で決める（columns_of）。
/// dataset はデータセット名（エラー・パンドラの箱の表示用）
pub async fn read(ctx: &SessionContext, def: &CsvDef, csv_path: &Path, dataset: &str, notes: &Arc<CsvNotes>) -> Result<DataFrame> {
    let at = |m: String| plan_err(format!("データセット「{dataset}」: {m}"));
    let mut def = def.clone();
    def.columns = columns_of(csv_path, &def).map_err(at)?;
    if let Some(row) = &def.rownum {
        if def.columns.iter().any(|c| crate::names::same(&c.name, row)) {
            return Err(at(format!("rownum= の変数「{row}」は、入力の列と同じ名前です（別の名前にしてください）")));
        }
    }
    if def.parser == CsvParser::Whole {
        def = whole_line(def);
    }
    read_text(ctx, def, dataset, csv_path, dataset, notes).await
}

/// parser=self の列の名前（sys.file と同じ）
const LINE: &str = "line";

/// parser=self: 1行を丸ごと 1 つの欄として読む読み方（区切り・引用符は、文字の行に現れない制御文字にする。見出しは無い）
fn whole_line(mut def: CsvDef) -> CsvDef {
    (def.header, def.delimiter, def.quote) = (false, 1, 2);
    def
}

/// CSV の CSV の列（名前と型）。parser=text は見出しの名前でどの列も文字列、parser=auto は先頭の行から型を推測、parser=self は line の 1 列
pub fn columns_of(csv: &Path, def: &CsvDef) -> std::result::Result<Vec<CsvColumn>, String> {
    let text = |name: String| CsvColumn { name, ty: CsvType::Str, format: None, line: 0 };
    if def.parser == CsvParser::Whole {
        return Ok(vec![text(LINE.to_string())]);
    }
    let names = header_columns(csv, def)?;
    // Excel のテーブルは、列の型をセルの型から決める（parser= は見ない）
    if def.excel.as_ref().is_some_and(|e| e.table) {
        let types = crate::excel::csv_text(csv, def)?.types.unwrap_or_default();
        return Ok(names.into_iter().enumerate().map(|(i, name)| CsvColumn { name, ty: types.get(i).copied().unwrap_or(CsvType::Str), format: None, line: 0 }).collect());
    }
    if def.parser == CsvParser::Text {
        return Ok(names.into_iter().map(text).collect());
    }
    // parser=auto: 先頭の INFER_ROWS 行を文字列として読んで、列ごとに型を推測する
    let csv_name = file_name(csv);
    let fail = |e: String| format!("{csv_name} を読めません: {e}");
    let encoding = detect_encoding(csv, def).map_err(|e| fail(e.to_string()))?;
    let mut fields: Vec<Field> = names.iter().map(|n| Field::new(n, DataType::Utf8, true)).collect();
    // Excel の文字の並びには、最後に行番号の欄がある（型の推測には使わない）
    if def.excel.is_some() {
        fields.push(Field::new(crate::excel::ROW_HEADER, DataType::Utf8, true));
    }
    let reader = datafusion::arrow::csv::ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .with_header(def.header)
        .with_delimiter(def.delimiter)
        .with_quote(def.quote)
        .with_batch_size(INFER_ROWS)
        .build(flex(open_text(csv, def, encoding).map_err(|e| fail(e.to_string()))?, def, names.len(), &Default::default()))
        .map_err(|e| fail(e.to_string()))?;
    let mut values: Vec<Vec<String>> = vec![Vec::new(); names.len()];
    let mut rows = 0;
    for batch in reader {
        let batch = batch.map_err(|e| fail(e.to_string()))?;
        let take = batch.num_rows().min(INFER_ROWS - rows);
        for (i, col) in batch.columns().iter().enumerate().take(names.len()) {
            let strings = col.as_any().downcast_ref::<StringArray>().expect("文字列として読んだ列");
            values[i].extend(strings.iter().take(take).flatten().filter(|v| !v.is_empty() && def.null.as_deref() != Some(v)).map(str::to_string));
        }
        rows += take;
        if rows >= INFER_ROWS {
            break;
        }
    }
    Ok(names
        .into_iter()
        .zip(&values)
        .map(|(name, values)| {
            let g = guess_type(&values.iter().map(String::as_str).collect::<Vec<_>>());
            CsvColumn { name, ty: g.ty, format: g.format.map(str::to_string), line: 0 }
        })
        .collect())
}

/// 推測に使う行数
const INFER_ROWS: usize = 1000;

/// 項目の数が列の数と違った行の記録（Flex が数える）
#[derive(Debug, Default)]
struct FlexSeen {
    /// 少ない行の数と、最初の行（ファイルの何行目か, 項目の数）
    short: u64,
    first_short: (u64, usize),
    /// 多い行の数と、最初の行
    long: u64,
    first_long: (u64, usize),
}

/// CSV の文字の流れを、どの行も項目が n 個になるように直しながら渡す:
/// 少ない行には、空の項目（NULL）を足す。多い行は、n 個より後ろを捨てる。直した行は seen に数える（パンドラの箱に入れる）。
/// 引用符の中の区切り・改行は、項目の中の文字（arrow の CSV の読み方と同じ決まり）。空の行は、そのまま（読み飛ばされる）
struct Flex<R> {
    inner: R,
    n: usize,
    delimiter: u8,
    quote: u8,
    seen: Arc<Mutex<FlexSeen>>,
    /// 直した文字（out[at..] が、まだ渡していない分）
    out: Vec<u8>,
    at: usize,
    chunk: Vec<u8>,
    done: bool,
    /// 項目の中の位置: 0 = 項目の始め、1 = 引用符なしの項目の中、2 = 引用符の中、3 = 引用符の中で引用符を見た所
    state: u8,
    /// 今の行の、区切りの数・文字があったか・n 個より後ろを捨てている途中か
    delimiters: usize,
    any: bool,
    dropping: bool,
    /// 今読んでいる所と、今の行の始めの、ファイルの行番号
    line: u64,
    row_line: u64,
}

impl<R: std::io::Read> Flex<R> {
    fn new(inner: R, def: &CsvDef, n: usize, seen: Arc<Mutex<FlexSeen>>) -> Self {
        let line = def.start.max(1) as u64;
        Flex { inner, n, delimiter: def.delimiter, quote: def.quote, seen, out: Vec::new(), at: 0, chunk: vec![0; 1 << 20], done: false, state: 0, delimiters: 0, any: false, dropping: false, line, row_line: line }
    }

    /// 行の終わり: 少なければ空の項目を足し、直した行を数える
    fn end_row(&mut self) {
        if self.any {
            let fields = self.delimiters + 1;
            if fields != self.n {
                let mut seen = self.seen.lock().unwrap();
                let seen = &mut *seen;
                let (count, first) = if fields < self.n { (&mut seen.short, &mut seen.first_short) } else { (&mut seen.long, &mut seen.first_long) };
                if *count == 0 {
                    *first = (self.row_line, fields);
                }
                *count += 1;
            }
            for _ in fields..self.n {
                self.out.push(self.delimiter);
            }
        }
        (self.state, self.delimiters, self.any, self.dropping) = (0, 0, false, false);
    }

    /// chunk[..len] を直して、out に足す
    fn feed(&mut self, len: usize) {
        let chunk = std::mem::take(&mut self.chunk);
        let mut from = 0; // chunk[from..i] が、まだ out に写していない分
        for (i, &b) in chunk[..len].iter().enumerate() {
            if self.state == 2 {
                if b == self.quote {
                    self.state = 3;
                } else if b == b'\n' {
                    self.line += 1;
                }
                continue;
            }
            if self.state == 3 && b == self.quote {
                self.state = 2; // 引用符の中の「""」は、引用符 1 文字
                continue;
            }
            if b == b'\n' || b == b'\r' {
                if !self.dropping {
                    self.out.extend_from_slice(&chunk[from..i]);
                }
                from = i;
                self.end_row();
                if b == b'\n' {
                    self.line += 1;
                }
                self.row_line = self.line;
            } else if b == self.delimiter {
                self.delimiters += 1;
                self.any = true;
                self.state = 0;
                if self.delimiters == self.n && !self.dropping {
                    // n 個目の項目の終わり: ここから行の終わりまでを捨てる
                    self.out.extend_from_slice(&chunk[from..i]);
                    self.dropping = true;
                }
            } else {
                self.any = true;
                self.state = if b == self.quote && self.state == 0 { 2 } else { 1 };
            }
        }
        if !self.dropping {
            self.out.extend_from_slice(&chunk[from..len]);
        }
        self.chunk = chunk;
    }
}

impl<R: std::io::Read> std::io::Read for Flex<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.at == self.out.len() && !self.done {
            self.out.clear();
            self.at = 0;
            let len = self.inner.read(&mut self.chunk)?;
            if len == 0 {
                self.done = true;
                self.end_row(); // 改行で終わっていない、最後の行
            } else {
                self.feed(len);
            }
        }
        let take = buf.len().min(self.out.len() - self.at);
        buf[..take].copy_from_slice(&self.out[self.at..self.at + take]);
        self.at += take;
        Ok(take)
    }
}

/// 文字の流れの、最初の行（空の行は飛ばす。引用符の中の改行は、項目の中の文字）
fn first_row(mut text: impl std::io::Read, def: &CsvDef) -> std::io::Result<Vec<u8>> {
    let mut row = Vec::new();
    let mut chunk = vec![0; 64 << 10];
    let mut state = 0; // Flex と同じ: 0 = 項目の始め、1 = 項目の中、2 = 引用符の中、3 = 引用符の中で引用符を見た所
    loop {
        let len = text.read(&mut chunk)?;
        if len == 0 {
            return Ok(row);
        }
        for &b in &chunk[..len] {
            match (state, b) {
                (2, b) => state = if b == def.quote { 3 } else { 2 },
                (3, b) if b == def.quote => state = 2,
                (_, b'\n' | b'\r') if is_flex(def) || b == b'\n' => {
                    if !row.is_empty() {
                        row.push(b'\n');
                        return Ok(row);
                    }
                    continue;
                }
                (0, b) if b == def.quote => state = 2,
                (_, b) => state = if b == def.delimiter { 0 } else { 1 },
            }
            row.push(b);
        }
    }
}

/// CSV の先頭の limit 行を、読み方を決める前の姿で返す（エディタの「インポート設定の追加」の表）:
/// (ファイルの何行目から始まる行か, 項目の並び)。start= と見出しは見ない（1 行目から、どの行もただの行）。
/// 区切り・引用符・文字コードだけを使う。項目の数は、行ごとにそのまま。空の行は入れない
pub fn sample_rows(csv: &Path, def: &CsvDef, limit: usize) -> std::result::Result<Vec<(u64, Vec<String>)>, String> {
    use std::io::Read;
    let csv_name = file_name(csv);
    let fail = |e: std::io::Error| format!("{csv_name} を読めません: {e}");
    let mut def = CsvDef { start: 1, ..def.clone() };
    if def.parser == CsvParser::Whole {
        def = whole_line(def);
    }
    let encoding = detect_encoding(csv, &def).map_err(fail)?;
    let mut text = open_text(csv, &def, encoding).map_err(fail)?;
    let mut rows: Vec<(u64, Vec<String>)> = Vec::new();
    let (mut fields, mut field): (Vec<String>, Vec<u8>) = (Vec::new(), Vec::new());
    let (mut state, mut any, mut line, mut row_line) = (0u8, false, 1u64, 1u64); // state は Flex と同じ
    let mut chunk = vec![0; 64 << 10];
    let mut end_row = |fields: &mut Vec<String>, field: &mut Vec<u8>, any: &mut bool, row_line: u64| {
        if *any {
            fields.push(String::from_utf8_lossy(field).into_owned());
            rows.push((row_line, std::mem::take(fields)));
        }
        field.clear();
        *any = false;
        rows.len() >= limit
    };
    'read: loop {
        let len = text.read(&mut chunk).map_err(fail)?;
        if len == 0 {
            end_row(&mut fields, &mut field, &mut any, row_line);
            break;
        }
        for &b in &chunk[..len] {
            if b == b'\n' {
                line += 1;
            }
            match (state, b) {
                (2, b) if b == def.quote => state = 3,
                (2, b) => field.push(b),
                (3, b) if b == def.quote => {
                    field.push(b);
                    state = 2;
                }
                (_, b'\n' | b'\r') if is_flex(&def) || b == b'\n' => {
                    if end_row(&mut fields, &mut field, &mut any, row_line) {
                        break 'read;
                    }
                    (state, row_line) = (0, line);
                }
                (_, b'\r') => {} // parser=self: 行の終わりの \r は、行の文字に入れない
                (0, b) if b == def.quote => (state, any) = (2, true),
                (_, b) if b == def.delimiter => {
                    fields.push(String::from_utf8_lossy(&field).into_owned());
                    field.clear();
                    (state, any) = (0, true);
                }
                (_, b) => {
                    field.push(b);
                    (state, any) = (1, true);
                }
            }
        }
    }
    drop(end_row);
    Ok(rows)
}

/// 項目の数を直しながら読む CSV か（Excel は、もうそろえてある。parser=self は 1 行が 1 つの項目）
fn is_flex(def: &CsvDef) -> bool {
    def.excel.is_none() && !(def.delimiter == 1 && def.quote == 2)
}

/// 文字の流れ text を、項目の数を直す流れで包む（直さない CSV は、そのまま）
fn flex(text: Box<dyn std::io::Read + Send>, def: &CsvDef, n: usize, seen: &Arc<Mutex<FlexSeen>>) -> Box<dyn std::io::Read + Send> {
    if is_flex(def) { Box::new(Flex::new(text, def, n, seen.clone())) } else { text }
}

/// 推測した列の宣言
#[derive(Debug, PartialEq)]
struct Guess {
    ty: CsvType,
    format: Option<&'static str>,
    note: Option<String>,
}

const DATE_FORMATS: [&str; 2] = ["%Y-%m-%d", "%Y/%m/%d"];
const DATETIME_FORMATS: [&str; 6] =
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M:%S%.f", "%Y/%m/%d %H:%M", "%Y/%m/%dT%H:%M:%S%.f"];

/// 列の値（空の欄は除いたもの）から型を推測する（spec §3B.3。整数 → 実数 → 日付 → 日時 → 文字列）
fn guess_type(values: &[&str]) -> Guess {
    let plain = |ty| Guess { ty, format: None, note: None };
    if values.is_empty() {
        return Guess { ty: CsvType::Str, format: None, note: Some("すべて空だったので文字列".into()) };
    }

    // 先頭が 0 の数字（001）はコードなので文字列
    if let Some(v) = values.iter().find(|v| digits(v).is_some_and(|d| d.len() > 1 && d.starts_with('0'))) {
        return Guess { ty: CsvType::Str, format: None, note: Some(format!("先頭が 0 の値（{v}）があるので文字列")) };
    }
    if values.iter().all(|v| digits(v).is_some()) {
        if let Some(v) = values.iter().find(|v| parse_int(v).is_none()) {
            return Guess { ty: CsvType::Str, format: None, note: Some(format!("整数に収まらない桁の値（{v}）があるので文字列")) };
        }
        return plain(CsvType::Int);
    }
    let is_float = |v: &str| {
        v.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) && v.bytes().any(|b| b.is_ascii_digit()) && v.parse::<f64>().is_ok()
    };
    if values.iter().all(|v| is_float(v)) {
        return plain(CsvType::Float);
    }
    for f in DATE_FORMATS {
        if values.iter().all(|v| NaiveDate::parse_from_str(v, f).is_ok()) {
            return Guess { ty: CsvType::Date, format: (f != DATE_FORMATS[0]).then_some(f), note: None };
        }
    }
    for f in DATETIME_FORMATS {
        if values.iter().all(|v| NaiveDateTime::parse_from_str(v, f).is_ok()) {
            // - の形は書式を書かなくても読める
            let format = (!f.starts_with("%Y-")).then_some(f);
            return Guess { ty: CsvType::DateTime, format, note: None };
        }
    }
    plain(CsvType::Str)
}

/// 符号を除いた数字の部分（数字だけでできているとき）
fn digits(v: &str) -> Option<&str> {
    let d = v.strip_prefix(['-', '+']).unwrap_or(v);
    (!d.is_empty() && d.bytes().all(|b| b.is_ascii_digit())).then_some(d)
}


/// CSV の列の名前（見出しを、名前に書ける形に直したもの。見出しが無ければ 列1・列2…）
pub fn header_columns(csv: &Path, def: &CsvDef) -> std::result::Result<Vec<String>, String> {
    let csv_name = file_name(csv);
    let encoding = detect_encoding(csv, def).map_err(|e| format!("{csv_name} を開けません: {e}"))?;
    let text = open_text(csv, def, encoding).map_err(|e| format!("{csv_name} を開けません: {e}"))?;
    let format = datafusion::arrow::csv::reader::Format::default().with_header(def.header).with_delimiter(def.delimiter).with_quote(def.quote);
    // 列の数は、最初の行（見出し）だけで決める: 後ろの行の項目の数が違っても、ここでは見ない（読むときに直す）
    let first = first_row(text, def).map_err(|e| format!("{csv_name} を読めません: {e}"))?;
    let (schema, _) = format.infer_schema(std::io::Cursor::new(first), Some(1)).map_err(|e| format!("{csv_name} を読めません: {e}"))?;
    if schema.fields().is_empty() {
        return Err(format!("{csv_name} に列がありません（空のファイルか、start= の行より後ろに行がありません）"));
    }
    let mut header: Vec<String> = if def.header {
        schema.fields().iter().map(|f| f.name().to_string()).collect()
    } else {
        (1..=schema.fields().len()).map(|i| format!("列{i}")).collect()
    };
    // Excel の文字の並びの、最後の欄は行番号（列ではない）
    if def.excel.is_some() {
        header.pop();
    }
    Ok(column_names(&header))
}

/// CSV を、読んである定義 def にそって読む。file は定義ファイルの名前（エラー表示用）
pub async fn read_with(ctx: &SessionContext, def: CsvDef, file: &str, csv_path: &Path, dataset: &str, notes: &Arc<CsvNotes>) -> Result<DataFrame> {
    if def.header {
        check_header(&def, csv_path).map_err(|m| plan_err(format!("{file}: {}: {m}", file_name(csv_path))))?;
    }
    read_text(ctx, def, file, csv_path, dataset, notes).await
}

/// CSV を、列の決まった読み方 def で読む。file はエラーの頭に付ける名前
async fn read_text(ctx: &SessionContext, def: CsvDef, file: &str, csv_path: &Path, dataset: &str, notes: &Arc<CsvNotes>) -> Result<DataFrame> {
    let at = |m: String| plan_err(format!("{file}: {m}"));
    let csv_name = file_name(csv_path);

    // いったん全部の列を文字列として読む
    let fields: Vec<Field> = def.columns.iter().map(|c| Field::new(&c.name, DataType::Utf8, true)).collect();
    // ファイルから読む列（Excel は、最後に行番号の欄がある）と、渡す列（rownum= があれば、最後に行番号の列）
    let mut inner = fields.clone();
    if def.excel.is_some() {
        inner.push(Field::new(crate::excel::ROW_HEADER, DataType::Utf8, true));
    }
    let mut fields = fields;
    if let Some(row) = &def.rownum {
        fields.push(Field::new(row, DataType::Int64, true));
    }
    let schema = Schema::new(fields);
    let encoding = detect_encoding(csv_path, &def).map_err(|e| at(format!("{csv_name} を開けません: {e}")))?;
    if def.encoding == CsvEncoding::Auto && encoding == CsvEncoding::Sjis {
        notes.add_sjis(dataset);
    }
    notes.add_read(dataset, csv_path);
    // Excel のエラーのセル（#N/A など）は NULL にして、列ごとに数を知らせる
    if def.excel.is_some() {
        let made = crate::excel::csv_text(csv_path, &def).map_err(&at)?;
        for (i, count, first) in made.errors.iter() {
            if let Some(c) = def.columns.get(*i) {
                notes.add(dataset, &c.name, CsvNoteKind::CellError, *count, first);
            }
        }
    }
    // 読みながら（Shift_JIS なら UTF-8 に直して）渡す。写しは作らない。
    // DataFusion の CSV の読み込みは使わない: ファイルを 8 KB ずつ読むので、遠い共有フォルダでは往復が増える。
    // 自前の流れは、大きなバッファ（READ_BUFFER）で読み、文字を列に直す作業を別のスレッドで進める
    let schema = Arc::new(schema);
    let part = TextStream {
        schema: schema.clone(),
        inner: Arc::new(Schema::new(inner)),
        path: csv_path.to_path_buf(),
        def: def.clone(),
        encoding,
        dataset: dataset.to_string(),
        notes: notes.clone(),
    };
    let table = datafusion::catalog::streaming::StreamingTable::try_new(schema, vec![Arc::new(part)])?;
    let df = ctx.read_table(Arc::new(table))?;

    // 宣言の型に直す（文字列の列はそのまま）。空の欄は読み込みの時点で NULL。null= の文字も NULL にする
    let exprs: Vec<Expr> = def
        .columns
        .iter()
        .map(|c| {
            let value = match &def.null {
                Some(n) => nullif(ident(&c.name), lit(n.as_str())),
                None => ident(&c.name),
            };
            match c.ty {
                CsvType::Str => value.alias(&c.name),
                ty => {
                    let udf = ParseUdf::new(dataset, &c.name, ty, c.format.clone(), notes.clone());
                    ScalarUDF::new_from_impl(udf).call(vec![value]).alias(&c.name)
                }
            }
        })
        .chain(def.rownum.iter().map(|row| ident(row)))
        .collect();
    df.select(exprs)
}

/// 見出しの名前と宣言の名前が（大文字小文字を区別せずに）一致するかを確かめる
fn check_header(def: &CsvDef, csv_path: &Path) -> std::result::Result<(), String> {
    let encoding = detect_encoding(csv_path, def).map_err(|e| format!("開けません: {e}"))?;
    let text = open_text(csv_path, def, encoding).map_err(|e| format!("開けません: {e}"))?;
    let format = datafusion::arrow::csv::reader::Format::default()
        .with_header(true)
        .with_delimiter(def.delimiter)
        .with_quote(def.quote);
    let (schema, _) = format.infer_schema(text, Some(1)).map_err(|e| format!("見出しを読めません: {e}"))?;
    let header: Vec<String> = schema.fields().iter().map(|f| f.name().to_string()).collect();
    let declared: Vec<&str> = def.columns.iter().map(|c| c.name.as_str()).collect();
    // 名前に書けない文字は _ に直した形で比べる（宣言の自動の書き込みと同じ直し方）
    let names = column_names(&header);
    let same = names.len() == declared.len() && names.iter().zip(&declared).all(|(h, d)| crate::names::same(h, d));
    if same {
        return Ok(());
    }
    Err(format!(
        "見出しの列と、定義の列の宣言が合いません（見出し: {}、宣言: {}）。列の順に、見出しと同じ名前で宣言します（名前を変えるときは、スクリプトで keep=(列 -> 変数) と書きます）",
        header.join(" "),
        declared.join(" ")
    ))
}

/// UTF-8 かどうかを確かめる長さ
const DETECT_BYTES: usize = 1 << 20;

/// 実際に読む文字コード（utf8 か sjis）。auto なら、BOM があるか先頭 1MB が UTF-8 として読めれば UTF-8、読めなければ Shift_JIS
fn detect_encoding(path: &Path, def: &CsvDef) -> std::io::Result<CsvEncoding> {
    use std::io::Read;
    // Excel のシートは、UTF-8 の文字の並びに直してから読む
    if def.excel.is_some() {
        return Ok(CsvEncoding::Utf8);
    }
    if def.encoding != CsvEncoding::Auto {
        return Ok(def.encoding);
    }
    let mut head = Vec::new();
    std::fs::File::open(path)?.take(DETECT_BYTES as u64).read_to_end(&mut head)?;
    if head.starts_with(b"\xEF\xBB\xBF") {
        return Ok(CsvEncoding::Utf8);
    }
    Ok(match std::str::from_utf8(&head) {
        Ok(_) => CsvEncoding::Utf8,
        // 途中で切った文字（最後の数バイト）は、読めないうちに数えない
        Err(e) if e.error_len().is_none() => CsvEncoding::Utf8,
        Err(_) => CsvEncoding::Sjis,
    })
}

/// ファイルを1回に読む大きさ。標準の 8 KB だと、2.5 GB の CSV で 30 万回読みに行く。
/// 遠い共有フォルダ（1回の往復に時間がかかる所）では、回数を減らすほうが効く。手元の SSD でも 1 MB 以上で 1〜2 割速い
const READ_BUFFER: usize = 4 << 20;

/// CSV を UTF-8 の文字の流れとして開く: BOM を飛ばし、start= の行まで飛ばし、Shift_JIS なら UTF-8 に直す
fn open_text(path: &Path, def: &CsvDef, encoding: CsvEncoding) -> std::io::Result<Box<dyn std::io::Read + Send>> {
    use std::io::BufRead;
    // Excel のシート・テーブルは、CSV の文字の並びに直したものを読む（start= の行は、直すときに飛ばしてある）
    if def.excel.is_some() {
        let made = crate::excel::csv_text(path, def).map_err(std::io::Error::other)?;
        return Ok(Box::new(std::io::Cursor::new(made.text.as_ref().clone())));
    }
    let mut r = std::io::BufReader::with_capacity(READ_BUFFER, std::fs::File::open(path)?);
    if encoding != CsvEncoding::Sjis && r.fill_buf()?.starts_with(b"\xEF\xBB\xBF") {
        r.consume(3);
    }
    // 開始行より前の行を飛ばす（Shift_JIS の2バイト目に改行の 0x0A は現れないので、バイトのまま数えてよい）
    let mut skipped = Vec::new();
    for _ in 1..def.start {
        skipped.clear();
        if r.read_until(b'\n', &mut skipped)? == 0 {
            break;
        }
    }
    Ok(if encoding == CsvEncoding::Sjis {
        Box::new(encoding_rs_io::DecodeReaderBytesBuilder::new().encoding(Some(encoding_rs::SHIFT_JIS)).bom_override(false).build(r))
    } else {
        Box::new(r)
    })
}

/// CSV を、読みながら（Shift_JIS なら UTF-8 に直して）DataFusion に渡す（1本の流れ）
#[derive(Debug)]
struct TextStream {
    /// 渡す列（rownum= があれば、最後に行番号の列）
    schema: datafusion::arrow::datatypes::SchemaRef,
    /// ファイルから読む列（どれも文字列。Excel は、最後に行番号の欄）
    inner: datafusion::arrow::datatypes::SchemaRef,
    path: PathBuf,
    def: CsvDef,
    encoding: CsvEncoding,
    dataset: String,
    notes: Arc<CsvNotes>,
}

/// 文字化けした値（Shift_JIS として読めないバイトがあり「�」になった値）を列ごとに数える。
/// Shift_JIS の文字で U+FFFD になるものは無いので、「�」があれば読めないバイトがあったとわかる
fn count_mojibake(batch: &datafusion::arrow::record_batch::RecordBatch, dataset: &str, notes: &CsvNotes) {
    for (field, col) in batch.schema().fields().iter().zip(batch.columns()) {
        let Some(strings) = col.as_any().downcast_ref::<StringArray>() else { continue };
        let mut hits = strings.iter().flatten().filter(|v| v.contains('\u{FFFD}'));
        if let Some(first) = hits.next() {
            notes.add(dataset, field.name(), CsvNoteKind::Mojibake, 1 + hits.count() as u64, first);
        }
    }
}

impl datafusion::physical_plan::streaming::PartitionStream for TextStream {
    fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<datafusion::execution::TaskContext>) -> datafusion::physical_plan::SendableRecordBatchStream {
        let mut builder = datafusion::physical_plan::stream::RecordBatchReceiverStream::builder(self.schema.clone(), 2);
        let tx = builder.tx();
        let (schema, inner, path, def, encoding) = (self.schema.clone(), self.inner.clone(), self.path.clone(), self.def.clone(), self.encoding);
        let (dataset, notes) = (self.dataset.clone(), self.notes.clone());
        builder.spawn_blocking(move || {
            let name = file_name(&path);
            let fail = |e: String| DataFusionError::Execution(format!("{name}: {e}"));
            let text = open_text(&path, &def, encoding).map_err(|e| fail(format!("開けません: {e}")))?;
            // rownum=: 行番号の列を付ける。CSV は、データの行を 1 から数える。Excel は、行ごとに付いている Excel の行番号
            let n = def.columns.len();
            // 項目の数が列の数と違う行は、直して読む（少なければ NULL、多ければ捨てる）。直した行は、パンドラの箱に入れる
            let seen: Arc<Mutex<FlexSeen>> = Default::default();
            let mut read_rows = 0i64;
            let mut shape = |b: datafusion::arrow::record_batch::RecordBatch| -> Result<datafusion::arrow::record_batch::RecordBatch> {
                let mut columns = b.columns()[..n].to_vec();
                if def.rownum.is_some() {
                    let rows: datafusion::arrow::array::Int64Array = match (def.excel.is_some(), b.columns().get(n).and_then(|c| c.as_any().downcast_ref::<StringArray>())) {
                        (true, Some(numbers)) => numbers.iter().map(|v| v.and_then(|s| s.parse::<i64>().ok())).collect(),
                        _ => (read_rows + 1..=read_rows + b.num_rows() as i64).map(Some).collect(),
                    };
                    columns.push(Arc::new(rows));
                }
                read_rows += b.num_rows() as i64;
                Ok(datafusion::arrow::record_batch::RecordBatch::try_new(schema.clone(), columns)?)
            };
            let reader = datafusion::arrow::csv::ReaderBuilder::new(inner)
                .with_header(def.header)
                .with_delimiter(def.delimiter)
                .with_quote(def.quote)
                .with_batch_size(8192)
                .build_buffered(std::io::BufReader::with_capacity(READ_BUFFER, flex(text, &def, n, &seen)))
                .map_err(|e| fail(e.to_string()))?;
            for batch in reader {
                let batch = batch.map_err(|e| fail(e.to_string())).and_then(&mut shape);
                if let (Ok(b), CsvEncoding::Sjis) = (&batch, encoding) {
                    count_mojibake(b, &dataset, &notes);
                }
                let stop = batch.is_err();
                if tx.blocking_send(batch).is_err() || stop {
                    break;
                }
            }
            let seen = seen.lock().unwrap();
            for (kind, count, (line, fields)) in [(CsvNoteKind::ShortRow, seen.short, seen.first_short), (CsvNoteKind::LongRow, seen.long, seen.first_long)] {
                if count > 0 {
                    notes.add(&dataset, &n.to_string(), kind, count, &format!("{name} の {line} 行目（項目 {fields} 個）"));
                }
            }
            Ok(())
        });
        builder.build()
    }
}

/// 見出しの名前を、定義に書ける名前に直す（空白・記号は _ に。空なら 列1…。大文字小文字だけ違う名前・重複には _2… を付ける）
fn column_names(header: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for (i, h) in header.iter().enumerate() {
        let mut name: String = h
            .chars()
            .map(|c| if crate::parser::is_plain_name(&c.to_string()) && c != '.' { c } else { '_' })
            .collect();
        if name.is_empty() || !crate::parser::is_plain_name(&name) {
            name = if name.trim_matches('_').is_empty() { format!("列{}", i + 1) } else { format!("{name}_") };
        }
        let base = name.clone();
        let mut n = 2;
        while names.iter().any(|m| crate::names::same(m, &name)) {
            name = format!("{base}_{n}");
            n += 1;
        }
        names.push(name);
    }
    names
}

/// 文字列の列を宣言の型に直す関数（DataFusion の UDF）。読めない値は NULL にして数える
#[derive(Debug)]
pub(crate) struct ParseUdf {
    dataset: String,
    column: String,
    ty: CsvType,
    format: Option<String>,
    notes: Arc<CsvNotes>,
    signature: Signature,
}

impl ParseUdf {
    pub(crate) fn new(dataset: &str, column: &str, ty: CsvType, format: Option<String>, notes: Arc<CsvNotes>) -> Self {
        // Volatile: 条件の書き換えで同じ値を2回直す（読めない値を2回数える）ことが無いように
        let signature = Signature::exact(vec![DataType::Utf8], Volatility::Volatile);
        ParseUdf { dataset: dataset.into(), column: column.into(), ty, format, notes, signature }
    }

    pub(crate) fn out_type(&self) -> DataType {
        match self.ty {
            CsvType::Str => DataType::Utf8,
            CsvType::Int => DataType::Int64,
            CsvType::Float => DataType::Float64,
            CsvType::Bool => DataType::Boolean,
            CsvType::Date => DataType::Date32,
            CsvType::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
        }
    }
}

impl PartialEq for ParseUdf {
    fn eq(&self, other: &Self) -> bool {
        self.dataset == other.dataset && self.column == other.column && self.ty == other.ty && self.format == other.format
    }
}

impl Eq for ParseUdf {}

impl Hash for ParseUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.dataset.hash(state);
        self.column.hash(state);
        self.format.hash(state);
    }
}

impl ScalarUDFImpl for ParseUdf {
    fn name(&self) -> &str {
        "etl_csv_parse"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.out_type())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let array = args.args[0].to_array(args.number_rows)?;
        let array = datafusion::arrow::compute::cast(&array, &DataType::Utf8)?;
        Ok(ColumnarValue::Array(self.parse(&array)))
    }
}

impl ParseUdf {
    /// 文字列の列（Utf8）を、宣言の型に直す。読めない値は NULL にして数える（DB の表を読むときにも使う。src/db_in.rs）
    pub(crate) fn parse(&self, array: &ArrayRef) -> ArrayRef {
        let strings = array.as_any().downcast_ref::<StringArray>().expect("文字列に直した列");
        let mut failed = 0u64;
        let mut example: Option<String> = None;
        let mut fail = |s: &str| {
            failed += 1;
            example.get_or_insert_with(|| s.to_string());
        };
        let result: ArrayRef = match self.ty {
            CsvType::Str => array.clone(),
            CsvType::Int => {
                let mut b = Int64Builder::with_capacity(strings.len());
                for v in strings.iter() {
                    b.append_option(v.and_then(|s| parse_int(s).or_else(|| { fail(s); None })));
                }
                Arc::new(b.finish())
            }
            CsvType::Float => {
                let mut b = Float64Builder::with_capacity(strings.len());
                for v in strings.iter() {
                    b.append_option(v.and_then(|s| s.trim().parse::<f64>().ok().or_else(|| { fail(s); None })));
                }
                Arc::new(b.finish())
            }
            CsvType::Bool => {
                let mut b = BooleanBuilder::with_capacity(strings.len());
                for v in strings.iter() {
                    b.append_option(v.and_then(|s| parse_bool(s).or_else(|| { fail(s); None })));
                }
                Arc::new(b.finish())
            }
            CsvType::Date => {
                let mut b = Date32Builder::with_capacity(strings.len());
                let fmt = self.format.as_deref();
                for v in strings.iter() {
                    b.append_option(v.and_then(|s| parse_date(s, fmt).or_else(|| { fail(s); None })));
                }
                Arc::new(b.finish())
            }
            CsvType::DateTime => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(strings.len());
                let fmt = self.format.as_deref();
                for v in strings.iter() {
                    b.append_option(v.and_then(|s| parse_datetime(s, fmt).or_else(|| { fail(s); None })));
                }
                Arc::new(b.finish())
            }
        };
        if failed > 0 {
            self.notes.add(&self.dataset, &self.column, CsvNoteKind::Parse(self.ty), failed, example.as_deref().unwrap_or(""));
        }
        result
    }
}

fn parse_int(s: &str) -> Option<i64> {
    s.trim().parse::<i64>().ok()
}

fn parse_bool(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Some(true),
        "false" | "0" => Some(false),
        _ => None,
    }
}

const EPOCH: NaiveDate = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();

/// 日付（1970-01-01 からの日数）。書式が無ければ 2026-01-31 の形
fn parse_date(s: &str, fmt: Option<&str>) -> Option<i32> {
    let d = NaiveDate::parse_from_str(s.trim(), fmt.unwrap_or("%Y-%m-%d")).ok()?;
    i32::try_from((d - EPOCH).num_days()).ok()
}

/// 日時（1970-01-01 00:00:00 からのマイクロ秒）。書式が無ければ 2026-01-31 10:30:00 の形（T 区切り・秒より細かい部分もよい）
fn parse_datetime(s: &str, fmt: Option<&str>) -> Option<i64> {
    let s = s.trim();
    let dt = match fmt {
        Some(f) => NaiveDateTime::parse_from_str(s, f).ok()?,
        None => ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M"]
            .iter()
            .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())?,
    };
    Some(dt.and_utc().timestamp_micros())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 値を読む() {
        assert_eq!(parse_int(" 12 "), Some(12));
        assert_eq!(parse_int("1,234"), None);
        assert_eq!(parse_date("2026/01/31", Some("%Y/%m/%d")), Some(20484));
        assert_eq!(parse_date("2026-01-31", None), Some(20484));
        assert_eq!(parse_date("2026/02/30", Some("%Y/%m/%d")), None);
        assert_eq!(parse_datetime("2026-01-31 10:30:00", None), Some(20484 * 86_400_000_000 + 37_800_000_000));
        assert_eq!(parse_datetime("2026-01-31T10:30:00.5", None), Some(20484 * 86_400_000_000 + 37_800_500_000));
        assert_eq!(parse_bool("TRUE"), Some(true));
    }

    #[test]
    fn 読んでいる間の書き換えを見つける() {
        let dir = std::env::temp_dir().join(format!("etl_csv_changed_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (a, b, c) = (dir.join("a.csv"), dir.join("b.csv"), dir.join("c.csv"));
        for p in [&a, &b, &c] {
            std::fs::write(p, "x\n1\n").unwrap();
        }
        let notes = CsvNotes::default();
        notes.add_read("csv.a", &a);
        notes.add_read("csv.b", &b);
        notes.add_read("csv.c", &c);
        notes.add_read("csv.a", &a); // 同じファイルは最初の1回だけ
        std::fs::write(&a, "x\n1\n2\n").unwrap();
        std::fs::remove_file(&c).unwrap();
        let changed = notes.take_changed();
        assert_eq!(changed.len(), 2, "{changed:?}");
        assert_eq!((changed[0].dataset.as_str(), changed[0].file.as_str()), ("csv.a", "a.csv"));
        assert!(changed[0].detail.starts_with("大きさ 4 → 6 バイト"), "{}", changed[0].detail);
        assert_eq!(changed[1], ChangedFile { dataset: "csv.c".into(), file: "c.csv".into(), detail: "消えました".into() });
        assert!(notes.take_changed().is_empty());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 1 バイトずつ渡す流れ（かたまりの切れ目が、どこに来ても同じ結果になるのを確かめる）
    struct Slow<'a>(&'a [u8]);
    impl std::io::Read for Slow<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.0.len().min(1).min(buf.len());
            buf[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    #[test]
    fn 項目の数を直す() {
        use std::io::Read;
        let def = CsvDef::text();
        let fix = |text: &str| {
            let seen: Arc<Mutex<FlexSeen>> = Default::default();
            let mut whole = String::new();
            Flex::new(text.as_bytes(), &def, 3, seen.clone()).read_to_string(&mut whole).unwrap();
            let mut slow = String::new();
            Flex::new(Slow(text.as_bytes()), &def, 3, seen.clone()).read_to_string(&mut slow).unwrap();
            assert_eq!(whole, slow, "{text:?}");
            let s = seen.lock().unwrap();
            (whole, s.short / 2, s.first_short, s.long / 2, s.first_long)
        };
        // そろっている行・空の行は、そのまま
        assert_eq!(fix("a,b,c\n1,2,3\n\n"), ("a,b,c\n1,2,3\n\n".into(), 0, (0, 0), 0, (0, 0)));
        // 少ない行には空の項目を足し、多い行は後ろを捨てる（行番号は、ファイルの行）
        assert_eq!(fix("a,b,c\n1\n1,2,3,4,5\n1,2"), ("a,b,c\n1,,\n1,2,3\n1,2,".into(), 2, (2, 1), 1, (3, 5)));
        // 引用符の中の区切り・改行・「""」は、項目の中の文字。項目の途中の引用符は、ただの文字
        assert_eq!(fix("\"a,x\",b,c\r\n\"1\n2\",\"3\"\"4\"\r\n5\" x,6,7,8\r\n"), ("\"a,x\",b,c\r\n\"1\n2\",\"3\"\"4\",\r\n5\" x,6,7\r\n".into(), 1, (2, 2), 1, (4, 4)));
        // 最初の行だけを取り出す（空の行は飛ばす。引用符の中の改行は、行の途中）
        assert_eq!(first_row(Slow(b"\r\n\"a\nb\",c\r\n1,2,3\n"), &def).unwrap(), b"\"a\nb\",c\n");
        assert_eq!(first_row(Slow(b"a,b"), &def).unwrap(), b"a,b");
    }

    #[test]
    fn 見出しを名前に直す() {
        let h = |v: &[&str]| column_names(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(h(&["売上 金額", "", "Code", "CODE", "end", "a(b)"]), ["売上_金額", "列2", "Code", "CODE_2", "end_", "a_b_"]);
    }
}
