//! EXCEL のライブラリ（リファレンス 13章）: Excel のファイル（.xlsx）1 つがライブラリで、
//! 中のシートとテーブルが、そのままデータセットになる（読むだけ）。
//!
//! 読むときは、シート（かテーブル）の中身を、いったん CSV の文字の並びに直して、CSV の読み込み（src/csv.rs）に渡す。
//! こうすると、列の名前の決め方・型の推測（parser=auto）・画面での表示が、CSV と同じ決まりで動く。

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use calamine::{Data, Range, Reader, SheetType, Xlsx};

use crate::parser::{CsvDef, CsvType};

/// EXCEL のライブラリの中の、読む相手（CsvDef に入れる。ライブラリの文の段階では、名前は空）
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Source {
    /// Excel の中の、本当の名前（シートの名前か、テーブルの名前）
    pub real: String,
    /// テーブルか（シートなら false）
    pub table: bool,
}

/// Excel のファイルの中の、データセット 1 つ
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    /// データセット名（スクリプトに書ける形に直した名前）
    pub name: String,
    pub source: Source,
}

/// エラーのセル（#N/A など）の記録: (列の番号（0 から）, 個数, 最初の値)
pub type CellErrors = Vec<(usize, u64, String)>;

type Stamp = (PathBuf, Option<std::time::SystemTime>, u64);

fn stamp(path: &Path) -> Stamp {
    let meta = std::fs::metadata(path).ok();
    (path.to_path_buf(), meta.as_ref().and_then(|m| m.modified().ok()), meta.map_or(0, |m| m.len()))
}

/// 読めるファイルか（.xlsx と、マクロ付きの .xlsm）
pub fn is_excel_path(path: &str) -> bool {
    let p = path.to_ascii_lowercase();
    p.ends_with(".xlsx") || p.ends_with(".xlsm")
}

fn open(path: &Path) -> Result<Xlsx<std::io::BufReader<std::fs::File>>, String> {
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    calamine::open_workbook(path).map_err(|e: calamine::XlsxError| format!("{name} を開けません: {e}"))
}

/// シートの名前・テーブルの名前を、データセット名として書ける形に直す:
/// 空白・記号は _ に。数字で始まるなど、そのままでは名前にならないものは、頭に _ を付ける。
/// 同じ名前（大文字小文字だけの違いも）になったものには、_2・_3… を付ける
fn dataset_names(reals: &[String]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for (i, real) in reals.iter().enumerate() {
        let mut name: String = real.chars().map(|c| if c.is_alphanumeric() || c == '_' { c } else { '_' }).collect();
        if !crate::parser::is_plain_name(&name) {
            name = format!("_{name}");
        }
        if !crate::parser::is_plain_name(&name) {
            name = format!("シート{}", i + 1);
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

/// Excel のファイルの中のデータセット: シート（並んでいる順）、その後ろにテーブル（名前の順）。
/// グラフだけのシートは入れない
pub fn entries(path: &Path) -> Result<Vec<Entry>, String> {
    static CACHE: Mutex<Option<(Stamp, Vec<Entry>)>> = Mutex::new(None);
    let key = stamp(path);
    if let Some((k, v)) = &*CACHE.lock().unwrap() {
        if *k == key {
            return Ok(v.clone());
        }
    }
    let mut book = open(path)?;
    let mut sources: Vec<Source> =
        book.sheets_metadata().iter().filter(|s| s.typ == SheetType::WorkSheet).map(|s| Source { real: s.name.clone(), table: false }).collect();
    // テーブルの一覧が読めないファイルは、シートだけを見せる
    if book.load_tables().is_ok() {
        let mut tables: Vec<String> = book.table_names().into_iter().cloned().collect();
        tables.sort();
        sources.extend(tables.into_iter().map(|real| Source { real, table: true }));
    }
    let names = dataset_names(&sources.iter().map(|s| s.real.clone()).collect::<Vec<_>>());
    let out: Vec<Entry> = names.into_iter().zip(sources).map(|(name, source)| Entry { name, source }).collect();
    *CACHE.lock().unwrap() = Some((key, out.clone()));
    Ok(out)
}

/// セルの値を、文字にする（どの列も文字列として読むため）。エラーのセルは None。
/// full は、日付だけのセルも「日付 時刻」の形にする（日時の列にそろえるとき）
fn cell_text(cell: &Data, full: bool) -> Option<String> {
    Some(match cell {
        Data::Empty => String::new(),
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        Data::Int(i) => i.to_string(),
        // 整数の値は、小数点を付けない（Excel の数は、どれも実数で入っている）
        Data::Float(f) if f.fract() == 0.0 && f.abs() < 1e15 => format!("{}", *f as i64),
        Data::Float(f) => crate::display::format_f64(*f),
        Data::Bool(b) => b.to_string(),
        Data::DateTime(d) => match d.as_datetime() {
            // 時刻だけのセル（経過時間・日付の無い時刻）は、時刻だけ
            Some(t) if is_time_only(d) => t.format("%H:%M:%S").to_string(),
            Some(t) if !full && t.time() == chrono::NaiveTime::MIN => t.format("%Y-%m-%d").to_string(),
            Some(t) => t.format("%Y-%m-%d %H:%M:%S").to_string(),
            None => d.as_f64().to_string(),
        },
        Data::Error(_) => return None,
    })
}

/// 時刻だけのセルか（経過時間・日付の無い時刻）
fn is_time_only(d: &calamine::ExcelDateTime) -> bool {
    d.is_duration() || d.as_f64() < 1.0
}

/// Excel の列の文字（0 → A、25 → Z、26 → AA）
fn column_letters(mut index: u32) -> String {
    let mut out = Vec::new();
    loop {
        out.push(b'A' + (index % 26) as u8);
        if index < 26 {
            break;
        }
        index = index / 26 - 1;
    }
    out.reverse();
    String::from_utf8(out).expect("英字")
}

/// テーブルの列の型: 列のセルの型が全部同じなら、その型。まざっていれば（と、値が 1 つも無ければ）文字列。
/// 空のセルとエラーのセルは、数えない
fn column_types(range: &Range<Data>) -> Vec<CsvType> {
    let mut types: Vec<Option<CsvType>> = vec![None; range.width()];
    for row in range.rows() {
        for (ty, cell) in types.iter_mut().zip(row) {
            let this = match cell {
                Data::Empty | Data::Error(_) => continue,
                Data::Int(_) => CsvType::Int,
                Data::Float(f) if f.fract() == 0.0 && f.abs() < 1e15 => CsvType::Int,
                Data::Float(_) => CsvType::Float,
                Data::Bool(_) => CsvType::Bool,
                Data::DateTime(d) if is_time_only(d) => CsvType::Str,
                Data::DateTime(d) if d.as_datetime().is_some_and(|t| t.time() == chrono::NaiveTime::MIN) => CsvType::Date,
                Data::DateTime(_) => CsvType::DateTime,
                Data::String(_) | Data::DateTimeIso(_) | Data::DurationIso(_) => CsvType::Str,
            };
            *ty = Some(match (*ty, this) {
                (None, t) => t,
                (Some(a), b) if a == b => a,
                // 整数と小数がまざる列は実数、日付と日時がまざる列は日時
                (Some(CsvType::Int | CsvType::Float), CsvType::Int | CsvType::Float) => CsvType::Float,
                (Some(CsvType::Date | CsvType::DateTime), CsvType::Date | CsvType::DateTime) => CsvType::DateTime,
                _ => CsvType::Str,
            });
        }
    }
    types.into_iter().map(|t| t.unwrap_or(CsvType::Str)).collect()
}

fn error_text(cell: &Data) -> String {
    match cell {
        Data::Error(e) => e.to_string(),
        _ => String::new(),
    }
}

/// CSV の 1 欄（空の欄は何も書かない＝NULL。ほかは、引用符で囲む）
fn push_field(out: &mut Vec<u8>, text: &str) {
    if text.is_empty() {
        return;
    }
    out.push(b'"');
    for b in text.bytes() {
        if b == b'"' {
            out.push(b'"');
        }
        out.push(b);
    }
    out.push(b'"');
}

/// 行番号の欄の、見出しの名前（どの行にも、最後に、その行の Excel の行番号の欄を付ける。src/csv.rs が、rownum= の列にする）
pub const ROW_HEADER: &str = "__yosegi_row";

/// 1 行を書く。最後に、行番号の欄（row）を付ける
fn push_row<'a>(out: &mut Vec<u8>, row: &str, cells: impl Iterator<Item = Option<&'a str>>) {
    for text in cells {
        push_field(out, text.unwrap_or(""));
        out.push(b',');
    }
    push_field(out, row);
    out.push(b'\n');
}

fn range_rows(out: &mut Vec<u8>, errors: &mut CellErrors, range: &Range<Data>, skip: usize, types: &[CsvType]) {
    // 範囲の 1 行目の、Excel の行番号（1 から）
    let first = range.start().map_or(0, |(row, _)| row as usize) + 1;
    for (at, row) in range.rows().enumerate().skip(skip) {
        let texts: Vec<Option<String>> = row.iter().enumerate().map(|(i, cell)| cell_text(cell, types.get(i) == Some(&CsvType::DateTime))).collect();
        for (i, (text, cell)) in texts.iter().zip(row).enumerate() {
            if text.is_none() {
                match errors.iter_mut().find(|e| e.0 == i) {
                    Some(e) => e.1 += 1,
                    None => errors.push((i, 1, error_text(cell))),
                }
            }
        }
        push_row(out, &(first + at).to_string(), texts.iter().map(|t| t.as_deref()));
    }
}

/// ライブラリのデータセットになる、シートとテーブル（filter= があれば、名前の形に合うものだけ）
pub fn entries_of(path: &Path, def: &CsvDef) -> Result<Vec<Entry>, String> {
    Ok(entries(path)?.into_iter().filter(|e| def.accepts_sheet(&e.name)).collect())
}

/// シートかテーブルの、先頭の行（エディタの「インポート設定」の表）
pub struct Sample {
    /// テーブルか（rows の最初の行が、見出し）
    pub table: bool,
    /// 一番左の列（0 = A 列）
    pub first_column: u32,
    /// (Excel の行番号, セルの並び)
    pub rows: Vec<(u64, Vec<String>)>,
}

/// シートかテーブルの、先頭の limit 行を、読み方を決める前の姿で返す（start= は見ない。どのセルも文字）
pub fn sample_rows(path: &Path, source: &Source, limit: usize) -> Result<Sample, String> {
    let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let mut book = open(path)?;
    let texts = |range: &Range<Data>, take: usize| -> Vec<(u64, Vec<String>)> {
        let first = range.start().map_or(0, |(row, _)| row as u64) + 1;
        range.rows().take(take).enumerate().map(|(i, row)| (first + i as u64, row.iter().map(|c| cell_text(c, false).unwrap_or_default()).collect())).collect()
    };
    if source.table {
        book.load_tables().map_err(|e| format!("{file} のテーブルを読めません: {e}"))?;
        let table = book.table_by_name(&source.real).map_err(|e| format!("{file} のテーブル「{}」を読めません: {e}", source.real))?;
        let (row, first_column) = table.data().start().unwrap_or((1, 0));
        let mut rows = vec![(row as u64, table.columns().to_vec())];
        rows.extend(texts(table.data(), limit.saturating_sub(1)));
        Ok(Sample { table: true, first_column, rows })
    } else {
        let range = book.worksheet_range(&source.real).map_err(|e| format!("{file} のシート「{}」を読めません: {e}", source.real))?;
        Ok(Sample { table: false, first_column: range.start().map_or(0, |(_, c)| c), rows: texts(&range, limit) })
    }
}

/// 直したもの: CSV の文字の並び・エラーのセルの記録・テーブルなら列の型
#[derive(Debug, Clone, Default)]
pub struct Made {
    pub text: Arc<Vec<u8>>,
    pub errors: Arc<CellErrors>,
    /// テーブルの列の型（セルの型から決めたもの）。シートは None（どの列も文字列。parser=auto なら、文字から推測する）
    pub types: Option<Arc<Vec<CsvType>>>,
}

/// シート（かテーブル）の中身を、CSV の文字の並び（UTF-8・カンマ区切り・" で囲む。1 行目は列の名前）にする。
///
/// - シート: 値のある範囲を読む。列の名前は、Excel の列の文字から COL_A・COL_B…。start= の行（Excel の行番号）より前は飛ばす。
///   見出しの行は無い（どの行も、データの行）
/// - テーブル: 列の名前はテーブルの見出し、行はテーブルのデータの行（start= は見ない）。列の型は、セルの型から決める
pub fn csv_text(path: &Path, def: &CsvDef) -> Result<Made, String> {
    type Key = (Stamp, crate::excel::Source, usize);
    static CACHE: Mutex<Option<(Key, Made)>> = Mutex::new(None);
    let source = def.excel.clone().unwrap_or_default();
    let key: Key = (stamp(path), source.clone(), def.start);
    if let Some((k, v)) = &*CACHE.lock().unwrap() {
        if *k == key {
            return Ok(v.clone());
        }
    }
    let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let mut book = open(path)?;
    let (mut out, mut errors, mut types) = (Vec::new(), CellErrors::new(), None);
    if source.table {
        book.load_tables().map_err(|e| format!("{file} のテーブルを読めません: {e}"))?;
        let table = book.table_by_name(&source.real).map_err(|e| format!("{file} のテーブル「{}」を読めません: {e}", source.real))?;
        push_row(&mut out, ROW_HEADER, table.columns().iter().map(|c| Some(c.as_str())));
        let found = column_types(table.data());
        range_rows(&mut out, &mut errors, table.data(), 0, &found);
        types = Some(Arc::new(found));
    } else {
        let range = book.worksheet_range(&source.real).map_err(|e| format!("{file} のシート「{}」を読めません: {e}", source.real))?;
        if let Some((first_row, first_column)) = range.start() {
            let names: Vec<String> = (0..range.width() as u32).map(|i| format!("COL_{}", column_letters(first_column + i))).collect();
            push_row(&mut out, ROW_HEADER, names.iter().map(|n| Some(n.as_str())));
            range_rows(&mut out, &mut errors, &range, (def.start - 1).saturating_sub(first_row as usize), &[]);
        }
    }
    let made = Made { text: Arc::new(out), errors: Arc::new(errors), types };
    *CACHE.lock().unwrap() = Some((key, made.clone()));
    Ok(made)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 列の文字() {
        assert_eq!([0, 1, 25, 26, 27, 701, 702].map(column_letters), ["A", "B", "Z", "AA", "AB", "ZZ", "AAA"]);
    }

    #[test]
    fn データセット名に直す() {
        let reals: Vec<String> = ["売上", "1月", "Sheet 1", "売上", "sheet-1", "END", "", "2026-12"].iter().map(|s| s.to_string()).collect();
        assert_eq!(dataset_names(&reals), ["売上", "1月", "Sheet_1", "売上_2", "sheet_1_2", "_END", "_", "2026_12"]);
    }
}
