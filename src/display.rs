//! 画面表示用の整形（確認用の表示だけに使う。Parquet への出力の値は変えない）。
//!
//! 実数は計算の誤差（例: 800 * 1.1 = 880.0000000000001）がそのまま見えると読みにくいので、
//! 有効数字 15 桁に丸めて表示する（SAS・Excel の既定の表示と同じ考え方）。

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch, StringArray};
use crate::value::{ColumnReader, Kind, Value};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Schema};
use datafusion::error::Result;

/// 表示する有効数字の桁数
const DIGITS: usize = 15;

/// 実数を表示用の文字列にする（有効数字 15 桁。整数値なら「880.0」のように .0 を付ける）
pub fn format_f64(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string(); // NaN / inf / -inf
    }
    // 有効数字 15 桁に丸めた値（例: 880.0000000000001 → 880）
    let rounded: f64 = format!("{:.*e}", DIGITS - 1, v).parse().unwrap_or(v);
    let abs = rounded.abs();
    if abs != 0.0 && !(1e-5..1e15).contains(&abs) {
        format!("{rounded:e}") // とても大きい・小さい値は指数表記
    } else if rounded.fract() == 0.0 {
        format!("{rounded:.1}")
    } else {
        rounded.to_string()
    }
}

/// 画面（エディタ）に送るベクトルのセル: 短い表示（[0.0123, -0.0456, 0.0789, …]（256））の後ろに、タブと、
/// 色の帯の元（数値ごとに2桁の16進。その行でいちばん大きい絶対値を 127 として -127〜127 にしたもの）を付ける
pub fn vector_cell(v: &[f32]) -> String {
    let max = v.iter().fold(0f32, |m, x| m.max(x.abs()));
    let mut cell = crate::pandora::show_vector(v);
    cell.reserve(v.len() * 2 + 1);
    cell.push('\t');
    for x in v {
        let q = if max > 0.0 && x.is_finite() { (x / max * 127.0).round() as i8 } else { 0 };
        cell.push_str(&format!("{:02x}", q as u8));
    }
    cell
}

/// ベクトルの列なら、行ごとの値を cell で文字列にして返す（ベクトルの列でなければ None）
pub fn vector_strings(array: &ArrayRef, cell: fn(&[f32]) -> String) -> Result<Option<StringArray>> {
    let kind = Kind::of(array.data_type());
    if !matches!(kind, Kind::Vector(_)) {
        return Ok(None);
    }
    let reader = ColumnReader::new(array, &kind)?;
    let mut out: Vec<Option<String>> = Vec::with_capacity(array.len());
    for row in 0..array.len() {
        out.push(match reader.value(row)? {
            Value::Vector(v) => Some(cell(&v)),
            _ => None,
        });
    }
    Ok(Some(out.into_iter().collect()))
}

/// 実数の列を、表示用の文字列の列に置き換えたバッチを作る（ベクトルの列は、先頭の3個と長さだけの短い表示にする）
pub fn for_display(batch: &RecordBatch) -> Result<RecordBatch> {
    let mut fields = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        if let Some(strings) = vector_strings(array, |v| crate::pandora::show_vector(v))? {
            fields.push(Field::new(field.name(), DataType::Utf8, true));
            columns.push(Arc::new(strings));
        } else if matches!(field.data_type(), DataType::Float16 | DataType::Float32 | DataType::Float64) {
            let floats = cast(array, &DataType::Float64)?;
            let floats = floats.as_primitive::<Float64Type>();
            let strings: StringArray = (0..floats.len())
                .map(|i| (!floats.is_null(i)).then(|| format_f64(floats.value(i))))
                .collect();
            fields.push(Field::new(field.name(), DataType::Utf8, true));
            columns.push(Arc::new(strings));
        } else {
            fields.push(field.as_ref().clone());
            columns.push(array.clone());
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 計算の誤差は表示しない() {
        assert_eq!(format_f64(800.0 * 1.1), "880.0");
        assert_eq!(format_f64(1500.0 * 1.1), "1650.0");
        assert_eq!(format_f64(0.1 + 0.2), "0.3");
    }

    #[test]
    fn 普通の値はそのまま() {
        assert_eq!(format_f64(600.0), "600.0");
        assert_eq!(format_f64(-1.5), "-1.5");
        assert_eq!(format_f64(0.0), "0.0");
        assert_eq!(format_f64(1.0 / 3.0), "0.333333333333333");
        assert_eq!(format_f64(123456.789), "123456.789");
    }

    #[test]
    fn 大きい値_小さい値_特殊な値() {
        assert_eq!(format_f64(1e20), "1e20");
        assert_eq!(format_f64(1.5e-7), "1.5e-7");
        assert_eq!(format_f64(f64::NAN), "NaN");
        assert_eq!(format_f64(f64::INFINITY), "inf");
    }
}
