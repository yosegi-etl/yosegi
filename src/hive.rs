//! HIVE 形式の Parquetのフォルダを、データセットとして読む（HIVE のライブラリ。リファレンス 12章）。
//!
//! - ライブラリのフォルダの下の「名前」のフォルダが、データセット 1 つ。
//! - その下の `列=値` のフォルダ（何段でも）が、分けた列。列の名前と値は、フォルダの名前から戻す。
//! - `列=値` のフォルダが無ければ、ただの Parquet の集まり（Spark が分けずに書いたもの）として読む。
//! - 分けた列は、いつも文字列（フォルダの名前に書いてある文字そのもの）。値から型を推測しない
//!   （`月=01` を整数の 1 にすると、足すときに別のフォルダ `月=1` に書いてしまうため）。
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result};
use datafusion::prelude::*;
use std::path::{Path, PathBuf};

/// Hive の、NULL の値のフォルダの名前
pub const NULL_DIR: &str = "__HIVE_DEFAULT_PARTITION__";

fn err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// データセットのフォルダの形
#[derive(Debug, Clone, PartialEq)]
pub struct Layout {
    /// 分けた列（フォルダの浅い順）: (名前, 型)
    pub partitions: Vec<(String, DataType)>,
    /// 分けた列の、フォルダの名前での書き方（partitions と同じ並び）。ふつうは列の名前と同じ。
    /// 名前を `%E5%B9%B4` のように置き換えて書く道具（DataFusion など）のフォルダでは、違う
    pub dirs: Vec<String>,
    /// 読んだ後に値を直す列（partitions の番号）と、直し方（フォルダの名前の値 → 元の値。NULL のフォルダは None）。
    /// NULL のフォルダがある列・`%2F` のような書き方の値がある列・日付の列
    pub fixes: Vec<(usize, Vec<(String, Option<String>)>)>,
    /// Parquet のファイルのうちの 1 つ（列を調べるのに使う。1 つも無ければ None）
    pub sample: Option<PathBuf>,
    /// Parquet のファイルの数
    pub files: usize,
    /// Parquet のファイルの大きさの合計
    pub bytes: u64,
}

/// フォルダの名前 `列=値` を (列, 値) に分ける（`%2F` のような書き方は、元の文字に戻す）
/// 値は、フォルダの名前のまま返す
fn split_dir(name: &str) -> Option<(String, String, String)> {
    let (column, value) = name.split_once('=')?;
    (!column.is_empty()).then(|| (unescape(column), value.to_string(), column.to_string()))
}

/// `%` と番号 2 桁を、元の文字に戻す
pub fn unescape(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        match (bytes[i], bytes.get(i + 1).copied().and_then(hex), bytes.get(i + 2).copied().and_then(hex)) {
            (b'%', Some(a), Some(b)) => {
                out.push((a * 16 + b) as u8);
                i += 3;
            }
            (b, ..) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// 隠しファイル・印のファイル（`_SUCCESS`・`.crc` など）か
pub fn hidden(name: &str) -> bool {
    name.starts_with('_') || name.starts_with('.')
}

/// データとして読むファイルか（拡張子が .parquet で、隠しファイル・印のファイルでないもの）。
/// OUTPUT で置き換えるファイルも、これで決める（読むものと消すものが食い違うと、前の行が残る。
/// ファイルの名前は道具で違う: Spark は part-….parquet、DuckDB は data_0.parquet）
pub fn is_data_file(name: &str) -> bool {
    !hidden(name) && name.to_ascii_lowercase().ends_with(".parquet")
}

/// データセットのフォルダ dir を調べる。shown は、エラーに出すデータセット名
pub fn scan(dir: &Path, shown: &str) -> Result<Layout> {
    let mut names: Vec<String> = Vec::new();
    let mut values: Vec<Vec<String>> = Vec::new();
    let mut layout = Layout { partitions: Vec::new(), dirs: Vec::new(), fixes: Vec::new(), sample: None, files: 0, bytes: 0 };
    walk(dir, 0, shown, &mut names, &mut values, &mut layout)?;
    finish(names, values, layout)
}

/// S3 のフォルダの下のオブジェクト keys（フォルダから見たキー, 大きさ）から、フォルダの形を調べる
pub fn scan_keys(keys: &[(String, u64)], shown: &str) -> Result<Layout> {
    let mut names: Vec<String> = Vec::new();
    let mut values: Vec<Vec<String>> = Vec::new();
    let mut layout = Layout { partitions: Vec::new(), dirs: Vec::new(), fixes: Vec::new(), sample: None, files: 0, bytes: 0 };
    'keys: for (key, size) in keys {
        let mut parts: Vec<&str> = key.split('/').collect();
        let Some(file) = parts.pop() else { continue };
        if !is_data_file(file) {
            continue;
        }
        // 列=値 でないフォルダ・印のフォルダ（_temporary など）の下は、読まない
        let mut dirs = Vec::new();
        for part in &parts {
            match split_dir(part) {
                Some(dir) if !hidden(part) => dirs.push(dir),
                _ => continue 'keys,
            }
        }
        for (depth, (column, value, written)) in dirs.into_iter().enumerate() {
            add_dir(depth, column, value, written, &mut names, &mut values, &mut layout, shown, key)?;
        }
        layout.files += 1;
        layout.bytes += size;
    }
    finish(names, values, layout)
}

/// S3 のフォルダの下のオブジェクト keys のうち、列を調べるのに使う Parquet のファイル 1 つ（scan_keys が数えるファイルの、1 つ目）
pub fn sample_key(keys: &[(String, u64)]) -> Option<&str> {
    keys.iter().map(|(key, _)| key.as_str()).find(|key| {
        let mut parts: Vec<&str> = key.split('/').collect();
        let Some(file) = parts.pop() else { return false };
        is_data_file(file) && parts.iter().all(|p| !hidden(p) && split_dir(p).is_some())
    })
}

/// 深さ depth のフォルダ「written=value」（列の名前は column）を、覚える。where_ は、エラーに出す場所
#[allow(clippy::too_many_arguments)]
fn add_dir(depth: usize, column: String, value: String, written: String, names: &mut Vec<String>, values: &mut Vec<Vec<String>>, layout: &mut Layout, shown: &str, where_: &str) -> Result<()> {
    match names.get(depth) {
        None => {
            names.push(column);
            values.push(Vec::new());
            layout.dirs.push(written);
        }
        Some(known) if crate::names::same(known, &column) => {
            if layout.dirs[depth] != written {
                return Err(err(format!(
                    "{shown}: 列「{known}」のフォルダの名前の書き方が、そろっていません（「{}=…」と「{written}=…」のフォルダがあります: {where_}。どちらかの書き方に、フォルダの名前をそろえます）",
                    layout.dirs[depth]
                )));
            }
        }
        Some(known) => {
            return Err(err(format!("{shown}: フォルダの分け方が、そろっていません（同じ深さに、「{known}=…」と「{column}=…」のフォルダがあります: {where_}）")));
        }
    }
    if !values[depth].contains(&value) {
        values[depth].push(value);
    }
    Ok(())
}

/// 集めた列の名前と値から、型と、値の直し方を決める
fn finish(names: Vec<String>, values: Vec<Vec<String>>, mut layout: Layout) -> Result<Layout> {
    for (n, name) in names.into_iter().enumerate() {
        // 分けた列は、いつも文字列（フォルダの名前に書いてある文字そのもの。01 と 1 を取り違えない。利用者の決め 2026-12-27）
        let ty = DataType::Utf8;
        // フォルダの名前と、元の値が違うもの
        let map: Vec<(String, Option<String>)> =
            values[n].iter().filter_map(|v| if v == NULL_DIR { Some((v.clone(), None)) } else { Some(unescape(v)).filter(|u| u != v).map(|u| (v.clone(), Some(u))) }).collect();
        // 日付の列は、DataFusion に日付として渡すと「=」の条件で 1 行も返らないので、文字列で読んでから日付に直す。
        // 名前か値に ASCII でない文字（日本語など）のある列も、同じ道を通す: DataFusion 54 は、先頭の列の「=」の条件から
        // 読むフォルダ（年=2026）を先に決めるが、そのとき ASCII でない文字を 2 回置き換えてしまい、1 行も返らない
        // フォルダの名前での書き方が、列の名前と違う列も、同じ道で名前を直す
        let plain = name.is_ascii() && values[n].iter().all(|v| v.is_ascii()) && layout.dirs[n] == name;
        if !map.is_empty() || !plain {
            layout.fixes.push((n, map));
        }
        layout.partitions.push((name, ty));
    }
    Ok(layout)
}

fn walk(dir: &Path, depth: usize, shown: &str, names: &mut Vec<String>, values: &mut Vec<Vec<String>>, layout: &mut Layout) -> Result<()> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir).map_err(|e| err(format!("{shown}: フォルダ {} を読めません: {e}", dir.display())))?.filter_map(|e| e.ok().map(|e| e.path())).collect();
    entries.sort();
    for path in entries {
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        if hidden(&name) {
            continue;
        }
        if path.is_dir() {
            let Some((column, value, written)) = split_dir(&name) else { continue }; // 列=値 でないフォルダは、読まない
            add_dir(depth, column, value, written, names, values, layout, shown, &path.display().to_string())?;
            walk(&path, depth + 1, shown, names, values, layout)?;
        } else if path.extension().is_some_and(|e| e.eq_ignore_ascii_case("parquet")) {
            layout.files += 1;
            layout.bytes += std::fs::metadata(&path).map_or(0, |m| m.len());
            if layout.sample.is_none() {
                layout.sample = Some(path);
            }
        }
    }
    Ok(())
}

/// データセットのフォルダ dir を読む。分けた列は、ファイルの列の後ろに付く
pub async fn read(ctx: &SessionContext, dir: &Path, shown: &str) -> Result<DataFrame> {
    let layout = scan(dir, shown)?;
    let mut place = dir.to_string_lossy().replace('\\', "/");
    if !place.ends_with('/') {
        place.push('/');
    }
    read_layout(ctx, place, &layout, shown).await
}

/// 形の分かったフォルダ place（終わりに / が付く。手元のフォルダか、s3://バケット/フォルダ/名前/）を読む
pub async fn read_layout(ctx: &SessionContext, place: String, layout: &Layout, shown: &str) -> Result<DataFrame> {
    if layout.files == 0 {
        return Err(err(format!("データセット「{shown}」に、Parquet のファイルがありません（探した場所: {}）", place.trim_end_matches('/'))));
    }
    // 値を直す列は、いったん文字列で読んで、後で値と型を直す
    let fix_of = |n: usize| layout.fixes.iter().find(|(at, _)| *at == n).map(|(_, map)| map);
    let cols: Vec<(String, DataType)> = layout.partitions.iter().enumerate().map(|(n, (_, ty))| (layout.dirs[n].clone(), if fix_of(n).is_some() { DataType::Utf8 } else { ty.clone() })).collect();
    let df = ctx.read_parquet(place, ParquetReadOptions::default().table_partition_cols(cols)).await?;
    if layout.fixes.is_empty() {
        return Ok(df);
    }
    let mut exprs: Vec<Expr> = Vec::new();
    for f in df.schema().fields() {
        let fix = layout.dirs.iter().position(|name| name == f.name()).and_then(|n| fix_of(n).map(|map| (n, map)));
        let Some((n, map)) = fix else {
            exprs.push(ident(f.name()));
            continue;
        };
        let mut text = ident(f.name());
        if let Some(((first, to), rest)) = map.split_first() {
            let value = |to: &Option<String>| to.as_ref().map_or(lit(datafusion::scalar::ScalarValue::Utf8(None)), |v| lit(v.as_str()));
            let mut case = when(ident(f.name()).eq(lit(first.as_str())), value(to));
            for (from, to) in rest {
                case = case.when(ident(f.name()).eq(lit(from.as_str())), value(to));
            }
            text = case.otherwise(ident(f.name()))?;
        } else if layout.partitions[n].1 == DataType::Utf8 {
            // 文字列の列は、型を直す所が無いので、そのままだと「列 = 値」の条件が、上の「読むフォルダを先に決める」道に入る。
            // 中身を変えない式を 1 つ挟んで、その道を避ける（合わないフォルダを読まないのは、同じ）
            text = when(ident(f.name()).is_null(), lit(datafusion::scalar::ScalarValue::Utf8(None))).otherwise(ident(f.name()))?;
        }
        exprs.push(cast(text, layout.partitions[n].1.clone()).alias(&layout.partitions[n].0));
    }
    df.select(exprs)
}

/// 列の (名前, 型)。ファイルの列（1 つ目のファイルから）の後ろに、分けた列
pub fn columns(dir: &Path) -> Vec<(String, DataType)> {
    let Ok(layout) = scan(dir, "") else { return Vec::new() };
    let mut out: Vec<(String, DataType)> = Vec::new();
    if let Some(file) = layout.sample.as_ref().and_then(|p| std::fs::File::open(p).ok()) {
        if let Ok(builder) = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file) {
            out.extend(builder.schema().fields().iter().map(|f| (f.name().clone(), f.data_type().clone())));
        }
    }
    out.extend(layout.partitions);
    out
}

/// データセットのフォルダらしいか（すぐ下に、`列=値` のフォルダか Parquet のファイルがある）
fn is_dataset(dir: &Path) -> bool {
    std::fs::read_dir(dir).into_iter().flatten().filter_map(|e| e.ok()).any(|e| {
        let (path, name) = (e.path(), e.file_name().to_string_lossy().into_owned());
        !hidden(&name) && if path.is_dir() { split_dir(&name).is_some() } else { path.extension().is_some_and(|x| x.eq_ignore_ascii_case("parquet")) }
    })
}

/// ライブラリのフォルダの下の、データセットのフォルダの名前（名前の順。データセットのフォルダらしいものだけ）
pub fn members(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder)
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_dir())
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|n| !hidden(n) && !n.contains('='))
        .filter(|n| is_dataset(&folder.join(n)))
        .collect();
    names.sort();
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn フォルダの名前を分ける() {
        // 分けた列は、値が数字や日付の形でも、いつも文字列
        let keys: Vec<(String, u64)> = ["年=2026/月=01/part-0.parquet", "年=2027/月=12/part-0.parquet"].iter().map(|k| (k.to_string(), 1)).collect();
        let layout = scan_keys(&keys, "x").unwrap();
        assert_eq!(layout.partitions, vec![("年".to_string(), DataType::Utf8), ("月".to_string(), DataType::Utf8)]);
        assert_eq!(sample_key(&keys), Some("年=2026/月=01/part-0.parquet"));
        assert_eq!(split_dir("地域=東京%2F西"), Some(("地域".into(), "東京%2F西".into(), "地域".into())));
        assert_eq!(split_dir("%E5%B9%B4=2026"), Some(("年".into(), "2026".into(), "%E5%B9%B4".into())));
        assert_eq!(unescape("東京%2F西%"), "東京/西%");
        assert_eq!(split_dir("part"), None);
    }
}
