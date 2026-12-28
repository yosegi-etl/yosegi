//! データセットのプロパティ（エディタのプロパティの画面に出す）。
//! Parquet は、ファイルの終わりにある目録だけを読む（データは読まない）: 行数・Row Group・圧縮・列ごとの大きさと、
//! 目録に書いてある統計（空の数・最小・最大）

use std::cmp::Ordering;
use std::path::Path;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::parquet::file::statistics::Statistics;

use crate::catalog::Catalog;
use crate::library::Member;
use crate::value::Kind;

/// データセット1つのプロパティ
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Properties {
    /// 種類（「Parquet」「CSV」「システム仮想データセット」など）
    pub kind: String,
    /// 実体の場所（ファイルのパス・S3 の URL）。システム仮想データセットには無い
    pub path: Option<String>,
    /// CSV の定義ファイル
    pub definition: Option<String>,
    /// ファイルの大きさ（バイト）
    pub file_bytes: Option<u64>,
    /// ファイルを最後に書いた日時（この PC の時刻。「2026-12-23 16:33:10」）
    pub modified: Option<String>,
    pub rows: Option<u64>,
    pub row_groups: Option<usize>,
    /// 圧縮の方式（Parquet。列で違えば、並べる）
    pub compression: Option<String>,
    /// 圧縮する前のデータの大きさ（Parquet）
    pub raw_bytes: Option<u64>,
    /// ファイルを書いたプログラム（Parquet の created_by）
    pub created_by: Option<String>,
    /// 仮想データセットの key= の引数: (名前, 型, 省略できないか)
    pub args: Vec<(String, String, bool)>,
    pub columns: Vec<ColumnProperties>,
    /// Row Group ごとの内訳（Parquet。多すぎるときは、頭の MAX_GROUPS 個まで）
    pub groups: Vec<GroupProperties>,
    /// 版（UPDATE・DELETE で繋いだ更新分。リファレンス 7章）。版 2 から。無ければ空
    pub versions: Vec<VersionProperties>,
    /// 補足（統計が無い、などの知らせ）
    pub notes: Vec<String>,
}

/// 版1つのプロパティ
#[derive(Debug, Clone, Default, PartialEq)]
pub struct VersionProperties {
    pub version: u32,
    /// 更新した行の数
    pub updated: u64,
    /// 消した行の数
    pub deleted: u64,
    /// 足した行の数（INSERT）
    pub inserted: u64,
    /// 変えた列
    pub columns: Vec<String>,
}

/// 列1つのプロパティ
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnProperties {
    pub name: String,
    /// 型の名前（「整数」など）
    pub ty: String,
    /// 空（NULL）の数。目録に無ければ None
    pub nulls: Option<u64>,
    /// 最小・最大（目録の統計から。無ければ None）
    pub min: Option<String>,
    pub max: Option<String>,
    /// ファイルの中の大きさ（圧縮した後）
    pub bytes: Option<u64>,
    /// 圧縮する前の大きさ
    pub raw_bytes: Option<u64>,
}

/// Row Group 1つのプロパティ
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GroupProperties {
    pub rows: u64,
    /// ファイルの中の大きさ（圧縮した後）と、圧縮する前の大きさ
    pub bytes: u64,
    pub raw_bytes: u64,
    /// 列ごと（columns と同じ並び）の (最小, 最大, 空の数)。目録に無ければ None
    pub columns: Vec<(Option<String>, Option<String>, Option<u64>)>,
}

/// Row Group ごとの内訳に出す数の上限（列の数との掛け算で、画面に送る量が増えるため）
const MAX_GROUPS: usize = 2000;

/// データセット（ライブラリ名.データセット名）のプロパティ
pub fn of(catalog: &Catalog, dataset: &str) -> Result<Properties, String> {
    let member = catalog.member(dataset)?;
    let columns = || catalog.columns(dataset).into_iter().map(|(name, ty)| ColumnProperties { name, ty, ..ColumnProperties::default() }).collect::<Vec<_>>();
    let args = || catalog.virtual_args(dataset).unwrap_or_default().into_iter().map(|a| (a.name, a.ty, a.required)).collect();
    let text = |p: &Path| p.display().to_string();
    Ok(match member {
        Member::Parquet(path) => {
            let mut p = parquet(&path)?;
            (p.file_bytes, p.modified) = file_facts(&path);
            p.path = Some(text(&path));
            p
        }
        Member::Vds(path) if path.as_os_str().is_empty() => Properties { kind: "システム仮想データセット".into(), args: args(), columns: columns(), ..Properties::default() },
        Member::Vds(path) => {
            let kind = if catalog.is_api(dataset) { "仮想データセット（Web API の定義）" } else if catalog.is_embedding(dataset) { "仮想データセット（文の埋め込みの定義）" } else { "仮想データセット（.vds の定義）" };
            let (file_bytes, modified) = file_facts(&path);
            Properties { kind: kind.into(), path: Some(text(&path)), file_bytes, modified, args: args(), columns: columns(), ..Properties::default() }
        }
        Member::Csv { csv, def } if def.excel.is_some() => {
            let (file_bytes, modified) = file_facts(&csv);
            let source = def.excel.unwrap_or_default();
            let notes = vec![format!("Excel の{}「{}」です", if source.table { "テーブル" } else { "シート" }, source.real)];
            Properties { kind: if source.table { "Excel のテーブル" } else { "Excel のシート" }.into(), path: Some(text(&csv)), file_bytes, modified, columns: columns(), notes, ..Properties::default() }
        }
        Member::Csv { csv, .. } => {
            let (file_bytes, modified) = file_facts(&csv);
            let notes = vec!["CSV は、行数を数えるには全部を読む必要があるので、出していません".to_string()];
            Properties { kind: "CSV".into(), path: Some(text(&csv)), file_bytes, modified, columns: columns(), notes, ..Properties::default() }
        }
        Member::Db { def } => {
            let table = crate::db_in::load_def(&def).ok().flatten().map(|d| d.table).unwrap_or_default();
            let notes = vec!["DB の表は、通信が要るので、行数や統計は出していません".to_string()];
            Properties { kind: format!("DB の表 {table}（ODBC）"), columns: columns(), notes, ..Properties::default() }
        }
        Member::Hive(dir) => {
            let layout = crate::hive::scan(&dir, dataset).map_err(|e| e.message().to_string())?;
            let by = layout.partitions.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(" ");
            let notes = vec![if by.is_empty() { format!("Parquet のファイル {} 個", layout.files) } else { format!("Parquet のファイル {} 個（フォルダを分けている列: {by}）", layout.files) }];
            Properties { kind: "HIVE 形式の Parquet".into(), path: Some(text(&dir)), file_bytes: Some(layout.bytes), columns: columns(), notes, ..Properties::default() }
        }
        Member::HiveS3 { url } => {
            let notes = vec!["S3 のフォルダは、通信が要るので、行数や統計は出していません".to_string()];
            Properties { kind: "HIVE 形式の Parquet（S3）".into(), path: Some(url), columns: columns(), notes, ..Properties::default() }
        }
        Member::S3 { url, size } => {
            let notes = vec!["S3 のファイルは、通信が要るので、行数や統計は出していません".to_string()];
            Properties { kind: "S3 の Parquet".into(), path: Some(url), file_bytes: size, columns: columns(), notes, ..Properties::default() }
        }
    })
}

/// ファイルの大きさと、最後に書いた日時
fn file_facts(path: &Path) -> (Option<u64>, Option<String>) {
    let Ok(meta) = std::fs::metadata(path) else { return (None, None) };
    let modified = meta.modified().ok().map(|t| chrono::DateTime::<chrono::Local>::from(t).format("%Y-%m-%d %H:%M:%S").to_string());
    (Some(meta.len()), modified)
}

/// 統計の値（Row Group をまたいで、最小・最大を比べる）
#[derive(Debug, Clone, PartialEq)]
enum Stat {
    Int(i64),
    Float(f64),
    Text(String),
    Bool(bool),
}

impl Stat {
    fn cmp(&self, other: &Stat) -> Option<Ordering> {
        match (self, other) {
            (Stat::Int(a), Stat::Int(b)) => Some(a.cmp(b)),
            (Stat::Float(a), Stat::Float(b)) => a.partial_cmp(b),
            (Stat::Text(a), Stat::Text(b)) => Some(a.cmp(b)),
            (Stat::Bool(a), Stat::Bool(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }

    /// 画面に出す形（日付・日時は、列の型に合わせて直す）
    fn shown(&self, ty: &DataType) -> String {
        const LONG: usize = 40;
        match (self, ty) {
            (Stat::Int(days), DataType::Date32) => chrono::NaiveDate::from_num_days_from_ce_opt(719_163 + *days as i32).map_or_else(|| days.to_string(), |d| d.to_string()),
            (Stat::Int(t), DataType::Timestamp(unit, _)) => {
                let time = match unit {
                    TimeUnit::Second => chrono::DateTime::from_timestamp(*t, 0),
                    TimeUnit::Millisecond => chrono::DateTime::from_timestamp_millis(*t),
                    TimeUnit::Microsecond => chrono::DateTime::from_timestamp_micros(*t),
                    TimeUnit::Nanosecond => Some(chrono::DateTime::from_timestamp_nanos(*t)),
                };
                time.map_or_else(|| t.to_string(), |d| d.naive_utc().format("%Y-%m-%d %H:%M:%S").to_string())
            }
            (Stat::Int(i), _) => i.to_string(),
            // Parquet の決まりで、最小の 0 は -0 と書かれる。0 と出す
            (Stat::Float(f), _) if *f == 0.0 => "0".to_string(),
            (Stat::Float(f), _) => f.to_string(),
            (Stat::Bool(b), _) => b.to_string(),
            (Stat::Text(s), _) if s.chars().count() > LONG => format!("{}…", s.chars().take(LONG).collect::<String>()),
            (Stat::Text(s), _) => s.clone(),
        }
    }
}

/// Row Group 1つの列の統計から、(最小, 最大)
fn min_max(stats: &Statistics) -> Option<(Stat, Stat)> {
    let text = |b: &[u8]| std::str::from_utf8(b).ok().map(|s| Stat::Text(s.to_string()));
    Some(match stats {
        Statistics::Boolean(s) => (Stat::Bool(*s.min_opt()?), Stat::Bool(*s.max_opt()?)),
        Statistics::Int32(s) => (Stat::Int(i64::from(*s.min_opt()?)), Stat::Int(i64::from(*s.max_opt()?))),
        Statistics::Int64(s) => (Stat::Int(*s.min_opt()?), Stat::Int(*s.max_opt()?)),
        Statistics::Float(s) => (Stat::Float(f64::from(*s.min_opt()?)), Stat::Float(f64::from(*s.max_opt()?))),
        Statistics::Double(s) => (Stat::Float(*s.min_opt()?), Stat::Float(*s.max_opt()?)),
        Statistics::ByteArray(s) => (text(s.min_opt()?.data())?, text(s.max_opt()?.data())?),
        _ => return None,
    })
}

/// Parquet の目録から読めること
fn parquet(path: &Path) -> Result<Properties, String> {
    use datafusion::parquet::arrow::parquet_to_arrow_schema;
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    let failed = |e: &dyn std::fmt::Display| format!("{} を読めませんでした: {e}", path.display());
    let file = crate::append::Readable::open(path).map_err(|e| failed(&e))?;
    let reader = SerializedFileReader::new(file).map_err(|e| failed(&e))?;
    let meta = reader.metadata();
    let file_meta = meta.file_metadata();
    let schema = parquet_to_arrow_schema(file_meta.schema_descr(), file_meta.key_value_metadata()).map_err(|e| failed(&e))?;

    // 列（いちばん外側の名前）ごとにまとめる。入れ子の列は、中の列の大きさを足す（最小・最大は出さない）
    struct Sum {
        leaves: usize,
        nulls: Option<u64>,
        range: Option<(Stat, Stat)>,
        bytes: u64,
        raw: u64,
    }
    let mut sums: Vec<Sum> = schema.fields().iter().map(|_| Sum { leaves: 0, nulls: Some(0), range: None, bytes: 0, raw: 0 }).collect();
    let mut no_range = vec![false; sums.len()];
    let mut codecs: Vec<String> = Vec::new();
    // 中の列が1つだけの列（入れ子でない列）だけ、最小・最大を出す
    let mut leaves = vec![0usize; sums.len()];
    for column in file_meta.schema_descr().columns() {
        if let Some(i) = schema.fields().iter().position(|f| Some(f.name()) == column.path().parts().first()) {
            leaves[i] += 1;
        }
    }
    let mut groups: Vec<GroupProperties> = Vec::new();
    for (g, group) in meta.row_groups().iter().enumerate() {
        let mut one = GroupProperties { rows: group.num_rows().max(0) as u64, columns: vec![(None, None, None); sums.len()], ..GroupProperties::default() };
        for chunk in group.columns() {
            let root = chunk.column_path().parts().first().cloned().unwrap_or_default();
            let Some(i) = schema.fields().iter().position(|f| f.name() == &root) else { continue };
            let sum = &mut sums[i];
            if g == 0 {
                sum.leaves += 1;
            }
            sum.bytes += chunk.compressed_size().max(0) as u64;
            sum.raw += chunk.uncompressed_size().max(0) as u64;
            let codec = format!("{:?}", chunk.compression());
            if !codecs.contains(&codec) {
                codecs.push(codec);
            }
            let stats = chunk.statistics();
            one.bytes += chunk.compressed_size().max(0) as u64;
            one.raw_bytes += chunk.uncompressed_size().max(0) as u64;
            if leaves[i] == 1 {
                let ty = schema.field(i).data_type();
                let range = stats.and_then(min_max);
                one.columns[i] = (range.as_ref().map(|(lo, _)| lo.shown(ty)), range.as_ref().map(|(_, hi)| hi.shown(ty)), stats.and_then(|s| s.null_count_opt()));
            }
            sum.nulls = match (sum.nulls, stats.and_then(|s| s.null_count_opt())) {
                (Some(a), Some(b)) => Some(a + b),
                _ => None,
            };
            match stats.and_then(min_max) {
                Some((lo, hi)) if !no_range[i] => {
                    sum.range = Some(match sum.range.take() {
                        None => (lo, hi),
                        Some((a, b)) => (if lo.cmp(&a) == Some(Ordering::Less) { lo } else { a }, if hi.cmp(&b) == Some(Ordering::Greater) { hi } else { b }),
                    });
                }
                // 統計の無い Row Group が1つでもあれば、全体の最小・最大は分からない（空ばかりの Row Group は除く）
                _ if stats.and_then(|s| s.null_count_opt()) == Some(group.num_rows().max(0) as u64) => {}
                _ => {
                    no_range[i] = true;
                    sum.range = None;
                }
            }
        }
        if groups.len() < MAX_GROUPS {
            groups.push(one);
        }
    }
    let columns: Vec<ColumnProperties> = schema
        .fields()
        .iter()
        .zip(sums)
        .map(|(f, sum)| {
            let range = sum.range.filter(|_| sum.leaves == 1);
            ColumnProperties {
                name: f.name().clone(),
                ty: Kind::of(f.data_type()).label(),
                nulls: sum.nulls.filter(|_| sum.leaves == 1 || meta.num_row_groups() == 0),
                min: range.as_ref().map(|(lo, _)| lo.shown(f.data_type())),
                max: range.as_ref().map(|(_, hi)| hi.shown(f.data_type())),
                bytes: Some(sum.bytes),
                raw_bytes: Some(sum.raw),
            }
        })
        .collect();
    let mut notes = Vec::new();
    // ベクトルの列の出自（どのモデルで作ったか。リファレンス 19.3）
    for f in schema.fields().iter().filter(|f| matches!(Kind::of(f.data_type()), Kind::Vector(_))) {
        notes.push(match crate::value::Origin::of_field(f) {
            Some(o) => format!("列「{}」のベクトルの出自: {}（sha256:{}）", f.name(), if o.model.is_empty() { "名前なし" } else { &o.model }, o.sha256),
            None => format!("列「{}」のベクトルは、出自（どのモデルで作ったか）が分かりません", f.name()),
        });
    }
    if meta.num_row_groups() > 0 && columns.iter().any(|c| c.min.is_none()) {
        notes.push("最小・最大が空の列は、ファイルに統計が書かれていません（または、統計を持てない型です）".to_string());
    }
    if meta.num_row_groups() > MAX_GROUPS {
        notes.push(format!("Row Group ごとの内訳は、頭の {MAX_GROUPS} 個までを出しています（全部で {} 個）", meta.num_row_groups()));
    }
    notes.push("最小・最大・空の数は、ファイルの目録に書いてある統計です（データは読んでいません）。長い文字列は、途中までのことがあります".to_string());
    // 版（UPDATE・DELETE の更新分）。1つのステップの UPDATE と DELETE は、同じ版にまとめて出す
    let mut versions: Vec<VersionProperties> = Vec::new();
    for u in crate::update::list(meta).unwrap_or_default() {
        if versions.last().is_none_or(|v| v.version != u.version) {
            versions.push(VersionProperties { version: u.version, ..Default::default() });
        }
        let v = versions.last_mut().expect("今足した");
        match u.deleted {
            _ if u.inserted => v.inserted += u.rows,
            true => v.deleted += u.rows,
            false => v.updated += u.rows,
        }
        for c in u.columns {
            if !v.columns.contains(&c) {
                v.columns.push(c);
            }
        }
    }
    let original = file_meta.num_rows().max(0) as u64;
    let deleted: u64 = versions.iter().map(|v| v.deleted).sum();
    if versions.iter().any(|v| v.updated > 0 || v.deleted > 0) {
        notes.push("UPDATE・DELETE の更新分のあるデータセットです。列と Row Group の統計・大きさは、更新する前の行のものです。ほかの道具からは、更新する前の姿が見えます（消した行も見えます。INSERT で足した行は、ほかの道具からも見えます）".to_string());
    }
    if deleted > 0 {
        notes.push(format!("行数は、消した行（{deleted} 行）を除いた数です（元の行は {original} 行。消した行は、前の版には残っています）"));
    }
    Ok(Properties {
        kind: "Parquet".into(),
        versions,
        rows: Some(original.saturating_sub(deleted)),
        row_groups: Some(meta.num_row_groups()),
        compression: Some(codecs.join("、")).filter(|c| !c.is_empty()),
        raw_bytes: Some(columns.iter().filter_map(|c| c.raw_bytes).sum()),
        created_by: file_meta.created_by().map(str::to_string),
        columns,
        groups,
        notes,
        ..Properties::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_の目録から読む() {
        let catalog = Catalog::new(&[("売上".to_string(), "data".to_string())], Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")));
        let name = catalog.members("売上").into_iter().find(|m| !catalog.columns(&format!("売上.{m}")).is_empty()).expect("data に Parquet がある");
        let p = of(&catalog, &format!("売上.{name}")).unwrap();
        assert_eq!(p.kind, "Parquet");
        assert!(p.rows.is_some() && p.row_groups.is_some() && p.file_bytes.unwrap() > 0 && p.modified.is_some(), "{p:?}");
        assert_eq!(p.columns.len(), catalog.columns(&format!("売上.{name}")).len());
        assert!(p.columns.iter().all(|c| c.bytes.is_some()), "{p:?}");
        // Row Group ごとの内訳: 行数を足すと全体の行数、大きさを足すと列の大きさの合計
        assert_eq!(p.groups.len(), p.row_groups.unwrap());
        assert_eq!(p.groups.iter().map(|g| g.rows).sum::<u64>(), p.rows.unwrap());
        assert_eq!(p.groups.iter().map(|g| g.bytes).sum::<u64>(), p.columns.iter().filter_map(|c| c.bytes).sum::<u64>());
        assert!(p.groups.iter().all(|g| g.columns.len() == p.columns.len()));
        // システム仮想データセットは、列（と、あれば引数）だけ
        let p = of(&catalog, "sys.for").unwrap();
        assert_eq!((p.kind.as_str(), p.path.clone(), p.rows), ("システム仮想データセット", None, None));
        assert!(!p.columns.is_empty(), "{p:?}");
        assert!(of(&catalog, "無い.もの").is_err());
    }
}
