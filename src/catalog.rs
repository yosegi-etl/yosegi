//! データの目録（エディタの補完用。ui/ のエディタが language::complete を通して使う）。
//! スクリプトの LIB から、ライブラリにあるデータセットの名前と、データセットの列の名前・型を調べる。
//! 書きかけのスクリプトでも使えるように、構文の誤りがあっても LIB の行だけを拾い、見つからないものは黙って飛ばす

use std::path::{Path, PathBuf};

use crate::library::{Libraries, Member};
use crate::parser::Libname;
use crate::value::Kind;
use crate::sys_ds::{resolve_sys, SYS};
use crate::virtual_ds::VSource;

/// 列の名前と型の名前（「整数」など）
pub type ColumnInfo = (String, String);

/// Parquet のデータセットの大きさ（ツリーに出す。parallel=rowgroup を使うかの目安になる）
#[derive(Debug, PartialEq)]
pub struct SizeInfo {
    pub name: String,
    pub row_groups: usize,
    pub rows: i64,
}

/// 仮想データセットの引数
pub struct ArgInfo {
    pub name: String,
    /// 型の名前（「日付」など）
    pub ty: String,
    /// 省略できない（デフォルト値が無い）
    pub required: bool,
}

/// スクリプトの LIB（書いたとおりの名前と、base を基準にしたフォルダ）。フォルダが無いもの・S3 は除く
pub struct Catalog {
    libs: Vec<(String, PathBuf)>,
    libraries: Option<Libraries>,
}

impl Catalog {
    /// LIB の (名前, 場所) の並びから作る。相対パスは base を基準にする（同じ名前は後のものが有効）
    pub fn new(libnames: &[(String, String)], base: &Path) -> Self {
        Self::with_work(libnames, &[], &[], &[], base, None)
    }

    /// new と同じ。work があれば（エディタが前の実行の work を残しているとき）、work ライブラリも調べられるようにする
    /// csv は、libnames と同じ並びの、CSV のライブラリの CSV の読み方（CSV でなければ None。足りない分は None）。
    /// odbc は、同じ並びの、DB のライブラリのつなぎ方（ここでは、つながない。表や列を聞かれたときにつなぐ）
    pub fn with_work(libnames: &[(String, String)], csv: &[Option<crate::parser::CsvDef>], odbc: &[Option<crate::parser::OdbcLib>], hive: &[bool], base: &Path, work: Option<&Path>) -> Self {
        let mut libs: Vec<(String, PathBuf)> = Vec::new();
        let mut csv_of: Vec<(String, crate::parser::CsvDef)> = Vec::new();
        let mut odbc_of: Vec<(String, crate::parser::OdbcLib)> = Vec::new();
        let mut hive_of: Vec<String> = Vec::new();
        for (i, (name, path)) in libnames.iter().enumerate() {
            libs.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
            csv_of.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
            odbc_of.retain(|(n, _)| !n.eq_ignore_ascii_case(name));
            hive_of.retain(|n| !n.eq_ignore_ascii_case(name));
            if hive.get(i) == Some(&true) {
                hive_of.push(name.clone());
            }
            if let Some(Some(def)) = csv.get(i) {
                csv_of.push((name.clone(), def.clone()));
            }
            if let Some(Some(def)) = odbc.get(i) {
                if !name.eq_ignore_ascii_case(SYS) && !name.eq_ignore_ascii_case(crate::library::WORK) {
                    odbc_of.push((name.clone(), def.clone()));
                    libs.push((name.clone(), PathBuf::from("<odbc>")));
                }
                continue;
            }
            if path.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("s3://")) {
                continue;
            }
            let folder = base.join(path);
            // EXCEL のライブラリの場所は、Excel のファイル
            let excel = matches!(csv.get(i), Some(Some(def)) if def.excel.is_some());
            if (if excel { folder.is_file() } else { folder.is_dir() }) && !name.eq_ignore_ascii_case(SYS) && !name.eq_ignore_ascii_case(crate::library::WORK) {
                libs.push((name.clone(), folder));
            }
        }
        let defs: Vec<Libname> = libs
            .iter()
            .map(|(name, folder)| Libname {
                name: name.clone(),
                path: folder.to_string_lossy().into_owned(),
                csv: csv_of.iter().find(|(n, _)| n == name).map(|(_, def)| def.clone()),
                odbc: odbc_of.iter().find(|(n, _)| n == name).map(|(_, def)| def.clone()),
                hive: hive_of.contains(name),
                ..Default::default()
            })
            .collect();
        let libraries = Libraries::new(&defs, work.unwrap_or(Path::new(""))).ok();
        if let Some(work) = work {
            libs.push((crate::library::WORK.to_string(), work.to_path_buf()));
            // バインド変数の置き場（work の下の bind フォルダ。実行すると、バインド変数と同じ名前のデータセットができる）
            libs.push((crate::parser::BIND_LIB.to_string(), work.join(crate::parser::BIND_LIB)));
        }
        Catalog { libs, libraries }
    }

    /// 定義されているライブラリの名前（sys を含む）
    pub fn has_library(&self, lib: &str) -> bool {
        lib.eq_ignore_ascii_case(SYS) || self.libs.iter().any(|(n, _)| n.eq_ignore_ascii_case(lib))
    }

    /// ライブラリのデータセットの名前。並べられなければ、その理由（DB につなげない、など。接続の文字列は出さない）
    pub fn members_checked(&self, lib: &str) -> Result<Vec<String>, String> {
        let Some(libraries) = &self.libraries else { return Err("ライブラリを読めません".into()) };
        if !self.libs.iter().any(|(n, _)| n.eq_ignore_ascii_case(lib)) {
            return Err(format!("ライブラリ「{lib}」がありません"));
        }
        libraries.parquet_members(lib).map_err(|e| e.message().into_owned())
    }

    /// ライブラリにあるデータセットの名前（Parquet・仮想データセット .vds。CSV のライブラリなら CSV。sys なら組み込み）
    pub fn members(&self, lib: &str) -> Vec<String> {
        if lib.eq_ignore_ascii_case(crate::sys_ds::SYS) {
            return crate::sys_ds::names();
        }
        let (Some(libraries), Some((_, folder))) = (&self.libraries, self.libs.iter().find(|(n, _)| n.eq_ignore_ascii_case(lib))) else {
            return Vec::new();
        };
        let mut names = libraries.parquet_members(lib).unwrap_or_default();
        // CSV のライブラリは、CSV だけ。DB のライブラリは、表だけ
        if libraries.is_csv(lib) || libraries.is_odbc(lib) {
            return names;
        }
        // ユーザ仮想データセット（.vds）と、CSV の取り込み・書き出しでない定義（.ysgio）
        if let Ok(entries) = std::fs::read_dir(folder) {
            for path in entries.flatten().map(|e| e.path()) {
                let is_vds = path.extension().is_some_and(|e| e.eq_ignore_ascii_case("vds") || e.eq_ignore_ascii_case("ysgio")) && path.is_file();
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else { continue };
                if is_vds && !names.iter().any(|n| crate::names::same(n, stem))
                {
                    names.push(stem.to_string());
                }
            }
        }
        names.sort();
        names
    }

    /// ユーザ仮想データセット（.vds）と、CSV の取り込み・書き出しでない定義（.ysgio）の名前（ツリーで、定義のファイルの印を付ける）
    /// 返すのは、(名前, 種類)。種類は vds・api・embedding（.ysgio の type =）。読めない定義は空
    pub fn virtual_members(&self, lib: &str) -> Vec<(String, String)> {
        let Some(libraries) = self.libraries.as_ref().filter(|_| self.has_library(lib) && !lib.eq_ignore_ascii_case(SYS)) else { return Vec::new() };
        let file = |name: String| match libraries.resolve_input(&format!("{lib}.{name}")) {
            Ok(Member::Vds(path)) => {
                let kind = match path.extension() {
                    Some(e) if e.eq_ignore_ascii_case("vds") => "vds".to_string(),
                    _ => std::fs::read_to_string(&path).ok().and_then(|text| crate::vds_toml::def_kind(&text)).unwrap_or_default(),
                };
                Some((name, kind))
            }
            _ => None,
        };
        self.members(lib).into_iter().filter_map(file).collect()
    }

    /// ライブラリの Parquet のデータセットの、Row Group の数と行数。Parquet でないもの・読めないものは入れない
    pub fn sizes(&self, lib: &str) -> Vec<SizeInfo> {
        let Some(libraries) = self.libraries.as_ref().filter(|_| !lib.eq_ignore_ascii_case(SYS)) else { return Vec::new() };
        let size = |name: String| match libraries.resolve_input(&format!("{lib}.{name}")) {
            Ok(Member::Parquet(path)) => parquet_size(&path).map(|(row_groups, rows)| SizeInfo { name, row_groups, rows }),
            _ => None,
        };
        self.members(lib).into_iter().filter_map(size).collect()
    }

    /// 仮想データセットの key= の引数。仮想データセットでなければ None
    /// 文の埋め込みの定義（.ysgio の EMBEDDING）か。どの文字列にもベクトルを返す
    pub fn is_embedding(&self, dataset: &str) -> bool {
        let Some(libs) = self.libraries.as_ref() else { return false };
        matches!(libs.resolve_input(dataset), Ok(Member::Vds(path)) if matches!(crate::embed::load_def(&path), Ok(Some(_))))
    }

    /// 行の数が決まっている仮想データセットか（rows= が要らない。sys.args・sys.env・sys.ds と、文の埋め込み）
    pub fn is_finite(&self, dataset: &str) -> bool {
        match resolve_sys(dataset) {
            Ok(Some(builtin)) => builtin.finite(),
            _ => self.is_embedding(dataset) || self.api_def(dataset).is_some(),
        }
    }

    /// Web API の定義（.ysgio の type = "api"）なら、その中身
    fn api_def(&self, dataset: &str) -> Option<crate::api::ApiDef> {
        let Ok(Member::Vds(path)) = self.libraries.as_ref()?.resolve_input(dataset) else { return None };
        crate::api::load_def(&path).ok().flatten()
    }

    /// Web API の定義（.ysgio の type = "api"）か
    pub fn is_api(&self, dataset: &str) -> bool {
        self.api_def(dataset).is_some()
    }

    pub fn virtual_args(&self, dataset: &str) -> Option<Vec<ArgInfo>> {
        let source = match resolve_sys(dataset) {
            Ok(Some(builtin)) => VSource::sys(builtin),
            _ => {
                let Ok(Member::Vds(path)) = self.libraries.as_ref()?.resolve_input(dataset) else { return None };
                if let Ok(Some(def)) = crate::api::load_def(&path) {
                    let n = def.args.len();
                    return Some(crate::api::describe(&def).into_iter().take(n).map(|(name, ty)| ArgInfo { name, ty, required: true }).collect());
                }
                if let Ok(Some(def)) = crate::embed::load_def(&path) {
                    let (name, ty) = crate::embed::describe(&path, &def).swap_remove(0);
                    return Some(vec![ArgInfo { name, ty, required: true }]);
                }
                let (_, plan) = crate::vds::load(&path).ok()?;
                let args = plan.columns.into_iter().take(plan.n_keys);
                return Some(args.map(|c| ArgInfo { name: c.name, ty: c.kind.label(), required: c.default.is_none() }).collect());
            }
        };
        let args = source.columns().into_iter().take(source.n_args()).enumerate();
        Some(args.map(|(i, c)| ArgInfo { name: c.name, ty: Kind::of(&c.data_type).label(), required: source.default(i).is_none() }).collect())
    }

    /// 仮想データセットが作る列の名前（key= の引数を除く。並びは定義の順）。仮想データセットでなければ None
    pub fn virtual_columns(&self, dataset: &str) -> Option<Vec<String>> {
        if let Ok(Some(builtin)) = resolve_sys(dataset) {
            let source = VSource::sys(builtin);
            return Some(source.columns().into_iter().skip(source.n_args()).map(|c| c.name).collect());
        }
        let Ok(Member::Vds(path)) = self.libraries.as_ref()?.resolve_input(dataset) else { return None };
        if let Ok(Some(def)) = crate::api::load_def(&path) {
            return Some(def.columns.into_iter().map(|c| c.name).collect());
        }
        if let Ok(Some(def)) = crate::embed::load_def(&path) {
            return Some(crate::embed::describe(&path, &def).into_iter().skip(1).map(|(name, _)| name).collect());
        }
        let (_, plan) = crate::vds::load(&path).ok()?;
        Some(plan.columns.into_iter().skip(plan.n_keys).map(|c| c.name).collect())
    }

    /// データセット（ライブラリ名.データセット名）の実体
    pub fn member(&self, dataset: &str) -> Result<Member, String> {
        if let Ok(Some(_)) = resolve_sys(dataset) {
            return Ok(Member::Vds(PathBuf::new()));
        }
        let lib = dataset.split('.').next().unwrap_or("");
        match &self.libraries {
            Some(libraries) if self.has_library(lib) => libraries.resolve_input(dataset).map_err(|e| e.message().into_owned()),
            _ => Err(format!("ライブラリ「{lib}」のフォルダが見つかりません")),
        }
    }

    /// keep= で選べる列。仮想データセットなら、受け取った行の番号（counter。keep= に書いたときだけ付く）も入れる
    pub fn choosable_columns(&self, dataset: &str) -> Vec<ColumnInfo> {
        let mut columns = self.columns(dataset);
        let counter = crate::virtual_ds::COUNTER;
        if !columns.is_empty() && !columns.iter().any(|(c, _)| c == counter) && self.virtual_args(dataset).is_some() {
            columns.push((counter.to_string(), Kind::Int.label()));
        }
        columns
    }

    /// データセット（ライブラリ名.データセット名）の列。読めなければ空
    pub fn columns(&self, dataset: &str) -> Vec<ColumnInfo> {
        if let Ok(Some(builtin)) = resolve_sys(dataset) {
            return builtin.columns().into_iter().map(|c| (c.name, Kind::of(&c.data_type).label())).collect();
        }
        let Some((lib, _)) = dataset.split_once('.') else { return Vec::new() };
        let (true, Some(libraries)) = (self.has_library(lib), &self.libraries) else { return Vec::new() };
        match libraries.resolve_input(dataset) {
            Ok(Member::Parquet(path)) => parquet_columns(&path),
            // CSV の CSV（列の決め方は parser=）
            Ok(Member::Csv { def, csv }) => crate::csv::columns_of(&csv, &def).map(|columns| columns.into_iter().map(|c| (c.name, c.ty.label().to_string())).collect()).unwrap_or_default(),
            Ok(Member::Vds(path)) if matches!(crate::api::load_def(&path), Ok(Some(_))) => match crate::api::load_def(&path) {
                Ok(Some(def)) => crate::api::describe(&def),
                _ => Vec::new(),
            },
            Ok(Member::Vds(path)) if matches!(crate::embed::load_def(&path), Ok(Some(_))) => match crate::embed::load_def(&path) {
                Ok(Some(def)) => crate::embed::describe(&path, &def),
                _ => Vec::new(),
            },
            Ok(Member::Vds(path)) => match crate::vds::load(&path) {
                Ok((_, plan)) => plan.columns.into_iter().map(|c| (c.name, c.kind.label())).collect(),
                Err(_) => Vec::new(),
            },
            Ok(Member::Db { def }) => match crate::db_in::load_def(&def) {
                Ok(Some(def)) => def.columns.into_iter().map(|c| (c.name, c.ty.label().to_string())).collect(),
                _ => Vec::new(),
            },
            Ok(Member::Hive(dir)) => crate::hive::columns(&dir).into_iter().map(|(name, ty)| (name, Kind::of(&ty).label())).collect(),
            Ok(Member::S3 { .. } | Member::HiveS3 { .. }) | Err(_) => Vec::new(),
        }
    }
}

/// Parquet ファイルの Row Group の数と行数（ファイルの終わりにある目録だけを読む）。行数は、DELETE 文で消した行を除く
pub(crate) fn parquet_size(path: &Path) -> Option<(usize, i64)> {
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(crate::append::Readable::open(path).ok()?).ok()?;
    let metadata = reader.metadata();
    let deleted: u64 = crate::update::list(metadata).unwrap_or_default().iter().filter(|u| u.deleted).map(|u| u.rows).sum();
    Some((metadata.num_row_groups(), (metadata.file_metadata().num_rows() - deleted as i64).max(0)))
}

/// Parquet ファイルの列（ファイルの終わりにある目録だけを読む）
fn parquet_columns(path: &Path) -> Vec<ColumnInfo> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let Ok(file) = crate::append::Readable::open(path) else { return Vec::new() };
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else { return Vec::new() };
    builder.schema().fields().iter().map(|f| (f.name().clone(), Kind::of(f.data_type()).label())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog(libs: &[(&str, &str)]) -> Catalog {
        let libs: Vec<(String, String)> = libs.iter().map(|(n, p)| (n.to_string(), p.to_string())).collect();
        Catalog::new(&libs, Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")))
    }

    #[test]
    fn members_and_columns_of_parquet() {
        let c = catalog(&[("売上", "data")]);
        let m = c.members("売上");
        assert!(m.contains(&"売上明細".to_string()) && m.contains(&"顧客マスタ".to_string()), "{m:?}");
        // ライブラリ名は大文字小文字を区別しない
        let cols = c.columns("売上.顧客マスタ");
        assert!(cols.iter().any(|(n, _)| n == "顧客ID"), "{cols:?}");
        assert!(c.columns("売上.無いデータ").is_empty());
        // Row Group の数と行数（Parquet だけ）
        let sizes = c.sizes("売上");
        assert!(sizes.iter().any(|s| s.name == "顧客マスタ" && s.row_groups == 1 && s.rows > 0), "{sizes:?}");
        assert!(c.sizes("sys").is_empty() && c.sizes("無いlib").is_empty());
        assert!(c.columns("無いlib.顧客マスタ").is_empty());
    }

    #[test]
    fn missing_folder_and_sys() {
        let c = catalog(&[("無い", "no_such_folder"), ("S", "s3://bucket/x")]);
        assert!(!c.has_library("無い") && !c.has_library("S"));
        assert!(c.has_library("SYS"));
        assert!(c.members("sys").contains(&"dfor".to_string()) && c.members("sys").contains(&"desc_tfor".to_string()));
        let cols = c.columns("sys.dfor");
        assert!(cols.iter().any(|(n, t)| n == "date" && t == "日付"), "{cols:?}");
    }

    #[test]
    fn members_include_vds_and_csv() {
        // 一時フォルダに CSV と仮想データセットを置く
        let dir = std::env::temp_dir().join(format!("etl_catalog_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("得意先_東.csv"), "コード;名 前\n1;a\n").unwrap();
        std::fs::copy(Path::new(env!("CARGO_MANIFEST_DIR")).join("vds/ja_JP/祝日.vds"), dir.join("祝日.vds")).unwrap();
        let path = dir.to_string_lossy().into_owned();
        // ふつうのライブラリ（LIB）は、CSV を出さない。CSV を読むライブラリは、CSV だけを出す（全部の列が文字列）
        let libs = vec![("m".to_string(), path.clone()), ("c".to_string(), path)];
        let mut def = crate::parser::CsvDef::text();
        def.delimiter = b';';
        let c = Catalog::with_work(&libs, &[None, Some(def)], &[], &[], Path::new(""), None);
        assert_eq!(c.members("M"), ["祝日"]);
        assert_eq!(c.members("C"), ["得意先_東"]);
        assert_eq!(c.columns("c.得意先_東"), [("コード".to_string(), "文字列".to_string()), ("名_前".to_string(), "文字列".to_string())]);
        assert!(!c.columns("m.祝日").is_empty());
        assert!(c.sizes("c").is_empty() && c.sizes("m").is_empty(), "CSV と仮想データセットに Row Group は無い");
        assert_eq!(c.virtual_members("m"), [("祝日".to_string(), "vds".to_string())]);
        assert!(c.virtual_members("c").is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
