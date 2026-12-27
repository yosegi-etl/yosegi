//! STREAM のデータセットの並び（spec §4.1）を、実際に読むデータセット名の並びにする。
//!
//! - 名前（スクリプトに書いた名前）: そのまま。無ければエラー（.vds は並びに入れられない）
//! - データセット型のバインド変数の値から来た名前: 在るものだけ（並べた順）。無いものは飛ばし、パンドラの箱に入れる
//!   （sys.dfor で作った年月の名前を足しておく、という使い方で、まだ無い月があっても止まらないように）
//!
//! - 前方一致（ライブラリ名.名前の頭:）: 名前がその頭で始まる Parquet のデータセット（名前の順）。1つも無くても、エラーにしない
//!   （2026-12-27 に戻した。利用者の決め: LIVE; で「来たものを読み続ける」のに使う。大文字小文字は区別しない。.vds は拾わない）
//!
//! 同じデータセットを 2 回書くとエラー（前方一致で重なった分は、1 回だけ読む）。
//! 番号の範囲（data01-data12）・ワイルドカード（data*）は、無い（2026-12-26 に無くした）。

use datafusion::error::{DataFusionError, Result};

use crate::library::{Libraries, Member};
use crate::pandora::Pandora;
use crate::parser::DatasetItem;

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// データセット name が在るか（Parquet・S3 は、ファイルが在るか。CSV・DB の表・仮想データセットは、定義が在れば在る）
pub fn exists(libs: &Libraries, name: &str) -> Result<bool> {
    Ok(match libs.resolve_input(name)? {
        Member::Parquet(path) => path.exists(),
        Member::S3 { size, .. } => size.is_some(),
        Member::Vds(_) | Member::Csv { .. } | Member::Db { .. } | Member::Hive(_) => true,
        // 実行の初めに取った一覧に、そのフォルダがあるか
        Member::HiveS3 { .. } => libs.hive_remote(name).is_some_and(|(s3, member)| s3.hive_folders().iter().any(|f| f == member)),
    })
}

/// 前方一致 prefix（ライブラリ名.名前の頭。1レベル名は work）に合う、Parquet のデータセット名・CSV のライブラリの CSV の名前
/// （書いたとおりのライブラリ名を付けた形。名前の順）。DB・HIVE のライブラリは選べない
pub fn prefix_matches(libs: &Libraries, prefix: &str) -> Result<Vec<String>> {
    let (lib, head) = match prefix.split_once('.') {
        Some((lib, head)) => (Some(lib), head),
        None => (None, prefix),
    };
    let lib_name = lib.unwrap_or("work");
    if libs.is_odbc(lib_name) || libs.is_hive(lib_name) {
        return Err(plan_err(format!("「{prefix}:」: 名前の頭で選べるのは、Parquet のライブラリ（LIB）と CSV のライブラリ（CSV）のデータセットだけです")));
    }
    let head = head.to_lowercase();
    let mut members: Vec<String> = libs.parquet_members(lib_name)?.into_iter().filter(|m| m.to_lowercase().starts_with(&head)).collect();
    members.sort();
    Ok(members.into_iter().map(|m| lib.map_or_else(|| m.clone(), |lib| format!("{lib}.{m}"))).collect())
}

/// データセットの並びを、読むデータセット名の並びにする。バインド変数から来た名前のうち、無いものは飛ばしてパンドラの箱に入れる（line は STREAM の行番号）
pub fn expand(items: &[DatasetItem], libs: &Libraries, line: usize, pandora: &mut Pandora) -> Result<Vec<String>> {
    let mut names: Vec<String> = Vec::new();
    let at = |m: String| plan_err(format!("{line}行目: STREAM: {m}"));
    // バインド変数ごとの、飛ばしたデータセット（数と、最初の名前）
    let mut skipped: Vec<(String, u64, String)> = Vec::new();
    for item in items {
        // 前方一致: 今、名前の合うデータセット（1つも無ければ、何も足さない。もう並びにあるものは、足さない）
        if let DatasetItem::Prefix { prefix } = item {
            for name in prefix_matches(libs, prefix).map_err(|e| at(e.message().to_string()))? {
                if !names.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
                    names.push(name);
                }
            }
            continue;
        }
        let name = item.text();
        match libs.resolve_input(&name)? {
            Member::Vds(_) => return Err(at(format!("「{name}」は仮想データセット（.vds）なので、データセットの並びには入れられません"))),
            Member::Parquet(_) | Member::S3 { .. } if !exists(libs, &name)? => {
                if let DatasetItem::Bound { bind, .. } = item {
                    match skipped.iter_mut().find(|(b, _, _)| b == bind) {
                        Some((_, n, _)) => *n += 1,
                        None => skipped.push((bind.clone(), 1, name.clone())),
                    }
                    continue;
                }
                let place = match libs.resolve_input(&name)? {
                    Member::Parquet(path) => path.display().to_string(),
                    Member::S3 { url, .. } => url,
                    _ => String::new(),
                };
                return Err(at(format!("データセット「{name}」が見つかりません（探した場所: {place}）")));
            }
            _ => {}
        }
        if names.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
            return Err(at(format!("データセット「{name}」が並びに2回入っています")));
        }
        names.push(name);
    }
    for (bind, n, first) in skipped {
        // 見出しは、書いたとおりの形（ライブラリ名.@名前。work は @名前）
        let lib = first.split_once('.').map_or(String::new(), |(lib, _)| format!("{lib}."));
        pandora.add_count(line, &format!("STREAM {lib}@{bind}"), "バインド変数に入っているデータセットのうち、無いものを飛ばしました", n, first);
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::WorkDir;
    use crate::parser::Libname;

    fn setup(files: &[&str]) -> (WorkDir, Libraries) {
        let work = WorkDir::create(None).unwrap();
        let data = work.path().join("d");
        std::fs::create_dir(&data).unwrap();
        for f in files {
            std::fs::write(data.join(f), b"x").unwrap();
        }
        let libs = Libraries::new(&[Libname { name: "売上".into(), path: data.to_string_lossy().into(), ..Default::default() }], work.path()).unwrap();
        (work, libs)
    }

    fn name(text: &str) -> DatasetItem {
        DatasetItem::Name(text.to_string())
    }

    fn bound(text: &str) -> DatasetItem {
        DatasetItem::Bound { name: text.to_string(), bind: "対象".to_string() }
    }

    #[test]
    fn バインド変数から来た名前は_無いものを飛ばして箱に入れる() {
        let (_w, libs) = setup(&["m2611.parquet", "m2612.parquet", "m2701.parquet"]);
        let mut p = Pandora::default();
        let names = expand(&[bound("売上.m2611"), bound("売上.m2613"), bound("売上.m2612"), bound("売上.m2614"), name("売上.m2701")], &libs, 3, &mut p).unwrap();
        assert_eq!(names, ["売上.m2611", "売上.m2612", "売上.m2701"]);
        assert_eq!(p.lines(), ["3行目 STREAM 売上.@対象: バインド変数に入っているデータセットのうち、無いものを飛ばしました（2 回。最初: 売上.m2613）"]);
        // 全部無ければ、空（呼ぶ側が、ステップを実行しない）
        let mut p = Pandora::default();
        assert!(expand(&[bound("売上.無い")], &libs, 3, &mut p).unwrap().is_empty());
    }

    #[test]
    fn 前方一致は_名前の合う_parquet_を名前の順に() {
        let (_w, libs) = setup(&["m2612.parquet", "M2611.parquet", "m27.vds", "n01.parquet", "m2610.csv"]);
        let prefix = |text: &str| DatasetItem::Prefix { prefix: text.to_string() };
        let mut p = Pandora::default();
        // 大文字小文字は区別しない。.vds とほかのファイルは拾わない
        assert_eq!(expand(&[prefix("売上.m26")], &libs, 1, &mut p).unwrap(), ["売上.M2611", "売上.m2612"]);
        // ほかの名前と並べられる。重なった分は、1 回だけ読む
        assert_eq!(expand(&[name("売上.m2612"), prefix("売上.m"), prefix("売上.n")], &libs, 1, &mut p).unwrap(), ["売上.m2612", "売上.M2611", "売上.n01"]);
        // 1つも無くても、エラーにしない（呼ぶ側が、ステップを実行しない）。箱にも入れない
        assert!(expand(&[prefix("売上.zz")], &libs, 1, &mut p).unwrap().is_empty());
        assert!(p.is_empty());
        // 定義していないライブラリは、エラー
        let e = expand(&[prefix("無い.a")], &libs, 2, &mut p).unwrap_err().to_string();
        assert!(e.contains("2行目: STREAM: ") && e.contains("ライブラリ「無い」は定義されていません"), "{e}");
    }

    #[test]
    fn 書いた名前は_無ければエラー() {
        let (_w, libs) = setup(&["data01.parquet", "data02.parquet", "data03.vds"]);
        let mut p = Pandora::default();
        assert_eq!(expand(&[name("売上.data02"), name("売上.data01")], &libs, 1, &mut p).unwrap(), ["売上.data02", "売上.data01"]);
        assert!(p.is_empty());
        let e = expand(&[name("売上.data01"), bound("売上.DATA01")], &libs, 1, &mut p).unwrap_err().to_string();
        assert!(e.contains("1行目: STREAM: データセット「売上.DATA01」が並びに2回入っています"), "{e}");
        let e = expand(&[name("売上.zz")], &libs, 1, &mut p).unwrap_err().to_string();
        assert!(e.contains("データセット「売上.zz」が見つかりません"), "{e}");
        let e = expand(&[name("売上.data01"), name("売上.data03")], &libs, 1, &mut p).unwrap_err().to_string();
        assert!(e.contains("仮想データセット（.vds）なので"), "{e}");
        assert!(exists(&libs, "売上.data01").unwrap() && !exists(&libs, "売上.zz").unwrap());
    }
}
