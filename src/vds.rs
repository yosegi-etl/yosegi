//! ユーザ仮想データセット（.vds ファイル。リファレンス 19章）。
//!
//! 定義ファイルを読み、ヘッダ（key= / keep=）を確かめ、本体をコンパイルする（結果の列とその型が、実行しなくても分かる）。

use std::path::Path;

use datafusion::error::{DataFusionError, Result};

use crate::compile::{compile_vds, VdsPlan};
use crate::pandora::show_value;
use crate::value::Value;
use crate::parser::{parse_vds, VdsDef};

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// .vds ファイルを読み、定義をコンパイルする。エラーにはファイル名を付ける
pub fn load(path: &Path) -> Result<(VdsDef, VdsPlan)> {
    let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let mut defs = load_defs(path)?;
    let def = defs.remove(0);
    let plan = compile_vds(&def).map_err(|e| match e {
        DataFusionError::Plan(m) => plan_err(format!("{file}: {m}")),
        other => other,
    })?;
    Ok((def, plan))
}

/// 結果の列の説明（--parse-only の表示用。例: 「基準日 日付 key=」「向き 整数 key=（省略時は 1）」「年月 整数」）
pub fn describe(plan: &VdsPlan) -> Vec<String> {
    plan.columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let key = match (&c.default, i < plan.n_keys) {
                (_, false) => String::new(),
                (None, true) => " key=".into(),
                (Some(v), true) => format!(" key=（省略時は {}）", literal(v)),
            };
            format!("{} {}{key}", c.name, c.kind.label())
        })
        .collect()
}

/// デフォルト値を、ヘッダに書く形で表す（日付は '2026-01-01'd）
fn literal(v: &Value) -> String {
    match v {
        Value::Date(d) => format!("'{}'d", crate::date::format_ymd(*d)),
        other => show_value(other),
    }
}

/// .vds ファイルを読んで定義（構文）を返す
fn load_defs(path: &Path) -> Result<Vec<VdsDef>> {
    let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let src = std::fs::read_to_string(path)
        .map_err(|e| plan_err(format!("仮想データセットの定義「{}」を読めません: {e}", path.display())))?;
    let defs = parse_vds(&src).map_err(|e| plan_err(format!("{file}: {e}")))?;
    if defs.len() > 1 {
        // 1つのファイルに定義は1つ（オーバーロードは取り下げた。spec §3A.5）
        return Err(plan_err(format!(
            "{file}: {}行目: DATASET が {} 個あります。1つのファイルに書ける定義は1つです（動きの違う定義は、ファイルを分けて作ります）",
            defs[1].line,
            defs.len()
        )));
    }
    Ok(defs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::WorkDir;

    #[test]
    fn 定義ファイルを読む() {
        let dir = WorkDir::create(None).unwrap();
        let path = dir.path().join("期間.vds");
        std::fs::write(&path, "\u{feff}DATASET key=(基準日 date) keep=(年月);\n  年月 = year(基準日 + _STEP_) * 100 + month(基準日 + _STEP_);\n  OUTPUT;\nEND;\n").unwrap();
        let (def, plan) = load(&path).unwrap();
        assert_eq!(def.vars, ["年月"]);
        assert_eq!(describe(&plan), ["基準日 日付 key=", "年月 整数"]);

        // デフォルト値も表示する
        std::fs::write(&path, "DATASET key=(基準日 date = '2026-12-01'd 店 str = '本社' 向き int = -1) keep=(x);\n  x = 1;\n  OUTPUT;\nEND;").unwrap();
        let (_, plan) = load(&path).unwrap();
        assert_eq!(describe(&plan), ["基準日 日付 key=（省略時は '2026-12-01'd）", "店 文字列 key=（省略時は '本社'）", "向き 整数 key=（省略時は -1）", "x 整数"]);
        // 型が合わなければ、読み込むときのエラー（ファイル名を付ける）
        std::fs::write(&path, "DATASET key=(k int = 'a') keep=(x);\n  x = 1;\n  OUTPUT;\nEND;").unwrap();
        let e = load(&path).unwrap_err().to_string();
        assert!(e.contains("期間.vds: 1行目: key= の引数「k」のデフォルト値の型が合いません"), "{e}");

        // 構文の誤りはファイル名と行番号を付ける
        std::fs::write(&path, "DATASET keep=x;\n  OUTPUT x;\nEND;").unwrap();
        let e = load(&path).unwrap_err().to_string();
        assert!(e.contains("期間.vds: 2行目 3文字目: 仮想データセットの定義の中では、OUTPUT; だけを書きます"), "{e}");

        // 1つのファイルに定義は1つ
        std::fs::write(&path, "DATASET keep=x; END;\nDATASET key=(k int) keep=x; END;").unwrap();
        let e = load(&path).unwrap_err().to_string();
        assert!(e.contains("期間.vds: 2行目: DATASET が 2 個あります"), "{e}");
    }
}
