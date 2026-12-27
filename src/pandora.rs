//! パンドラの箱（spec §1・§7）。
//!
//! 実行中に起きた矛盾・未定義（エラーにせず、決めた扱いで処理を続けたもの）を集め、
//! 実行後に `[パンドラの箱]` としてまとめて表示する。
//! 同じ文・同じ出来事は1つにまとめ、回数と最初の例を表示する。

use crate::date::format_ymd;
use crate::value::Value;

/// 箱の例に書く値の表示（文字列は引用符で囲む）
pub fn show_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Str(s) => format!("'{}'", s.as_str()),
        Value::Bool(b) => b.to_string(),
        Value::Date(d) => format_ymd(*d),
        Value::Timestamp(t) => crate::date::format_datetime(*t),
        Value::Vector(v) => show_vector(v),
        other => format!("{other:?}"),
    }
}

/// ベクトルを短く表す（先頭の3個と長さ。例: [0.0123, -0.0456, 0.0789, …]（256））
pub fn show_vector(v: &[f32]) -> String {
    let head: Vec<String> = v.iter().take(3).map(|x| format!("{x:.4}")).collect();
    let more = if v.len() > 3 { ", …" } else { "" };
    format!("[{}{more}]（{}）", head.join(", "), v.len())
}

/// 箱に入れた出来事1種類
#[derive(Debug, Clone, PartialEq)]
pub struct BoxItem {
    /// 文の行番号
    pub line: usize,
    /// 文の説明（例: FOREACH sys.dfor）
    pub stmt: String,
    /// 何が起きて、どう扱ったか
    pub what: String,
    /// 起きた回数
    pub count: u64,
    /// 最初に起きたときの値など
    pub example: String,
}

/// パンドラの箱
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Pandora {
    items: Vec<BoxItem>,
}

impl Pandora {
    /// 出来事を1回記録する。example は最初の1回だけ作る。
    pub fn add(&mut self, line: usize, stmt: &str, what: &str, example: impl FnOnce() -> String) {
        if let Some(item) = self.items.iter_mut().find(|i| i.line == line && i.stmt == stmt && i.what == what) {
            item.count += 1;
            return;
        }
        self.items.push(BoxItem { line, stmt: stmt.to_string(), what: what.to_string(), count: 1, example: example() });
    }

    /// 出来事を count 回まとめて記録する（example は最初の1回のもの）
    pub fn add_count(&mut self, line: usize, stmt: &str, what: &str, count: u64, example: String) {
        if let Some(item) = self.items.iter_mut().find(|i| i.line == line && i.stmt == stmt && i.what == what) {
            item.count += count;
            return;
        }
        self.items.push(BoxItem { line, stmt: stmt.to_string(), what: what.to_string(), count, example });
    }

    /// 別の箱の中身を移す（並列のワーカーの箱を合わせる）
    pub fn merge(&mut self, other: Pandora) {
        for i in other.items {
            self.add_count(i.line, &i.stmt, &i.what, i.count, i.example);
        }
    }

    /// 別の箱の中身を、文の説明の前に prefix を付けて移す（.vds の本体の出来事にファイル名を付ける）
    pub fn merge_prefixed(&mut self, other: Pandora, prefix: &str) {
        for i in other.items {
            self.add_count(i.line, &format!("{prefix} {}", i.stmt), &i.what, i.count, i.example);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn items(&self) -> &[BoxItem] {
        &self.items
    }

    /// 表示用の行（行番号の順）
    pub fn lines(&self) -> Vec<String> {
        let mut items: Vec<&BoxItem> = self.items.iter().collect();
        items.sort_by_key(|i| i.line); // 安定ソート（同じ行は起きた順）
        items
            .iter()
            .map(|i| format!("{}行目 {}: {}（{} 回。最初: {}）", i.line, i.stmt, i.what, i.count, i.example))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 同じ出来事はまとめる() {
        let mut p = Pandora::default();
        assert!(p.is_empty());
        p.add(5, "FOREACH sys.for", "上限で打ち切り", || "番号 1 ..".into());
        p.add(3, "LOOKUP sys.dfor", "2行以上", || "日付 = 2026-12-19".into());
        p.add(5, "FOREACH sys.for", "上限で打ち切り", || unreachable!("2回目は例を作らない"));
        assert_eq!(
            p.lines(),
            [
                "3行目 LOOKUP sys.dfor: 2行以上（1 回。最初: 日付 = 2026-12-19）",
                "5行目 FOREACH sys.for: 上限で打ち切り（2 回。最初: 番号 1 ..）",
            ]
        );
    }
}
