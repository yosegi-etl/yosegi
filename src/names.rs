//! 名前の大文字小文字をそろえる（spec §3.2）。
//! 変数名・列名・データセット名・ライブラリ名は、大文字小文字を区別しない（全角の英字も同じ）。
//! 書き方は残し、比べるときだけそろえる。

/// 比べるための形（Unicode の小文字）
pub fn fold(name: &str) -> String {
    name.to_lowercase()
}

/// 大文字小文字を区別せずに同じ名前か
pub fn same(a: &str, b: &str) -> bool {
    a == b || a.to_lowercase() == b.to_lowercase()
}

/// 列の一覧から名前を探した結果
#[derive(Debug, PartialEq)]
pub enum Found<'a> {
    /// 1つに決まった（書いたとおり、または大文字小文字だけ違う列が1つだけ）。値は列の本当の名前
    One(&'a str),
    /// 見つからない
    None,
    /// 書いたとおりの列が無く、大文字小文字だけ違う列が2つ以上ある
    Ambiguous(Vec<&'a str>),
}

/// 列の一覧から名前を探す（spec §3.2）。書いたとおりの列を先に探し、無ければ大文字小文字を区別せずに探す
pub fn find<'a>(columns: &[&'a str], name: &str) -> Found<'a> {
    if let Some(c) = columns.iter().find(|c| **c == name) {
        return Found::One(c);
    }
    let key = fold(name);
    let hits: Vec<&'a str> = columns.iter().copied().filter(|c| fold(c) == key).collect();
    match hits.len() {
        0 => Found::None,
        1 => Found::One(hits[0]),
        _ => Found::Ambiguous(hits),
    }
}

/// 大文字小文字だけ違う列の組（列の並びの順）
pub fn case_groups<'a>(columns: &[&'a str]) -> Vec<Vec<&'a str>> {
    let mut groups: Vec<(String, Vec<&'a str>)> = Vec::new();
    for c in columns {
        let key = fold(c);
        match groups.iter_mut().find(|(k, _)| *k == key) {
            Some((_, g)) => g.push(c),
            None => groups.push((key, vec![c])),
        }
    }
    groups.into_iter().map(|(_, g)| g).filter(|g| g.len() > 1).collect()
}

/// オプションの値の書き方にする: 1つならそのまま、2つ以上なら ( ) で囲む（keep=a ／ keep=(a b)）
pub fn option_value<S: AsRef<str>>(names: &[S]) -> String {
    match names {
        [name] => name.as_ref().to_string(),
        _ => format!("({})", names.iter().map(S::as_ref).collect::<Vec<_>>().join(" ")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 大文字小文字をそろえる() {
        assert!(same("Total", "TOTAL"));
        assert!(same("顧客ID", "顧客id"));
        assert!(same("ＡＢＣ", "ａｂｃ"));
        assert!(!same("売上", "売上2"));
        assert_eq!(fold("Ａmount"), "ａmount");
    }

    #[test]
    fn 列を探す() {
        let cols = ["id", "LowCase", "LOWCASE", "金額"];
        assert_eq!(find(&cols, "ID"), Found::One("id"));
        assert_eq!(find(&cols, "LOWCASE"), Found::One("LOWCASE"));
        assert_eq!(find(&cols, "lowcase"), Found::Ambiguous(vec!["LowCase", "LOWCASE"]));
        assert_eq!(find(&cols, "x"), Found::None);
        assert_eq!(case_groups(&cols), vec![vec!["LowCase", "LOWCASE"]]);
    }
}
