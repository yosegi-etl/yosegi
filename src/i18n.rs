//! エンジンが作る文（エラー・統計・パンドラの箱・ホバーの説明）の言語。**今は土台だけ**で、文はまだ日本語のまま。
//!
//! - 基準は日本語。コードには日本語の文をそのまま書く（画面の `ui/src/i18n.ts` と同じ考え方）。
//! - 言語は [`set_language`] で決める（エディタは、起動したときに画面の言語を渡す）。決めなければ日本語。
//! - 文を英語にも対応させるときは、その文を [`tx`]（値を埋め込むなら [`tx_args`]）に通し、下の `EN` の表に英語を 1 行足す。
//!   表に無い文は、日本語のまま出る。
//! - テストは日本語の文と比べているので、日本語を基準のまま残す。

use std::borrow::Cow;
use std::fmt::Display;
use std::sync::atomic::{AtomicU8, Ordering};

/// 文の言語
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Language {
    Ja,
    En,
}

impl Language {
    /// "ja"・"en" から（ほかは None）
    pub fn from_name(name: &str) -> Option<Language> {
        match name.to_ascii_lowercase().as_str() {
            "ja" => Some(Language::Ja),
            "en" => Some(Language::En),
            _ => None,
        }
    }
}

static LANGUAGE: AtomicU8 = AtomicU8::new(0);

/// これから作る文の言語を決める（プロセス全体で 1 つ）
pub fn set_language(language: Language) {
    LANGUAGE.store(language as u8, Ordering::Relaxed);
}

/// 今の言語
pub fn language() -> Language {
    if LANGUAGE.load(Ordering::Relaxed) == Language::En as u8 { Language::En } else { Language::Ja }
}

/// 英語の表（日本語の文, 英語の文）。値を埋め込む場所は {0}・{1}…。**まだ空**（対応する文を、ここに足していく）
static EN: &[(&str, &str)] = &[];

/// 日本語の文を、今の言語にする。表に無い文は、そのまま返す
pub fn tx(text: &str) -> Cow<'_, str> {
    translate(text, language(), EN)
}

/// 値を埋め込む文: `tx_args("{0}行目: {1} が必要です", &[&line, &what])`。{0}・{1}… に、順に入れる
pub fn tx_args(text: &str, args: &[&dyn Display]) -> String {
    fill(&tx(text), args)
}

fn translate<'a>(text: &'a str, language: Language, table: &[(&'static str, &'static str)]) -> Cow<'a, str> {
    match language {
        Language::Ja => Cow::Borrowed(text),
        Language::En => table.iter().find(|(ja, _)| *ja == text).map_or(Cow::Borrowed(text), |(_, en)| Cow::Borrowed(*en)),
    }
}

/// {0}・{1}… を、args の値に置き換える（番号が args に無ければ、そのまま残す）
fn fill(text: &str, args: &[&dyn Display]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        match after.find('}').and_then(|close| after[..close].parse::<usize>().ok().map(|n| (n, close))) {
            Some((n, close)) if n < args.len() => {
                out.push_str(&args[n].to_string());
                rest = &after[close + 1..];
            }
            _ => {
                out.push('{');
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 表にある文だけ英語になる() {
        let table: &[(&str, &str)] = &[("{0}行目: {1} が必要です", "line {0}: {1} is required")];
        assert_eq!(translate("{0}行目: {1} が必要です", Language::En, table), "line {0}: {1} is required");
        assert_eq!(translate("{0}行目: {1} が必要です", Language::Ja, table), "{0}行目: {1} が必要です");
        // 表に無い文は、日本語のまま
        assert_eq!(translate("無い文", Language::En, table), "無い文");
    }

    #[test]
    fn 値を埋め込む() {
        assert_eq!(fill("line {0}: {1} is required", &[&3, &"RUN;"]), "line 3: RUN; is required");
        // 並びを変えられる・同じ値を何度も使える
        assert_eq!(fill("{1} / {0} / {1}", &[&"a", &"b"]), "b / a / b");
        // 番号が無い・番号でない { } は、そのまま
        assert_eq!(fill("{2} {名前} {", &[&1]), "{2} {名前} {");
    }

    #[test]
    fn 言語の名前() {
        assert_eq!(Language::from_name("EN"), Some(Language::En));
        assert_eq!(Language::from_name("ja"), Some(Language::Ja));
        assert_eq!(Language::from_name("fr"), None);
        // 決めなければ日本語（ほかのテストと並んで動くので、ここでは変えない）
        assert_eq!(language(), Language::Ja);
        assert_eq!(tx("そのまま"), "そのまま");
    }
}
