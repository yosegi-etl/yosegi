//! TOML で書く .ysgio の定義（文の埋め込み）を読む。
//!
//! .vds には2つの書き方がある:
//! - `DATASET …; … END;` で始まるもの: スクリプトで書く仮想データセット（src/vds.rs。今までどおり）
//! - それ以外: TOML。`type = "csv_export"` / `type = "embedding"` などで種類を決める
//!
//! ```toml
//! type = "csv_export"
//! delimiter = "tab"
//! columns = [
//!    ["売上日", "date", "%Y/%m/%d"],
//!    ["数量",   "int"],
//! ]
//! ```

use std::ops::Range;

use toml_edit::{Document, Item};

use crate::parser::{EmbedDef, ParseError};

/// 定義の種類（type = に書く名前）
const TYPES: &str = "\"embedding\"（文の埋め込み）";

/// スクリプトで書く仮想データセットか（空白とコメント /* */ の後が DATASET）
pub fn is_script(src: &str) -> bool {
    let mut rest = src.strip_prefix('\u{feff}').unwrap_or(src).trim_start();
    while let Some(after) = rest.strip_prefix("/*") {
        match after.find("*/") {
            Some(end) => rest = after[end + 2..].trim_start(),
            None => return false,
        }
    }
    let word: String = rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
    word.eq_ignore_ascii_case("DATASET")
}

/// バイトの位置から、行と桁（1 から。桁は文字で数える）
fn place(src: &str, at: usize) -> (usize, usize) {
    let at = at.min(src.len());
    let before = &src[..at];
    let line = before.matches('\n').count() + 1;
    let col = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
    (line, col)
}

/// 読んだ TOML と、誤りの場所を作る道具
struct Doc<'a> {
    src: &'a str,
    doc: Document<&'a str>,
}

impl<'a> Doc<'a> {
    /// TOML として読む。スクリプトで書く定義なら None
    fn read(src: &'a str) -> Result<Option<Self>, ParseError> {
        if is_script(src) {
            return Ok(None);
        }
        let src = src.strip_prefix('\u{feff}').unwrap_or(src);
        match Document::parse(src) {
            Ok(doc) => Ok(Some(Doc { src, doc })),
            Err(e) => {
                let (line, col) = place(src, e.span().map_or(0, |s| s.start));
                Err(ParseError { line, col, message: format!("定義（TOML）の書き方に誤りがあります: {}（例: type = \"embedding\"。文字列は \" \" で囲み、コメントは # で書きます）", e.message()) })
            }
        }
    }

    fn error(&self, span: Option<Range<usize>>, message: impl Into<String>) -> ParseError {
        let (line, col) = place(self.src, span.map_or(0, |s| s.start));
        ParseError { line, col, message: message.into() }
    }

    /// type = の値。無い・知らない名前ならエラー
    fn kind(&self) -> Result<&str, ParseError> {
        let Some(item) = self.doc.get("type") else {
            return Err(self.error(None, format!("定義の種類がありません。type = に {TYPES} を書きます")));
        };
        match item.as_str() {
            Some(t @ "embedding") => Ok(t),
            _ => Err(self.error(item.span(), format!("type = には {TYPES} を書きます"))),
        }
    }

    /// 書いてある名前が、どれも names にあるか（知らない名前はエラー）
    fn check_names(&self, what: &str, names: &[&str]) -> Result<(), ParseError> {
        for (key, _) in self.doc.iter() {
            if !names.contains(&key) {
                let span = self.doc.as_table().key(key).and_then(|k| k.span());
                let list = names.iter().filter(|n| **n != "type").copied().collect::<Vec<_>>().join(" / ");
                return Err(self.error(span, format!("{what}に書けるのは {list} です（「{key}」があります）")));
            }
        }
        Ok(())
    }

    /// 文字列の値（無ければ None）
    fn string(&self, name: &str) -> Result<Option<(String, Option<Range<usize>>)>, ParseError> {
        let Some(item) = self.doc.get(name) else { return Ok(None) };
        match item.as_str() {
            Some(s) => Ok(Some((s.to_string(), item.span()))),
            None => Err(self.error(item.span(), format!("{name} = の値は、文字列（\" \" で囲む）で書きます"))),
        }
    }
}

/// .ysgio が埋め込みの定義か（中身は確かめない）
pub fn is_embed_def(src: &str) -> bool {
    matches!(Doc::read(src), Ok(Some(d)) if d.doc.get("type").and_then(Item::as_str) == Some("embedding"))
}

/// .ysgio が埋め込みの定義なら読んで返す。ほかの定義なら None
pub fn parse_embed_def(src: &str) -> Result<Option<EmbedDef>, ParseError> {
    let Some(d) = Doc::read(src)? else { return Ok(None) };
    if d.kind()? != "embedding" {
        return Ok(None);
    }
    const EXAMPLE: &str = "例: model = \"minishlab/potion-multilingual-128M\"";
    d.check_names("文の埋め込みの定義", &["type", "model", "path"])?;
    let get = |name: &str| -> Result<Option<String>, ParseError> {
        match d.string(name)? {
            Some((v, span)) if v.is_empty() => Err(d.error(span, format!("{name} = の値が空です"))),
            v => Ok(v.map(|(v, _)| v)),
        }
    };
    let def = EmbedDef { model: get("model")?, path: get("path")? };
    match (&def.model, &def.path) {
        (None, None) => Err(d.error(None, format!("文の埋め込みの定義には、model =（モデルの名前）か path =（モデルのフォルダ）を書きます（{EXAMPLE}）"))),
        (Some(_), Some(_)) => Err(d.error(d.doc.get("path").and_then(Item::span), "model = と path = は、どちらか一方を書きます（model = は初めて使うときに取得し、path = は手で置いたフォルダを読みます）")),
        _ => Ok(Some(def)),
    }
}

/// TOML の文字列として書く（" と \ を逃がす）
pub fn quoted(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// 「新しい定義を作る」画面で入れたもの（エディタ）。種類は kind（"embedding"）
#[derive(Debug, Clone, Default)]
pub struct NewDef {
    pub kind: String,
    /// 先頭に書くコメント（何行でも。空なら書かない）
    pub comment: String,
    // ---- 文の埋め込み ----
    pub model: String,
    pub model_path: String,
}

/// 画面で入れたものから、定義の文（TOML）を作る。省略時と同じ値は書かない。作った文は読み直して確かめ、誤りがあれば説明を返す
pub fn new_def_text(def: &NewDef) -> Result<String, String> {
    let mut out = String::new();
    for line in def.comment.lines().map(str::trim_end).filter(|l| !l.is_empty()) {
        out += &format!("# {line}\n");
    }
    match def.kind.as_str() {
        "embedding" => {
            out += "type = \"embedding\"\n";
            if !def.model.trim().is_empty() {
                out += &format!("model = {}\n", quoted(def.model.trim()));
            }
            if !def.model_path.trim().is_empty() {
                out += &format!("path = {}\n", quoted(def.model_path.trim()));
            }
            parse_embed_def(&out).map_err(|e| e.message)?;
        }
        other => return Err(format!("定義の種類「{other}」は作れません")),
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 埋め込みの定義を読む() {
        let def = parse_embed_def("\u{feff}type = \"embedding\"\nmodel = \"minishlab/potion-base-2M\"\n").unwrap().unwrap();
        assert_eq!((def.model.as_deref(), def.path), (Some("minishlab/potion-base-2M"), None));
        assert_eq!(parse_embed_def("type = \"embedding\"\npath = \"モデル\"\n").unwrap().unwrap().path.as_deref(), Some("モデル"));
        assert_eq!(parse_embed_def("DATASET key=(a int) keep=(b);\nEND;\n").unwrap(), None);
    }

    #[test]
    fn 画面で入れたものから定義を作る() {
        // 文の埋め込み
        let embed = NewDef { kind: "embedding".into(), model: " minishlab/potion-base-2M ".into(), ..NewDef::default() };
        assert_eq!(new_def_text(&embed).unwrap(), "type = \"embedding\"\nmodel = \"minishlab/potion-base-2M\"\n");
        assert!(new_def_text(&NewDef { kind: "embedding".into(), ..NewDef::default() }).unwrap_err().contains("model =（モデルの名前）か path ="));
    }

    #[test]
    fn 定義の誤り() {
        let embed = |s: &str| parse_embed_def(s).unwrap_err();
        for (e, line, text) in [
            (embed("delimiter = \"tab\"\n"), 1, "定義の種類がありません"),
            (embed("type = \"表\"\n"), 1, "type = には"),
            (embed("type = \"csv_export\"\n"), 1, "type = には \"embedding\"（文の埋め込み） を書きます"),
            (embed("type = \"embedding\"\nmodel = a\n"), 2, "定義（TOML）の書き方に誤りがあります"),
            (embed("type = \"embedding\"\npath = 3\n"), 2, "path = の値は、文字列"),
            (embed("type = \"embedding\"\n"), 1, "model =（モデルの名前）か path ="),
            (embed("type = \"embedding\"\nmodel = \"a/b\"\npath = \"c\"\n"), 3, "どちらか一方"),
            (embed("type = \"embedding\"\nmodel = \"\"\n"), 2, "model = の値が空です"),
            (embed("type = \"embedding\"\nname = \"a/b\"\n"), 2, "文の埋め込みの定義に書けるのは model / path です"),
        ] {
            assert!(e.line == line && e.message.contains(text), "{line} 行目「{text}」のはずが: {e:?}");
        }
    }
}
