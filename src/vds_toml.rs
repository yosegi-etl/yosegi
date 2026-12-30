//! TOML で書く .ysgio の定義（文の埋め込み・Web API）を読む。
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

use crate::api::ApiDef;
use crate::parser::{EmbedDef, ParseError};

/// 定義の種類（type = に書く名前）
const TYPES: &str = "\"embedding\"（文の埋め込み）か \"api\"（Web API を読む）";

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
            Some(t @ ("embedding" | "api")) => Ok(t),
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

/// .ysgio の種類（type = の値）。読めない・知らない種類なら None（ほかの中身は確かめない）
pub fn def_kind(src: &str) -> Option<String> {
    let d = Doc::read(src).ok()??;
    d.kind().ok().map(str::to_string)
}

/// 文の埋め込みの定義（type = "embedding"）か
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

/// .ysgio が API の定義（type = "api"）なら読んで返す。ほかの定義なら None（src/api.rs）
pub fn parse_api_def(src: &str) -> Result<Option<ApiDef>, ParseError> {
    use crate::api::{check_header, check_key, check_url, ApiColumn, ApiType, TYPE_NAMES};
    let Some(d) = Doc::read(src)? else { return Ok(None) };
    if d.kind()? != "api" {
        return Ok(None);
    }
    d.check_names("API の定義", &["type", "url", "key", "key_header", "args", "params", "rows", "page", "columns", "error", "errors"])?;
    // 空でない文字列
    let get = |name: &str| -> Result<Option<(String, Option<Range<usize>>)>, ParseError> {
        match d.string(name)? {
            Some((v, span)) if v.trim().is_empty() => Err(d.error(span, format!("{name} = の値が空です"))),
            v => Ok(v),
        }
    };
    // 文字列の並び（[["a", "b"], …] の内側と、page = ["a", "b"]）
    let words = |v: &toml_edit::Value, what: &str| -> Result<Vec<String>, ParseError> {
        let list = v.as_array().ok_or_else(|| d.error(v.span(), format!("{what}（文字列は \" \" で囲みます）")))?;
        list.iter().map(|w| w.as_str().filter(|s| !s.trim().is_empty()).map(str::to_string).ok_or_else(|| d.error(w.span(), format!("{what}（文字列は \" \" で囲みます）")))).collect()
    };
    // 並びの並び（args = と columns =）
    let lists = |name: &str, what: &str| -> Result<Vec<(Vec<String>, Option<Range<usize>>)>, ParseError> {
        let Some(item) = d.doc.get(name) else { return Ok(Vec::new()) };
        let outer = item.as_array().ok_or_else(|| d.error(item.span(), what))?;
        outer.iter().map(|v| Ok((words(v, what)?, v.span()))).collect()
    };
    // 名前 = "値" の表（params = と [errors]）
    let table = |name: &str| -> Result<Vec<(String, String)>, ParseError> {
        let Some(item) = d.doc.get(name) else { return Ok(Vec::new()) };
        let what = format!("{name} = には、名前 = \"値\" を並べます（例: {name} = {{ part = \"snippet\" }}）");
        let t = item.as_table_like().ok_or_else(|| d.error(item.span(), what.as_str()))?;
        t.iter().map(|(k, v)| v.as_str().map(|s| (k.to_string(), s.to_string())).ok_or_else(|| d.error(v.span(), format!("{name} = の「{k}」の値は、文字列（\" \" で囲む）で書きます")))).collect()
    };

    // url: https だけ（この PC の中の相手だけは http でもよい）。パラメータは params = に書く
    let Some((url, url_span)) = get("url")? else {
        return Err(d.error(None, "API の定義には、url =（呼ぶ場所）を書きます（例: url = \"https://example.com/v1/items\"）"));
    };
    let host = check_url(&url).map_err(|m| d.error(url_span.clone(), m))?;
    if url.contains(['?', '#']) {
        return Err(d.error(url_span, "url = には、? より後ろを書きません（パラメータは params = に、キーは key = に書きます）"));
    }

    // key: 知っている名前だけ。送ってよい相手も決まっている
    let key = match (get("key")?, get("key_header")?) {
        (None, None) => None,
        (None, Some((_, span))) => return Err(d.error(span, "key_header = は、key =（「API キーの管理」に登録した名前）と一緒に書きます")),
        (Some((_, span)), None) => return Err(d.error(span, "key = を書くときは、key_header =（キーを入れる見出しの名前。例: key_header = \"X-goog-api-key\"）も書きます")),
        (Some((name, span)), Some((header, header_span))) => {
            check_key(&name, &host).map_err(|m| d.error(span, m))?;
            check_header(&header).map_err(|m| d.error(header_span, m))?;
            Some((name, header))
        }
    };

    const ARGS: &str = "args = には、[\"key= で受け取る名前\", \"渡すパラメータ\"] を並べます（例: args = [[\"video_id\", \"id\"]]）";
    let mut names: Vec<String> = Vec::new();
    let mut unique = |name: &str, span: &Option<Range<usize>>| -> Result<(), ParseError> {
        if !crate::parser::is_plain_name(name) {
            return Err(d.error(span.clone(), format!("「{name}」は、列の名前に使えません（空白や記号の無い名前にします）")));
        }
        if names.iter().any(|n| n.eq_ignore_ascii_case(name)) {
            return Err(d.error(span.clone(), format!("「{name}」が 2 回あります（args = と columns = の名前は、重ならないようにします）")));
        }
        names.push(name.to_string());
        Ok(())
    };
    let mut args = Vec::new();
    for (w, span) in lists("args", ARGS)? {
        let [name, param] = w.as_slice() else { return Err(d.error(span, ARGS)) };
        unique(name, &span)?;
        args.push((name.clone(), param.clone()));
    }
    let columns_what = format!("columns = には、[\"列の名前\", \"型\", \"返事の中の場所\"] を並べます（例: columns = [[\"title\", \"string\", \"snippet.title\"]]。型は {TYPE_NAMES}。場所を省くと、列の名前と同じ）");
    let mut columns = Vec::new();
    for (w, span) in lists("columns", &columns_what)? {
        let (name, ty, path) = match w.as_slice() {
            [name, ty] => (name, ty, name),
            [name, ty, path] => (name, ty, path),
            _ => return Err(d.error(span, columns_what.as_str())),
        };
        let Some(ty) = ApiType::from_name(ty) else {
            return Err(d.error(span, format!("列「{name}」の型「{ty}」は使えません（型は {TYPE_NAMES}）")));
        };
        unique(name, &span)?;
        columns.push(ApiColumn { name: name.clone(), ty, path: path.clone() });
    }
    if columns.is_empty() {
        return Err(d.error(d.doc.get("columns").and_then(Item::span), columns_what));
    }
    const PAGE: &str = "page = には、[\"続きを読むパラメータ\", \"返事の中の、続きの印の場所\"] を書きます（例: page = [\"pageToken\", \"nextPageToken\"]）";
    let page = match d.doc.get("page") {
        None => None,
        Some(item) => {
            let w = item.as_value().ok_or_else(|| d.error(item.span(), PAGE)).and_then(|v| words(v, PAGE))?;
            let [param, next] = w.as_slice() else { return Err(d.error(item.span(), PAGE)) };
            Some((param.clone(), next.clone()))
        }
    };
    let errors = table("errors")?;
    let error = get("error")?.map(|(v, _)| v);
    if error.is_none() && !errors.is_empty() {
        return Err(d.error(d.doc.as_table().key("errors").and_then(|k| k.span()), "errors = を書くときは、error =（断られたときの、理由の名前の場所。例: error = \"error.errors.0.reason\"）も書きます"));
    }
    Ok(Some(ApiDef { url, key, args, params: table("params")?, rows: get("rows")?.map(|(v, _)| v), page, columns, error, errors }))
}

/// TOML の文字列として書く（" と \ を逃がす）
pub fn quoted(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04X}", c as u32)),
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

/// API の定義の文（TOML）を作る（画面で定義を作るとき）。作った文は読み直して確かめ、誤りがあれば説明を返す
pub fn api_def_text(def: &ApiDef, comment: &str) -> Result<String, String> {
    let list = |words: &[&str]| format!("[{}]", words.iter().map(|w| quoted(w)).collect::<Vec<_>>().join(", "));
    let mut out = String::new();
    for line in comment.lines().map(str::trim_end).filter(|l| !l.is_empty()) {
        out += &format!("# {line}\n");
    }
    out += &format!("type = \"api\"\nurl = {}\n", quoted(&def.url));
    if let Some((name, header)) = &def.key {
        out += &format!("key = {}\nkey_header = {}\n", quoted(name), quoted(header));
    }
    if !def.args.is_empty() {
        out += &format!("args = [{}]\n", def.args.iter().map(|(name, param)| list(&[name, param])).collect::<Vec<_>>().join(", "));
    }
    if !def.params.is_empty() {
        // 名前は、記号（[] など）が入ることがあるので、そのまま書けないものは囲む
        let bare = |k: &str| !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'));
        out += &format!("params = {{ {} }}\n", def.params.iter().map(|(k, v)| format!("{} = {}", if bare(k) { k.clone() } else { quoted(k) }, quoted(v))).collect::<Vec<_>>().join(", "));
    }
    if let Some(rows) = &def.rows {
        out += &format!("rows = {}\n", quoted(rows));
    }
    if let Some((param, next)) = &def.page {
        out += &format!("page = {}\n", list(&[param, next]));
    }
    out += "columns = [\n";
    for c in &def.columns {
        // 場所が列の名前と同じなら省く
        let words = [c.name.as_str(), c.ty.name(), c.path.as_str()];
        out += &format!("   {},\n", list(if c.path == c.name { &words[..2] } else { &words }));
    }
    out += "]\n";
    if let Some(error) = &def.error {
        out += &format!("error = {}\n", quoted(error));
    }
    if !def.errors.is_empty() {
        out += "\n[errors]\n";
        for (name, message) in &def.errors {
            out += &format!("{} = {}\n", quoted(name), quoted(message));
        }
    }
    parse_api_def(&out).map_err(|e| e.message)?;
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
    fn api_の定義を読む() {
        let def = parse_api_def("type = \"api\"\nurl = \"https://example.com/v1/items\"\nargs = [[\"id\", \"item\"]]\nparams = { size = \"10\" }\nrows = \"data\"\npage = [\"cursor\", \"next\"]\ncolumns = [[\"name\", \"string\"], [\"n\", \"int\", \"count.total\"]]\n").unwrap().unwrap();
        assert_eq!(def.url, "https://example.com/v1/items");
        assert_eq!(def.args, [("id".to_string(), "item".to_string())]);
        assert_eq!(def.params, [("size".to_string(), "10".to_string())]);
        assert_eq!((def.rows.as_deref(), def.page), (Some("data"), Some(("cursor".to_string(), "next".to_string()))));
        assert_eq!(def.columns.iter().map(|c| (c.name.as_str(), c.path.as_str())).collect::<Vec<_>>(), [("name", "name"), ("n", "count.total")]);
        assert_eq!(def.key, None);
        // ほかの定義は None。埋め込みの側から見ても None
        assert_eq!(parse_api_def("type = \"embedding\"\nmodel = \"a/b\"\n").unwrap(), None);
        assert_eq!(parse_embed_def("type = \"api\"\n").unwrap(), None);
        // この PC の中の相手は http でもよい
        assert!(parse_api_def("type = \"api\"\nurl = \"http://127.0.0.1:8080/a\"\ncolumns = [[\"a\", \"string\"]]\n").is_ok());
    }

    /// 見本の定義を読んで書き、もう一度読むと、同じ中身になる
    #[test]
    fn api_の定義を書く() {
        for name in ["videos", "comments", "replies"] {
            let text = std::fs::read_to_string(format!("{}/samples/youtube/{name}.ysgio", env!("CARGO_MANIFEST_DIR"))).unwrap();
            let def = parse_api_def(&text).unwrap().unwrap();
            assert_eq!(parse_api_def(&api_def_text(&def, "説明").unwrap()).unwrap().unwrap(), def, "{name}");
        }
        use crate::api::{ApiColumn, ApiType};
        let column = |name: &str, path: &str| ApiColumn { name: name.into(), ty: ApiType::Str, path: path.into() };
        let def = ApiDef { url: "https://example.com/a".into(), args: vec![("q".into(), "q".into())], params: vec![("page[size]".into(), "a\"b\n".into())], columns: vec![column("name", "name"), column("city", "address.city")], ..ApiDef::default() };
        let text = api_def_text(&def, "人の一覧\n").unwrap();
        assert_eq!(text, "# 人の一覧\ntype = \"api\"\nurl = \"https://example.com/a\"\nargs = [[\"q\", \"q\"]]\nparams = { \"page[size]\" = \"a\\\"b\\u000A\" }\ncolumns = [\n   [\"name\", \"string\"],\n   [\"city\", \"string\", \"address.city\"],\n]\n");
        assert_eq!(parse_api_def(&text).unwrap().unwrap(), def);
        assert!(api_def_text(&ApiDef { columns: Vec::new(), ..def }, "").unwrap_err().contains("columns = には"));
    }

    #[test]
    fn api_の定義の誤り() {
        let api = |rest: &str| parse_api_def(&format!("type = \"api\"\n{rest}")).unwrap_err();
        const URL: &str = "url = \"https://youtube.googleapis.com/youtube/v3/videos\"\n";
        const COLS: &str = "columns = [[\"a\", \"string\"]]\n";
        for (e, line, text) in [
            (api(COLS), 1, "url =（呼ぶ場所）を書きます"),
            (api("url = \"http://example.com/a\"\n"), 2, "https:// で始めます"),
            (api("url = \"https://example.com/a?key=1\"\n"), 2, "? より後ろ"),
            (api("url = \"example\"\n"), 2, "URL として読めません"),
            (api(URL), 1, "columns = には"),
            (api(&format!("{URL}columns = [[\"a\", \"text\"]]\n")), 3, "型「text」は使えません"),
            (api(&format!("{URL}columns = [[\"a\"]]\n")), 3, "columns = には"),
            (api(&format!("{URL}columns = [[\"a\", \"int\"], [\"A\", \"int\"]]\n")), 3, "「A」が 2 回あります"),
            (api(&format!("{URL}args = [[\"a\", \"id\"]]\n{COLS}")), 4, "「a」が 2 回あります"),
            (api(&format!("{URL}args = [\"a\"]\n{COLS}")), 3, "args = には"),
            (api(&format!("{URL}{COLS}page = \"pageToken\"\n")), 4, "page = には"),
            (api(&format!("{URL}{COLS}params = {{ n = 3 }}\n")), 4, "「n」の値は、文字列"),
            (api(&format!("{URL}{COLS}key = \"youtube\"\n")), 4, "key_header ="),
            (api(&format!("{URL}{COLS}key_header = \"X\"\n")), 4, "key =（「API キーの管理」"),
            (api(&format!("{URL}{COLS}key = \"claude\"\nkey_header = \"X\"\n")), 4, "key = に書けるのは \"youtube\" です"),
            // キーは、決まった相手にしか送らない
            (api(&format!("url = \"https://example.com/a\"\n{COLS}key = \"youtube\"\nkey_header = \"X\"\n")), 4, "キー「youtube」を送れる相手は"),
            (api(&format!("{URL}{COLS}[errors]\nx = \"y\"\n")), 4, "error =（"),
            (api(&format!("{URL}{COLS}method = \"POST\"\n")), 4, "API の定義に書けるのは"),
        ] {
            assert!(e.line == line && e.message.contains(text), "{line} 行目「{text}」のはずが: {e:?}");
        }
    }

    #[test]
    fn 定義の誤り() {
        let embed = |s: &str| parse_embed_def(s).unwrap_err();
        for (e, line, text) in [
            (embed("delimiter = \"tab\"\n"), 1, "定義の種類がありません"),
            (embed("type = \"表\"\n"), 1, "type = には"),
            (embed("type = \"csv_export\"\n"), 1, "type = には \"embedding\"（文の埋め込み）か \"api\"（Web API を読む） を書きます"),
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
