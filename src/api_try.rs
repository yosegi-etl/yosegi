//! Web API の定義（.ysgio の type = "api"）を画面で作るための「試しに呼ぶ」。
//!
//! 貼った URL を分け（split_url）、1 回だけ呼び（try_api）、返事から「行にできる所」と、その列の候補を出す（places）。
//! 相手とキーの決まりは、定義を読むとき（vds_toml::parse_api_def）と同じ関数で確かめる。

use serde_json::Value as Json;

use crate::api::{self, ApiType};
use crate::value::Value;

/// 貼った URL を分けたもの
#[derive(Debug, Clone, PartialEq)]
pub struct SplitUrl {
    /// ? より前
    pub url: String,
    /// ? より後ろのパラメータ（名前と値。書いてある順）
    pub params: Vec<(String, String)>,
    /// キーらしいので外したパラメータの名前（値は返さない。定義のファイルにキーが残らないように）
    pub secrets: Vec<String>,
    /// この相手に送れるキーの (名前, 入れる見出し)
    pub key: Option<(&'static str, &'static str)>,
}

/// キーを渡すのによく使われるパラメータの名前（小文字で、- と _ を除いて比べる）
const SECRET_NAMES: [&str; 9] = ["key", "apikey", "appid", "token", "accesstoken", "authtoken", "secret", "clientsecret", "password"];

/// ブラウザなどで試した URL を、呼ぶ場所とパラメータに分ける
pub fn split_url(pasted: &str) -> Result<SplitUrl, String> {
    let pasted = pasted.trim();
    let host = api::check_url(pasted)?;
    let mut url = reqwest::Url::parse(pasted).map_err(|e| e.to_string())?;
    let (secrets, params): (Vec<_>, Vec<_>) = url.query_pairs().into_owned().partition(|(name, _)| {
        let name: String = name.to_lowercase().chars().filter(|c| !matches!(c, '-' | '_')).collect();
        SECRET_NAMES.contains(&name.as_str())
    });
    url.set_query(None);
    url.set_fragment(None);
    Ok(SplitUrl { url: url.to_string(), params, secrets: secrets.into_iter().map(|(name, _)| name).collect(), key: api::key_for(&host) })
}

/// 列の候補 1 つ
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    /// 列の名前の案（場所の最後の部分。重なれば、その前の部分も付ける）
    pub name: String,
    pub ty: ApiType,
    /// 行の中の場所（a.b.0.c）
    pub path: String,
    /// 最初に見つかった、空でない値（長ければ途中まで）
    pub sample: String,
}

/// 行にできる所 1 つ
#[derive(Debug, Clone, PartialEq)]
pub struct Place {
    /// 返事の中の場所（返事そのものなら空。rows = を書かない）
    pub path: String,
    pub rows: usize,
    pub columns: Vec<Found>,
}

/// 1 回だけ呼んで、行にできる所の候補を返す（いちばん良さそうなものが先）。key は（キーの名前, 入れる見出し）
pub fn try_api(url: &str, params: &[(String, String)], key: Option<(&str, &str)>) -> Result<Vec<Place>, String> {
    let host = api::check_url(url)?;
    let header = match key {
        Some((name, header)) => {
            api::check_key(name, &host)?;
            api::check_header(header)?;
            Some((header.to_string(), api::key_of(name)?))
        }
        None => None,
    };
    let secret = header.as_ref().map(|(_, value)| value.clone());
    let (status, body) = api::fetch(url, params, header)?;
    let json: Option<Json> = serde_json::from_str(&body).ok();
    if !(200..300).contains(&status) {
        // JSON でなければ、返ってきた文の始め（Web ページなら出さない）
        let mut reason = match &json {
            Some(json) => reason(json),
            None if body.trim_start().starts_with('<') => String::new(),
            None => body.split_whitespace().collect::<Vec<_>>().join(" "),
        };
        if let Some(secret) = secret {
            reason = reason.replace(&secret, "***");
        }
        return Err(format!("相手が断りました（{status}）{}{}", if reason.is_empty() { "" } else { ": " }, short(&reason, 300)));
    }
    let json = json.ok_or_else(|| format!("返事を読めませんでした（{status}。JSON ではありません）"))?;
    let places = places(&json);
    if places.is_empty() {
        return Err("返事の中に、行にできる所がありませんでした".into());
    }
    Ok(places)
}

/// 断られたわけ（相手の文。よくある場所を順に見る）
fn reason(json: &Json) -> String {
    ["error.message", "message", "error_description", "error", "detail", "reason"].iter().find_map(|path| api::at(json, path).as_str()).unwrap_or("").to_string()
}

fn short(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &s[..end]),
        None => s.to_string(),
    }
}

/// 場所として書ける名前か（. は区切りなので、名前に入っていると指せない）
fn reachable(name: &str) -> bool {
    !name.trim().is_empty() && !name.contains('.')
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() { name.to_string() } else { format!("{path}.{name}") }
}

/// 行にできる所を探す。物の並びを、浅い所から（同じ深さなら行の多い順）。最後に、返事そのもの（1 行）
pub fn places(json: &Json) -> Vec<Place> {
    fn walk(json: &Json, path: String, depth: usize, found: &mut Vec<(usize, Place)>) {
        match json {
            // 並びの中の並びは、行の側の列になるので、ここでは見ない
            Json::Array(items) if items.iter().any(|i| i.is_object() || i.is_array()) => {
                let columns = columns(&items.iter().collect::<Vec<_>>());
                if !columns.is_empty() {
                    found.push((depth, Place { path, rows: items.len(), columns }));
                }
            }
            Json::Object(map) => {
                for (name, v) in map.iter().filter(|(name, _)| reachable(name)) {
                    walk(v, join(&path, name), depth + 1, found);
                }
            }
            _ => {}
        }
    }
    let mut found = Vec::new();
    walk(json, String::new(), 0, &mut found);
    found.sort_by_key(|(depth, p)| (*depth, std::cmp::Reverse(p.rows)));
    let mut out: Vec<Place> = found.into_iter().map(|(_, p)| p).collect();
    if json.is_object() {
        let columns = columns(&[json]);
        if !columns.is_empty() {
            out.push(Place { path: String::new(), rows: 1, columns });
        }
    }
    out
}

/// 行の並びから、列の候補を出す（どの行かにあれば出す。初めて出てきた順）
fn columns(rows: &[&Json]) -> Vec<Found> {
    fn walk<'a>(v: &'a Json, path: String, leaves: &mut Vec<(String, Vec<&'a Json>)>, index: &mut std::collections::HashMap<String, usize>) {
        match v {
            Json::Object(map) => {
                for (name, v) in map.iter().filter(|(name, _)| reachable(name)) {
                    walk(v, join(&path, name), leaves, index);
                }
            }
            // 行そのものが並びなら、番号で指す
            Json::Array(items) if path.is_empty() => {
                for (i, v) in items.iter().enumerate() {
                    walk(v, i.to_string(), leaves, index);
                }
            }
            // 行の中の、物の並びは 1 つの値にできない（行にする所として選ぶ）
            Json::Array(items) if items.iter().any(|i| i.is_object() || i.is_array()) => {}
            _ if path.is_empty() => {}
            _ => {
                let at = *index.entry(path.clone()).or_insert_with(|| {
                    leaves.push((path, Vec::new()));
                    leaves.len() - 1
                });
                leaves[at].1.push(v);
            }
        }
    }
    let (mut leaves, mut index) = (Vec::new(), std::collections::HashMap::new());
    for row in rows {
        walk(row, String::new(), &mut leaves, &mut index);
    }
    // 名前は、浅い所から先に付ける（行そのものの url が、owner.url に名前を取られないように）
    let mut order: Vec<usize> = (0..leaves.len()).collect();
    order.sort_by_key(|i| leaves[*i].0.matches('.').count());
    let mut used = std::collections::HashSet::new();
    let mut names = vec![String::new(); leaves.len()];
    for i in order {
        names[i] = column_name(&leaves[i].0, &mut used);
    }
    let mut out = Vec::with_capacity(leaves.len());
    for ((path, values), name) in leaves.into_iter().zip(names) {
        let sample = values.iter().find(|v| !v.is_null()).map_or(String::new(), |v| v.as_str().map_or_else(|| v.to_string(), str::to_string));
        out.push(Found { name, ty: guess(&values), sample: short(&sample, 100), path });
    }
    out
}

/// 値の並びから型を推測する。文字列で書いてある数は、文字列のまま
/// （番号や ID かもしれず、数にすると、読めない値が後から出たときに気づかず NULL になるため）
fn guess(values: &[&Json]) -> ApiType {
    let values: Vec<&Json> = values.iter().copied().filter(|v| !v.is_null()).collect();
    let all = |test: &dyn Fn(&Json) -> bool| !values.is_empty() && values.iter().all(|v| test(v));
    let reads = |ty: ApiType, v: &Json| v.is_string() && !matches!(ty.value(v), Value::Null);
    if all(&|v| v.is_boolean()) {
        ApiType::Bool
    } else if all(&|v| v.is_i64()) {
        ApiType::Int
    } else if all(&|v| v.is_i64() || v.is_f64()) {
        ApiType::Float
    } else if all(&|v| v.is_array()) {
        ApiType::List
    } else if all(&|v| reads(ApiType::Time, v)) {
        ApiType::Time
    } else if all(&|v| v.as_str().is_some_and(|s| s.len() >= 3) && reads(ApiType::Seconds, v)) {
        ApiType::Seconds
    } else {
        ApiType::Str
    }
}

/// 場所から、列の名前の案を作る。使えない文字は _ に。重なれば、前の部分を足し、それでも重なれば番号を付ける
fn column_name(path: &str, used: &mut std::collections::HashSet<String>) -> String {
    let parts: Vec<&str> = path.split('.').collect();
    let plain = |from: usize| {
        let mut name: String = parts[from..].join("_").chars().map(|c| if c.is_alphanumeric() { c } else { '_' }).collect();
        if name.starts_with(|c: char| c.is_numeric()) || !crate::parser::is_plain_name(&name) {
            name.insert_str(0, "c_");
        }
        name
    };
    let mut name = plain(parts.len() - 1);
    for from in (0..parts.len() - 1).rev() {
        if !used.contains(&name.to_lowercase()) {
            break;
        }
        name = plain(from);
    }
    let base = name.clone();
    let mut n = 2;
    while !used.insert(name.to_lowercase()) {
        name = format!("{base}_{n}");
        n += 1;
    }
    name
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(json: &str) -> Vec<Place> {
        places(&serde_json::from_str(json).unwrap())
    }

    fn list(p: &Place) -> Vec<(&str, &str, &str, &str)> {
        p.columns.iter().map(|c| (c.name.as_str(), c.ty.name(), c.path.as_str(), c.sample.as_str())).collect()
    }

    #[test]
    fn url_を分ける() {
        let s = split_url(" https://example.com/v3/videos?part=snippet%2Cstatistics&id=a+b&api_key=himitsu&pageToken=x#top ").unwrap();
        assert_eq!(s.url, "https://example.com/v3/videos");
        let p = |a: &str, b: &str| (a.to_string(), b.to_string());
        assert_eq!(s.params, [p("part", "snippet,statistics"), p("id", "a b"), p("pageToken", "x")]);
        assert_eq!((s.secrets, s.key), (vec!["api_key".to_string()], None));
        assert_eq!(split_url("https://youtube.googleapis.com/youtube/v3/videos").unwrap().key, Some(("youtube", "X-goog-api-key")));
        assert!(split_url("http://example.com/a").unwrap_err().contains("https://"));
        assert!(split_url("https://me:pw@example.com/a").unwrap_err().contains("利用者名"));
        assert!(split_url("example").unwrap_err().contains("URL として読めません"));
    }

    #[test]
    fn 行にする所と列を推測する() {
        let found = read(
            r#"{"kind":"list","page":{"total":2},"items":[
            {"id":"01","snippet":{"title":"題","at":"2026-12-01T00:00:00Z","tags":["a","b"],"thumbs":[{"url":"u"}]},"n":1,"rate":1,"len":"PT1M","ok":true,"none":null},
            {"id":"02","snippet":{"title":null},"n":2,"rate":1.5,"owner":{"id":7,"display-name":"名"}}]}"#,
        );
        assert_eq!(found.iter().map(|p| (p.path.as_str(), p.rows)).collect::<Vec<_>>(), [("items", 2), ("", 1)]);
        assert_eq!(
            list(&found[0]),
            [
                ("id", "string", "id", "01"),
                ("title", "string", "snippet.title", "題"),
                ("at", "datetime", "snippet.at", "2026-12-01T00:00:00Z"),
                ("tags", "list", "snippet.tags", r#"["a","b"]"#),
                ("n", "int", "n", "1"),
                ("rate", "float", "rate", "1"),
                ("len", "seconds", "len", "PT1M"),
                ("ok", "bool", "ok", "true"),
                ("none", "string", "none", ""),
                ("owner_id", "int", "owner.id", "7"),
                ("display_name", "string", "owner.display-name", "名"),
            ]
        );
        assert_eq!(list(&found[1]), [("kind", "string", "kind", "list"), ("total", "int", "page.total", "2")]);
    }

    #[test]
    fn いろいろな形の返事() {
        // 返事そのものが並び
        let found = read(r#"[{"a":1},{"b":"x"}]"#);
        assert_eq!((found.len(), found[0].path.as_str(), found[0].rows), (1, "", 2));
        assert_eq!(list(&found[0]), [("a", "int", "a", "1"), ("b", "string", "b", "x")]);
        // 行が並び（番号で指す）
        assert_eq!(list(&read(r#"{"data":[[1,"x"],[2,"y"]]}"#)[0]), [("c_0", "int", "0", "1"), ("c_1", "string", "1", "x")]);
        // 浅い所が先、同じ深さなら行の多い順
        let paths: Vec<String> = read(r#"{"x":{"deep":[{"a":1},{"a":2},{"a":3}]},"few":[{"a":1}],"many":[{"a":1},{"a":2}]}"#).into_iter().map(|p| p.path).collect();
        assert_eq!(paths, ["many", "few", "x.deep"]);
        // 同じ名前は、浅い所が先に取る
        assert_eq!(list(&read(r#"[{"owner":{"url":"o"},"url":"u"}]"#)[0]), [("owner_url", "string", "owner.url", "o"), ("url", "string", "url", "u")]);
        // 行にできる所が無い
        assert!(read("[]").is_empty() && read("{}").is_empty() && read("3").is_empty());
        // 名前に . がある所は指せないので出さない。大きすぎる整数は、桁を落とさないよう文字列で
        assert_eq!(list(&read(r#"[{"a.b":1,"big":18446744073709551615}]"#)[0]), [("big", "string", "big", "18446744073709551615")]);
    }
}
