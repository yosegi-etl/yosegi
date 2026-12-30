//! TOML（.ysgio の type = "api"）で定義する、Web API を読む仮想データセット。
//!
//! 扱うのは「GET で呼ぶと、JSON で行の並びが返る」型だけ。
//!
//! ```toml
//! type = "api"
//! url = "https://youtube.googleapis.com/youtube/v3/videos"
//! key = "youtube"                  # 「API キーの管理」に登録した名前
//! key_header = "X-goog-api-key"    # キーを入れる見出し（キーは URL に入れない）
//! args = [["video_id", "id"]]      # key= で受け取る名前 → 渡すパラメータ
//! params = { part = "snippet,statistics" }
//! rows = "items"                   # 返事の中の、行の並びの場所
//! page = ["pageToken", "nextPageToken"]   # 続きを読むパラメータ ← 返事の中の印の場所
//! columns = [
//!    ["title",      "string", "snippet.title"],
//!    ["view_count", "int",    "statistics.viewCount"],
//! ]
//! ```
//!
//! - 増分 1 つが 1 ページ。rows= に届いたら、続きは読まない。
//! - 読めないとき（キーが無い・断られた）は 0 行にして、わけをパンドラの箱に出す（virtual_ds の側）。
//! - キーは、決まった相手（ホスト）にしか送らない（KEYS）。人からもらった定義が、キーをよそへ送れないようにするため。

use std::collections::HashMap;
use std::path::Path;
use std::sync::{LazyLock, Mutex};

use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};
use serde_json::Value as Json;

use crate::value::{Kind, SmallStr, Value};

/// 使えるキーの名前と、そのキーを送ってよい相手（ホスト）
const KEYS: [(&str, &[&str]); 1] = [("youtube", &["youtube.googleapis.com", "www.googleapis.com"])];

/// キーの名前から、送ってよい相手。知らない名前なら None
pub fn key_hosts(name: &str) -> Option<&'static [&'static str]> {
    KEYS.iter().find(|(n, _)| *n == name).map(|(_, hosts)| *hosts)
}

/// 相手（ホスト）に送ってよいキーの (名前, 入れる見出し)。画面で定義を作るときに、選べるものだけを出すため
pub fn key_for(host: &str) -> Option<(&'static str, &'static str)> {
    // 今あるキーは Google のものだけなので、見出しは 1 つ
    KEYS.iter().find(|(_, hosts)| hosts.contains(&host)).map(|(name, _)| (*name, "X-goog-api-key"))
}

/// 使えるキーの名前（エラーの文に出す）
pub fn key_names() -> String {
    KEYS.iter().map(|(n, _)| format!("\"{n}\"")).collect::<Vec<_>>().join(" / ")
}

/// 呼んでよい URL か確かめ、相手（ホスト）を返す。https だけ（この PC の中の相手だけは http でもよい）。
/// 定義を読むときと、画面の「試しに呼ぶ」の両方で使う
pub fn check_url(url: &str) -> std::result::Result<String, String> {
    let parsed = reqwest::Url::parse(url).map_err(|_| "url = の値を、URL として読めません（例: url = \"https://example.com/v1/items\"）")?;
    let host = parsed.host_str().unwrap_or("").to_lowercase();
    let local = matches!(host.as_str(), "localhost" | "127.0.0.1");
    if !(parsed.scheme() == "https" || (parsed.scheme() == "http" && local)) {
        return Err("url = は https:// で始めます（暗号化しない通信は、この PC の中の相手 http://localhost・http://127.0.0.1 だけです）".into());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("url = には、利用者名とパスワードを書きません（キーは key = に書きます）".into());
    }
    Ok(host)
}

/// キー name を、相手 host に送ってよいか
pub fn check_key(name: &str, host: &str) -> std::result::Result<(), String> {
    let Some(hosts) = key_hosts(name) else {
        return Err(format!("key = に書けるのは {} です（「API キーの管理」に登録した名前。「{name}」があります）", key_names()));
    };
    if !hosts.contains(&host) {
        return Err(format!("キー「{name}」を送れる相手は {} だけです（url = の相手は「{host}」）", hosts.join(" / ")));
    }
    Ok(())
}

/// キーを入れる見出しの名前として読めるか
pub fn check_header(header: &str) -> std::result::Result<(), String> {
    match reqwest::header::HeaderName::from_bytes(header.as_bytes()) {
        Ok(_) => Ok(()),
        Err(_) => Err("key_header = の値を、見出しの名前として読めません（例: key_header = \"X-goog-api-key\"）".into()),
    }
}

/// 列の型（columns = の 2 つ目に書く名前）
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ApiType {
    Str,
    Int,
    Float,
    Bool,
    /// 日時（ISO 8601）。この PC の時刻にする
    Time,
    /// 長さ（ISO 8601 の PT1M30S）を、秒の整数にする
    Seconds,
    /// 文字列の並びを , でつないだ文字列
    List,
}

/// 型の名前の一覧（エラーの文と説明に出す）
pub const TYPE_NAMES: &str = "string / int / float / bool / datetime / seconds / list";

impl ApiType {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "string" => ApiType::Str,
            "int" => ApiType::Int,
            "float" => ApiType::Float,
            "bool" => ApiType::Bool,
            "datetime" => ApiType::Time,
            "seconds" => ApiType::Seconds,
            "list" => ApiType::List,
            _ => return None,
        })
    }

    /// 定義に書く名前（from_name の逆）
    pub fn name(self) -> &'static str {
        match self {
            ApiType::Str => "string",
            ApiType::Int => "int",
            ApiType::Float => "float",
            ApiType::Bool => "bool",
            ApiType::Time => "datetime",
            ApiType::Seconds => "seconds",
            ApiType::List => "list",
        }
    }

    pub fn kind(self) -> Kind {
        match self {
            ApiType::Str | ApiType::List => Kind::Str,
            ApiType::Int | ApiType::Seconds => Kind::Int,
            ApiType::Float => Kind::Float,
            ApiType::Bool => Kind::Bool,
            ApiType::Time => Kind::Timestamp,
        }
    }

    /// 返事の値を、この型の値にする。読めなければ NULL
    pub(crate) fn value(self, v: &Json) -> Value {
        match self {
            ApiType::Str => match v {
                Json::String(s) => Value::Str(SmallStr::from(s.as_str())),
                Json::Number(_) | Json::Bool(_) => Value::Str(SmallStr::from(v.to_string().as_str())),
                _ => Value::Null,
            },
            ApiType::Int => int(v),
            ApiType::Float => match v.as_f64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())) {
                Some(x) => Value::Float(x),
                None => Value::Null,
            },
            ApiType::Bool => match v.as_bool().or_else(|| v.as_str().and_then(|s| s.parse().ok())) {
                Some(b) => Value::Bool(b),
                None => Value::Null,
            },
            ApiType::Time => time(v),
            ApiType::Seconds => seconds(v),
            ApiType::List => match v.as_array() {
                Some(items) if !items.is_empty() => {
                    let words: Vec<String> = items.iter().map(|i| i.as_str().map_or_else(|| i.to_string(), str::to_string)).collect();
                    Value::Str(SmallStr::from(words.join(",").as_str()))
                }
                _ => Value::Null,
            },
        }
    }
}

/// 列 1 つ（名前・型・返事の中の場所）
#[derive(Debug, Clone, PartialEq)]
pub struct ApiColumn {
    pub name: String,
    pub ty: ApiType,
    pub path: String,
}

/// API の定義（.ysgio の type = "api"）
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ApiDef {
    pub url: String,
    /// キーの名前（「API キーの管理」に登録したもの）と、入れる見出し
    pub key: Option<(String, String)>,
    /// key= で受け取る名前 → 渡すパラメータ
    pub args: Vec<(String, String)>,
    /// いつも渡すパラメータ
    pub params: Vec<(String, String)>,
    /// 行の並びの場所（無ければ、返事そのもの）
    pub rows: Option<String>,
    /// 続きを読むパラメータと、返事の中の印の場所
    pub page: Option<(String, String)>,
    pub columns: Vec<ApiColumn>,
    /// 断られたときの、理由の名前の場所と、名前ごとの知らせ
    pub error: Option<String>,
    pub errors: Vec<(String, String)>,
}

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// .ysgio を読み、API の定義なら返す（ほかの定義なら None）。エラーにはファイル名を付ける
pub fn load_def(path: &Path) -> Result<Option<ApiDef>> {
    let src = std::fs::read_to_string(path).map_err(|e| plan_err(format!("仮想データセットの定義「{}」を読めません: {e}", path.display())))?;
    let file = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    crate::vds_toml::parse_api_def(&src).map_err(|e| plan_err(format!("{file}: {e}")))
}

/// 列の名前と型の表示（エディタの補完・ホバー、--parse-only の表示用）。先頭の args の数だけが key= の引数
pub fn describe(def: &ApiDef) -> Vec<(String, String)> {
    let args = def.args.iter().map(|(name, _)| (name.clone(), Kind::Str.label()));
    args.chain(def.columns.iter().map(|c| (c.name.clone(), c.ty.kind().label()))).collect()
}

/// 返事の中の場所（a.b.0.c）をたどる。無ければ Null
pub(crate) fn at<'a>(json: &'a Json, path: &str) -> &'a Json {
    path.split('.').filter(|p| !p.is_empty()).fold(json, |v, part| match part.parse::<usize>() {
        Ok(i) if v.is_array() => &v[i],
        _ => &v[part],
    })
}

/// 次のページの印（1 回の実行の中だけ）。鍵は、動かしているスレッドと引数
type Pages = Mutex<HashMap<(std::thread::ThreadId, Vec<String>), (u64, String)>>;

/// 定義から作った仮想データセット
#[derive(Debug)]
pub struct ApiVds {
    /// データセット名（例: yt.videos）
    pub name: String,
    pub def: ApiDef,
    pages: Pages,
}

impl ApiVds {
    pub fn new(name: &str, def: ApiDef) -> Self {
        ApiVds { name: name.to_string(), def, pages: Mutex::default() }
    }

    pub fn columns(&self) -> Vec<(String, DataType)> {
        let args = self.def.args.iter().map(|(name, _)| (name.clone(), DataType::Utf8));
        args.chain(self.def.columns.iter().map(|c| (c.name.clone(), c.ty.kind().canonical_type()))).collect()
    }

    /// 返事 1 つを行にして out に足し、次のページの印を返す
    fn rows(&self, args: &[Value], json: &Json, out: &mut Vec<Vec<Value>>) -> Option<String> {
        let list = self.def.rows.as_deref().map_or(json, |path| at(json, path));
        let row = |item: &Json| -> Vec<Value> { args.iter().cloned().chain(self.def.columns.iter().map(|c| c.ty.value(at(item, &c.path)))).collect() };
        match list {
            Json::Array(items) => out.extend(items.iter().map(row)),
            Json::Object(_) => out.push(row(list)),
            _ => {}
        }
        let (_, next) = self.def.page.as_ref()?;
        at(json, next).as_str().filter(|t| !t.is_empty()).map(str::to_string)
    }

    /// 断られたわけ（定義の errors = にあればその文。無ければ、状態の番号と理由の名前）
    fn explain(&self, status: u16, json: &Json) -> String {
        let reason = self.def.error.as_deref().and_then(|path| at(json, path).as_str()).unwrap_or("");
        match self.def.errors.iter().find(|(name, _)| name == reason) {
            Some((_, message)) => message.clone(),
            None => format!("相手が断りました（{status}{}{reason}）", if reason.is_empty() { "" } else { " " }),
        }
    }

    /// 増分 step（1 ページ）の行を out に足す。もう無ければ false。読めなければ、わけ（キーは入れない）
    pub fn generate(&self, args: &[Value], step: u64, out: &mut Vec<Vec<Value>>) -> std::result::Result<bool, String> {
        // 引数は文字列。NULL があれば、行は無い
        let mut texts = Vec::with_capacity(args.len());
        for v in args {
            match v {
                Value::Str(s) => texts.push(s.as_str().to_string()),
                _ => return Ok(false),
            }
        }
        let slot = (std::thread::current().id(), texts.clone());
        let token = match step {
            0 => {
                self.pages.lock().unwrap().remove(&slot);
                None
            }
            _ => match self.pages.lock().unwrap().remove(&slot) {
                Some((next, token)) if next == step => Some(token),
                _ => return Ok(false), // 前のページが最後だった（ページの無い定義は、いつもここ）
            },
        };
        let mut query: Vec<(String, String)> = self.def.params.clone();
        query.extend(self.def.args.iter().zip(texts).map(|((_, param), v)| (param.clone(), v)));
        if let (Some((param, _)), Some(token)) = (&self.def.page, token) {
            query.push((param.clone(), token));
        }
        let header = match &self.def.key {
            Some((name, header)) => Some((header.clone(), key_of(name)?)),
            None => None,
        };
        let (status, body) = fetch(&self.def.url, &query, header)?;
        let json: Json = serde_json::from_str(&body).map_err(|_| format!("返事を読めませんでした（{status}。JSON ではありません）"))?;
        if !(200..300).contains(&status) {
            return Err(self.explain(status, &json));
        }
        if let Some(next) = self.rows(args, &json, out) {
            self.pages.lock().unwrap().insert(slot, (step + 1, next));
        }
        Ok(true)
    }
}

/// 登録してあるキー（名前は KEYS のもの。定義を読むときに確かめてある）
pub(crate) fn key_of(name: &str) -> std::result::Result<String, String> {
    match name {
        "youtube" => youtube_key(),
        _ => Err(format!("キー「{name}」には、まだ対応していません")),
    }
}

/// 環境変数の名前（コマンドで動かすとき）
pub const YOUTUBE_KEY_ENV: &str = "YOUTUBE_API_KEY";

/// エディタが登録した YouTube のキー（無ければ None。そのときは環境変数を見る）
static YOUTUBE_KEY: Mutex<Option<String>> = Mutex::new(None);

/// エディタが、登録してあるキーを渡す（消したら None）
pub fn set_youtube_key(key: Option<String>) {
    *YOUTUBE_KEY.lock().unwrap() = key.filter(|k| !k.trim().is_empty());
}

fn youtube_key() -> Result<String, String> {
    if let Some(k) = YOUTUBE_KEY.lock().unwrap().clone() {
        return Ok(k);
    }
    std::env::var(YOUTUBE_KEY_ENV)
        .ok()
        .filter(|k| !k.trim().is_empty())
        .ok_or_else(|| format!("YouTube の API キーがありません（エディタの「ヘルプ → API キーの管理…」で登録するか、環境変数 {YOUTUBE_KEY_ENV} に入れてください）"))
}

/// 通信用の実行環境（行を作る所は同期の処理なので、ここに投げて、答えを待つ）
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().expect("通信用の実行環境"));
static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| client().build().expect("通信の部品"));
/// キーを付けるときの通信。転送（リダイレクト）の先へは行かない（キーを、決まった相手のほかへ送らないため）
static KEY_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| client().redirect(reqwest::redirect::Policy::none()).build().expect("通信の部品"));

/// 名乗り（User-Agent）の無い呼び方を断る API がある（GitHub など）ので、一般的な名前を付ける
fn client() -> reqwest::ClientBuilder {
    reqwest::Client::builder().timeout(std::time::Duration::from_secs(30)).user_agent("http-client/1.0")
}

/// url を、query と見出し（名前と値。API キー）を付けて GET で読み、状態の番号と本文を返す。
/// つながらなければ、わけを返す（URL も見出しの値も入れない）
pub(crate) fn fetch(url: &str, query: &[(String, String)], header: Option<(String, String)>) -> Result<(u16, String), String> {
    let client = if header.is_some() { &KEY_CLIENT } else { &CLIENT };
    let mut request = client.get(url).query(query);
    if let Some((name, value)) = header {
        request = request.header(name, value);
    }
    let (tx, rx) = std::sync::mpsc::channel();
    RUNTIME.spawn(async move {
        let answer = async {
            let response = request.send().await.map_err(|e| e.without_url().to_string())?;
            let status = response.status();
            let body = response.text().await.map_err(|e| e.without_url().to_string())?;
            Ok::<_, String>((status.as_u16(), body))
        }
        .await;
        let _ = tx.send(answer);
    });
    rx.recv().map_err(|_| "返事を待てませんでした".to_string())?.map_err(|e| format!("つながりませんでした（{e}）"))
}

/// 数。文字列で返す API もある（YouTube の再生数など）
fn int(v: &Json) -> Value {
    match v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())) {
        Some(n) => Value::Int(n),
        None => Value::Null,
    }
}

/// 日時（ISO 8601）を、この PC の時刻にする（sys.dir の modified と同じ扱い）
fn time(v: &Json) -> Value {
    let local = v.as_str().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).map(|t| t.with_timezone(&chrono::Local).naive_local().and_utc().timestamp_micros());
    match local {
        Some(micros) => Value::Timestamp(micros),
        None => Value::Null,
    }
}

/// 長さ（ISO 8601 の P#DT#H#M#S）を秒にする。読めなければ NULL
fn seconds(v: &Json) -> Value {
    let Some(s) = v.as_str().and_then(|s| s.strip_prefix('P')) else { return Value::Null };
    let (mut total, mut number, mut in_time) = (0i64, String::new(), false);
    for c in s.chars() {
        match c {
            '0'..='9' => number.push(c),
            'T' => in_time = true,
            _ => {
                let Ok(n) = number.parse::<i64>() else { return Value::Null };
                number.clear();
                total += n * match (c, in_time) {
                    ('W', false) => 604_800,
                    ('D', false) => 86_400,
                    ('H', true) => 3_600,
                    ('M', true) => 60,
                    ('S', true) => 1,
                    _ => return Value::Null,
                };
            }
        }
    }
    if number.is_empty() { Value::Int(total) } else { Value::Null }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vds_toml::parse_api_def;

    const VIDEOS: &str = r#"
type = "api"
url = "https://youtube.googleapis.com/youtube/v3/videos"
key = "youtube"
key_header = "X-goog-api-key"
args = [["video_id", "id"]]
params = { part = "snippet,contentDetails,statistics" }
rows = "items"
page = ["pageToken", "nextPageToken"]
columns = [
   ["title", "string", "snippet.title"],
   ["tags", "list", "snippet.tags"],
   ["duration", "seconds", "contentDetails.duration"],
   ["view_count", "int", "statistics.viewCount"],
   ["rate", "float", "rate"],
   ["made", "bool", "status.madeForKids"],
   ["published_at", "datetime", "snippet.publishedAt"],
]
error = "error.errors.0.reason"
[errors]
quotaExceeded = "1 日の上限に達しました"
"#;

    fn s(v: &str) -> Value {
        Value::Str(SmallStr::from(v))
    }

    #[test]
    fn 返事を行にする() {
        let vds = ApiVds::new("yt.videos", parse_api_def(VIDEOS).unwrap().unwrap());
        assert_eq!(vds.columns().iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["video_id", "title", "tags", "duration", "view_count", "rate", "made", "published_at"]);
        let json: Json = serde_json::from_str(
            r#"{"nextPageToken":"次","items":[
            {"snippet":{"title":"題","tags":["a","b"],"publishedAt":"2005-04-24T03:31:52Z"},"contentDetails":{"duration":"PT1M30S"},"statistics":{"viewCount":"12"},"rate":"1.5","status":{"madeForKids":false}},
            {"snippet":{"title":3}}]}"#,
        )
        .unwrap();
        let mut out = Vec::new();
        assert_eq!(vds.rows(&[s("v1")], &json, &mut out).as_deref(), Some("次"));
        assert_eq!(out.len(), 2);
        assert_eq!(out[0][..7], [s("v1"), s("題"), s("a,b"), Value::Int(90), Value::Int(12), Value::Float(1.5), Value::Bool(false)]);
        assert!(matches!(out[0][7], Value::Timestamp(_)));
        // 無い所は NULL。数は文字列にして読む
        assert_eq!(out[1], [s("v1"), s("3"), Value::Null, Value::Null, Value::Null, Value::Null, Value::Null, Value::Null]);
        // 並びでなく 1 つだけなら 1 行。行の場所に何も無ければ 0 行、印が無ければ続きは無い
        let mut out = Vec::new();
        assert_eq!(vds.rows(&[s("v1")], &serde_json::json!({"items": {"snippet": {"title": "一つ"}}}), &mut out), None);
        assert_eq!(out.len(), 1);
        assert_eq!(vds.rows(&[s("v1")], &serde_json::json!({"nextPageToken": ""}), &mut out), None);
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn 断られたわけ() {
        let vds = ApiVds::new("yt.videos", parse_api_def(VIDEOS).unwrap().unwrap());
        let json = serde_json::json!({"error": {"errors": [{"reason": "quotaExceeded"}]}});
        assert_eq!(vds.explain(403, &json), "1 日の上限に達しました");
        assert_eq!(vds.explain(404, &serde_json::json!({"error": {"errors": [{"reason": "videoNotFound"}]}})), "相手が断りました（404 videoNotFound）");
        assert_eq!(vds.explain(500, &serde_json::json!({})), "相手が断りました（500）");
    }

    #[test]
    fn 引数が_null_なら行は無い() {
        let vds = ApiVds::new("yt.videos", parse_api_def(VIDEOS).unwrap().unwrap());
        assert_eq!(vds.generate(&[Value::Null], 0, &mut Vec::new()), Ok(false));
        // 続きの印が無いのに、次の増分を頼まれたら、終わり
        assert_eq!(vds.generate(&[s("v1")], 1, &mut Vec::new()), Ok(false));
    }

    #[test]
    fn 長さを秒にする() {
        let sec = |t: &str| match seconds(&Json::from(t)) {
            Value::Int(n) => n,
            _ => -1,
        };
        assert_eq!([sec("PT15M51S"), sec("P1DT2H"), sec("P0D"), sec("PT5S"), sec("15M")], [951, 93600, 0, 5, -1]);
    }

    /// キーが無ければ、通信する前に、置き場所を知らせる
    #[test]
    fn キーが無いとき() {
        if std::env::var(YOUTUBE_KEY_ENV).is_ok() {
            return;
        }
        set_youtube_key(None);
        let e = youtube_key().unwrap_err();
        assert!(e.contains("API キーがありません") && e.contains(YOUTUBE_KEY_ENV), "{e}");
    }

    /// 見本（samples/youtube）の定義が、どれも読める
    #[test]
    fn 見本の定義が読める() {
        for (name, columns) in [("videos", 17), ("comments", 9), ("replies", 8)] {
            let text = std::fs::read_to_string(format!("{}/samples/youtube/{name}.ysgio", env!("CARGO_MANIFEST_DIR"))).unwrap();
            let vds = ApiVds::new(name, parse_api_def(&text).unwrap().unwrap());
            assert_eq!(vds.columns().len(), columns, "{name}");
        }
    }
}
