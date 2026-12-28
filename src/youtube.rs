//! YouTube Data API（v3）を読む、組み込みの仮想データセット（youtube.comments・youtube.videos）。
//!
//! - 読むだけ。公開の情報を、API キーだけで読む（ログインの要る情報は扱わない）。
//! - API キーは、エディタの「ヘルプ → API キーの管理…」で登録したもの（set_key で受け取る）か、環境変数 YOUTUBE_API_KEY。
//!   キーは見出し（X-goog-api-key）で送り、URL にもエラーの文にも入れない。
//! - 1 回の呼び出しで 1 ページ（コメントは 100 件まで）。行を作る側（sys_ds）が、rows= に届くまで順に呼ぶ。
//! - 呼び出し 1 回が、1 日の上限（既定は 10,000 単位）の 1 単位。

use std::sync::{LazyLock, Mutex};

use serde_json::Value as Json;

use crate::value::{SmallStr, Value};

const BASE: &str = "https://youtube.googleapis.com/youtube/v3";
/// 環境変数の名前（コマンドで動かすとき）
pub const KEY_ENV: &str = "YOUTUBE_API_KEY";

/// エディタが登録したキー（無ければ None。そのときは環境変数を見る）
static KEY: Mutex<Option<String>> = Mutex::new(None);

/// エディタが、登録してあるキーを渡す（消したら None）
pub fn set_key(key: Option<String>) {
    *KEY.lock().unwrap() = key.filter(|k| !k.trim().is_empty());
}

pub(crate) fn key() -> Result<String, String> {
    if let Some(k) = KEY.lock().unwrap().clone() {
        return Ok(k);
    }
    std::env::var(KEY_ENV)
        .ok()
        .filter(|k| !k.trim().is_empty())
        .ok_or_else(|| format!("YouTube の API キーがありません（エディタの「ヘルプ → API キーの管理…」で登録するか、環境変数 {KEY_ENV} に入れてください）"))
}

/// 通信用の実行環境（行を作る所は同期の処理なので、ここに投げて、答えを待つ）
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().expect("通信用の実行環境"));
static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| reqwest::Client::builder().timeout(std::time::Duration::from_secs(30)).build().expect("通信の部品"));

/// url を、query と見出し（名前と値。API キー）を付けて GET で読み、状態の番号と本文を返す（TOML で定義する API も使う。src/api.rs）。
/// つながらなければ、わけを返す（URL も見出しの値も入れない）
pub(crate) fn fetch(url: &str, query: &[(String, String)], header: Option<(String, String)>) -> Result<(u16, String), String> {
    let mut request = CLIENT.get(url).query(query);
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

/// path（commentThreads など）を、query を付けて読む。断られたら、わけを返す（キーは入れない）
fn get(path: &str, query: &[(&str, &str)]) -> Result<Json, String> {
    let key = key()?;
    let request = CLIENT.get(format!("{BASE}/{path}")).query(query).header("X-goog-api-key", key);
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
    let (status, body) = rx.recv().map_err(|_| "YouTube からの返事を待てませんでした".to_string())?.map_err(|e| format!("YouTube につながりませんでした（{e}）"))?;
    let json: Json = serde_json::from_str(&body).map_err(|_| format!("YouTube の返事を読めませんでした（{status}）"))?;
    if (200..300).contains(&status) {
        return Ok(json);
    }
    Err(explain(status, &json))
}

/// 断られたわけ。YouTube の返す理由の名前（error.errors[].reason）で分ける
fn explain(status: u16, json: &Json) -> String {
    let reason = json["error"]["errors"][0]["reason"].as_str().unwrap_or("");
    match reason {
        "commentsDisabled" => "この動画は、コメントを受け付けていません".into(),
        "videoNotFound" => "この動画は見つかりません（動画 ID を確かめてください）".into(),
        "commentNotFound" | "commentThreadNotFound" => "このコメントは見つかりません".into(),
        "quotaExceeded" | "dailyLimitExceeded" => "YouTube Data API の 1 日の上限に達しました（太平洋時間の 0 時に戻ります）".into(),
        "rateLimitExceeded" | "userRateLimitExceeded" => "短い間に呼びすぎました。少し待ってから動かしてください".into(),
        "keyInvalid" => "YouTube の API キーが正しくありません（登録し直してください）".into(),
        "badRequest" if json["error"]["message"].as_str().is_some_and(|m| m.contains("API key")) => "YouTube の API キーが正しくありません（登録し直してください）".into(),
        "forbidden" | "accessNotConfigured" => "YouTube が断りました（このキーで YouTube Data API v3 を使えるようにしてあるか、確かめてください）".into(),
        _ => format!("YouTube が断りました（{status} {reason}）"),
    }
}

fn text(v: &Json) -> Value {
    match v.as_str() {
        Some(s) => Value::Str(SmallStr::from(s)),
        None => Value::Null,
    }
}

/// 数。YouTube は、数を文字列で返すことがある（再生数など）
pub(crate) fn int(v: &Json) -> Value {
    match v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())) {
        Some(n) => Value::Int(n),
        None => Value::Null,
    }
}

/// 日時（ISO 8601）を、この PC の時刻にする（sys.dir の modified と同じ扱い）
pub(crate) fn time(v: &Json) -> Value {
    let local = v.as_str().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).map(|t| t.with_timezone(&chrono::Local).naive_local().and_utc().timestamp_micros());
    match local {
        Some(micros) => Value::Timestamp(micros),
        None => Value::Null,
    }
}

/// 長さ（ISO 8601 の P#DT#H#M#S）を秒にする。読めなければ NULL
pub(crate) fn seconds(v: &Json) -> Value {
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

/// 行の投稿日時（返信を古い順に並べるため）
fn posted(row: &Vec<Value>) -> i64 {
    match row[8] {
        Value::Timestamp(t) => t,
        _ => i64::MAX,
    }
}

/// コメント 1 件の行（列は sys_ds の YoutubeComments の並び。先頭は key= の動画 ID）。reply_count は、返信には無い
fn comment_row(video: &Value, comment: &Json, reply_count: Value) -> Vec<Value> {
    let s = &comment["snippet"];
    vec![
        video.clone(),
        text(&comment["id"]),
        text(&s["parentId"]),
        text(&s["textOriginal"]),
        text(&s["authorDisplayName"]),
        text(&s["authorChannelId"]["value"]),
        int(&s["likeCount"]),
        reply_count,
        time(&s["publishedAt"]),
        time(&s["updatedAt"]),
    ]
}

/// commentThreads の 1 ページを行にする。返すのは、行と、「返信を別に読む」最上位のコメントの ID（返事に入っている返信が全部でないもの）
fn thread_rows(video: &Value, page: &Json, out: &mut Vec<Vec<Value>>) -> Vec<(usize, String)> {
    let mut more = Vec::new();
    for item in page["items"].as_array().map(Vec::as_slice).unwrap_or(&[]) {
        let top = &item["snippet"]["topLevelComment"];
        let total = item["snippet"]["totalReplyCount"].as_i64().unwrap_or(0);
        out.push(comment_row(video, top, Value::Int(total)));
        let replies = item["replies"]["comments"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        if replies.len() as i64 >= total {
            // 返事に入っている返信で全部（古い順に並べ直す。返事は新しい順のことがある）
            let mut rows: Vec<Vec<Value>> = replies.iter().map(|r| comment_row(video, r, Value::Null)).collect();
            rows.sort_by_key(posted);
            out.extend(rows);
        } else if let Some(id) = top["id"].as_str() {
            // 返事には 5 件までしか入らない。残りは comments で読んで、この位置に入れる
            more.push((out.len(), id.to_string()));
        }
    }
    more
}

/// youtube.comments の 1 ページ: 動画 video の最上位のコメント（100 件まで）と、その返信の全部を out に足す。
/// token は前のページが返した「次のページの印」（最初は None）。返すのは、次のページの印（もう無ければ None）
pub fn comments_page(video: &str, token: Option<&str>, out: &mut Vec<Vec<Value>>) -> Result<Option<String>, String> {
    let mut query = vec![("part", "snippet,replies"), ("videoId", video), ("maxResults", "100"), ("order", "time"), ("textFormat", "plainText")];
    if let Some(t) = token {
        query.push(("pageToken", t));
    }
    let page = get("commentThreads", &query)?;
    let key = Value::Str(SmallStr::from(video));
    let start = out.len();
    let more = thread_rows(&key, &page, out);
    // 返信の多いコメントは、返信を別に読む（後ろから入れると、前の位置がずれない）
    for (at, parent) in more.into_iter().rev() {
        let mut rows = Vec::new();
        let mut next: Option<String> = None;
        loop {
            let mut query = vec![("part", "snippet"), ("parentId", parent.as_str()), ("maxResults", "100"), ("textFormat", "plainText")];
            if let Some(t) = &next {
                query.push(("pageToken", t));
            }
            let replies = get("comments", &query)?;
            rows.extend(replies["items"].as_array().map(Vec::as_slice).unwrap_or(&[]).iter().map(|r| comment_row(&key, r, Value::Null)));
            next = replies["nextPageToken"].as_str().map(str::to_string);
            if next.is_none() {
                break;
            }
        }
        rows.sort_by_key(posted);
        let at = start.max(at);
        out.splice(at..at, rows);
    }
    Ok(page["nextPageToken"].as_str().map(str::to_string))
}

/// 動画 1 本の行（列は sys_ds の YoutubeVideos の並び。先頭は key= の動画 ID）
fn video_row(key: &Value, v: &Json) -> Vec<Value> {
    let (s, c, n, l) = (&v["snippet"], &v["contentDetails"], &v["statistics"], &v["liveStreamingDetails"]);
    let tags = s["tags"].as_array().map(|t| t.iter().filter_map(Json::as_str).collect::<Vec<_>>().join(","));
    vec![
        key.clone(),
        text(&s["title"]),
        text(&s["description"]),
        text(&s["channelId"]),
        text(&s["channelTitle"]),
        time(&s["publishedAt"]),
        text(&s["categoryId"]),
        tags.map_or(Value::Null, |t| Value::Str(SmallStr::from(t.as_str()))),
        seconds(&c["duration"]),
        text(&s["liveBroadcastContent"]),
        int(&n["viewCount"]),
        int(&n["likeCount"]),
        int(&n["commentCount"]),
        text(&v["status"]["privacyStatus"]),
        time(&l["actualStartTime"]),
        time(&l["actualEndTime"]),
        text(&l["activeLiveChatId"]),
    ]
}

/// youtube.videos: 動画 video の情報を 1 行、out に足す。見つからなければ（消された・非公開）、わけを返す
pub fn video(video: &str, out: &mut Vec<Vec<Value>>) -> Result<(), String> {
    let page = get("videos", &[("part", "snippet,contentDetails,statistics,liveStreamingDetails,status"), ("id", video)])?;
    match page["items"].as_array().and_then(|items| items.first()) {
        Some(v) => {
            out.push(video_row(&Value::Str(SmallStr::from(video)), v));
            Ok(())
        }
        None => Err("この動画は見つかりません（消されたか、公開されていません。動画 ID を確かめてください）".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &Value) -> String {
        match v {
            Value::Str(s) => s.as_str().to_string(),
            Value::Int(n) => n.to_string(),
            Value::Null => "NULL".into(),
            other => format!("{other:?}"),
        }
    }

    /// 公式の説明（commentThreads・comments のリソース）の形の返事を、行にする
    #[test]
    fn コメントの返事を行にする() {
        let comment = |id: &str, parent: Option<&str>, at: &str| {
            let mut c = serde_json::json!({"kind": "youtube#comment", "id": id, "snippet": {
                "textDisplay": "表示用", "textOriginal": format!("本文 {id}"), "authorDisplayName": "@名前",
                "authorChannelId": {"value": "UCxxx"}, "likeCount": 3, "publishedAt": at, "updatedAt": at}});
            if let Some(p) = parent {
                c["snippet"]["parentId"] = p.into();
            }
            c
        };
        let page = serde_json::json!({"nextPageToken": "次", "items": [
            {"id": "A", "snippet": {"videoId": "V", "totalReplyCount": 2, "topLevelComment": comment("A", None, "2026-01-02T03:04:05Z")},
             "replies": {"comments": [comment("A.2", Some("A"), "2026-01-04T00:00:00Z"), comment("A.1", Some("A"), "2026-01-03T00:00:00Z")]}},
            {"id": "B", "snippet": {"videoId": "V", "totalReplyCount": 0, "topLevelComment": comment("B", None, "2026-01-01T00:00:00Z")}},
            {"id": "C", "snippet": {"videoId": "V", "totalReplyCount": 9, "topLevelComment": comment("C", None, "2026-01-01T00:00:00Z")},
             "replies": {"comments": [comment("C.9", Some("C"), "2026-01-09T00:00:00Z")]}},
        ]});
        let mut out = Vec::new();
        let more = thread_rows(&Value::Str(SmallStr::from("V")), &page, &mut out);
        // 返信は、親のすぐ後ろに、古い順。返信が全部入っていない C は、別に読む（位置は C のすぐ後ろ）
        let ids: Vec<String> = out.iter().map(|r| s(&r[1])).collect();
        assert_eq!(ids, ["A", "A.1", "A.2", "B", "C"]);
        assert_eq!(more, [(5, "C".to_string())]);
        let row: Vec<String> = out[1].iter().take(8).map(s).collect();
        assert_eq!(row, ["V", "A.1", "A", "本文 A.1", "@名前", "UCxxx", "3", "NULL"]);
        assert_eq!((s(&out[0][2]), s(&out[0][7])), ("NULL".to_string(), "2".to_string()));
        assert!(matches!(out[0][8], Value::Timestamp(_)));
    }

    /// 公式の説明（videos のリソース）の形の返事を、行にする。数は文字列で来る
    #[test]
    fn 動画の返事を行にする() {
        let v = serde_json::json!({"id": "V", "snippet": {"title": "題", "description": "説明", "channelId": "UC1", "channelTitle": "チャンネル",
            "publishedAt": "2026-05-01T12:00:00Z", "categoryId": "22", "tags": ["a", "b"], "liveBroadcastContent": "none"},
            "contentDetails": {"duration": "PT1H2M3S"}, "statistics": {"viewCount": "12345", "likeCount": "67", "commentCount": "8"},
            "status": {"privacyStatus": "public"}});
        let row = video_row(&Value::Str(SmallStr::from("V")), &v);
        let shown: Vec<String> = row.iter().map(s).collect();
        assert_eq!(&shown[..5], ["V", "題", "説明", "UC1", "チャンネル"]);
        assert_eq!(&shown[6..14], ["22", "a,b", "3723", "none", "12345", "67", "8", "public"]);
        assert_eq!(&shown[14..], ["NULL", "NULL", "NULL"]);
        assert_eq!(row.len(), crate::sys_ds::SysDs::YoutubeVideos.columns().len());
        assert_eq!(comment_row(&Value::Null, &Json::Null, Value::Null).len(), crate::sys_ds::SysDs::YoutubeComments.columns().len());
    }

    #[test]
    fn 長さを秒にする() {
        let sec = |t: &str| s(&seconds(&Json::from(t)));
        assert_eq!([sec("PT15M51S"), sec("P1DT2H"), sec("P0D"), sec("PT5S"), sec("15M")], ["951", "93600", "0", "5", "NULL"]);
    }

    /// 断られたわけに、キーを入れない。理由の名前で分ける
    #[test]
    fn 断られたわけ() {
        let e = |status, reason: &str| explain(status, &serde_json::json!({"error": {"code": status, "message": "x", "errors": [{"reason": reason}]}}));
        assert!(e(403, "commentsDisabled").contains("コメントを受け付けていません"));
        assert!(e(403, "quotaExceeded").contains("1 日の上限"));
        assert_eq!(e(500, "backendError"), "YouTube が断りました（500 backendError）");
    }

    /// キーが無ければ、通信する前に、置き場所を知らせる
    #[test]
    fn キーが無いとき() {
        if std::env::var(KEY_ENV).is_ok() {
            return;
        }
        set_key(None);
        let e = video("x", &mut Vec::new()).unwrap_err();
        assert!(e.contains("API キーがありません") && e.contains(KEY_ENV), "{e}");
    }
}
