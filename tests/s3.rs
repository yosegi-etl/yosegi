//! S3 への書き出し（OUTPUT・行を足すステップ）を、その場で動かす小さな S3 もどきのサーバーで通しで確かめるテスト。
//! 本物の S3 ではないので、確かめられるのは「送る要求の形」と「できあがるオブジェクトの中身」まで
//! （署名が正しいか・本物の S3 の細かい決まりは、本物のバケットで確かめる）。
//!
//! サーバーは S3 の決まりのうち、次を守る:
//! - 部品に分けた上げ方（始める・部品を送る・今あるオブジェクトを部品にする・完了する・取りやめる）
//! - 完了するまで、前のオブジェクトが見える
//! - 最後以外の部品が 5 MiB より小さければ、完了を断る（EntityTooSmall）

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use etl_engine::exec::{run_script, RunOptions, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse_script;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct Bucket {
    /// キー → 中身
    objects: BTreeMap<String, Vec<u8>>,
    /// 上げている途中のもの: 番号 → (キー, 部品番号 → 中身)
    uploads: HashMap<String, (String, BTreeMap<u32, Vec<u8>>)>,
    next_id: u32,
    /// 受けた要求の記録（「PUT copy 0-99」など）
    log: Vec<String>,
}

type Shared = Arc<Mutex<Bucket>>;

fn decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0);
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn etag(data: &[u8]) -> String {
    // 中身から決まる値なら何でもよい
    let sum = data.iter().fold(data.len() as u64, |a, b| a.wrapping_mul(1099511628211).wrapping_add(*b as u64));
    format!("\"{sum:016x}\"")
}

const MODIFIED: &str = "Thu, 24 Dec 2026 00:00:00 GMT";

/// 要求1つに答える: (状態, 見出し, 中身)
fn answer(shared: &Shared, method: &str, target: &str, headers: &HashMap<String, String>, body: Vec<u8>) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let query: HashMap<String, String> = query.split('&').filter(|p| !p.is_empty()).map(|p| p.split_once('=').unwrap_or((p, ""))).map(|(k, v)| (k.to_string(), decode(v))).collect();
    let path = decode(path);
    let key = path.trim_start_matches('/').split_once('/').map(|(_, k)| k.to_string()).unwrap_or_default();
    let mut b = shared.lock().unwrap();
    let xml = |status: u16, text: String| (status, vec![("content-type".to_string(), "application/xml".to_string())], text.into_bytes());
    let error = |status: u16, code: &str| xml(status, format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>"));
    match method {
        // 一覧（delimiter=/ があれば、フォルダの直下だけ。下のフォルダは CommonPrefixes で返す。無ければ、下の全部）
        "GET" if query.contains_key("list-type") => {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let direct = query.contains_key("delimiter");
            let mut folders: Vec<String> = Vec::new();
            for k in b.objects.keys().filter(|k| direct && k.starts_with(&prefix)) {
                if let Some((folder, _)) = k[prefix.len()..].split_once('/') {
                    let folder = format!("<CommonPrefixes><Prefix>{prefix}{folder}/</Prefix></CommonPrefixes>");
                    if !folders.contains(&folder) {
                        folders.push(folder);
                    }
                }
            }
            let folders = folders.concat();
            let items: String = b
                .objects
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix) && !(direct && k[prefix.len()..].contains('/')))
                .map(|(k, v)| format!("<Contents><Key>{k}</Key><LastModified>2026-12-24T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>{}</Size></Contents>", etag(v).replace('"', "&quot;"), v.len()))
                .collect();
            xml(200, format!("<ListBucketResult><Name>b</Name><Prefix>{prefix}</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{items}{folders}</ListBucketResult>"))
        }
        "GET" | "HEAD" => {
            let Some(data) = b.objects.get(&key) else { return error(404, "NoSuchKey") };
            let mut out = vec![("etag".to_string(), etag(data)), ("last-modified".to_string(), MODIFIED.to_string()), ("accept-ranges".to_string(), "bytes".to_string())];
            let len = data.len();
            let range = headers.get("range").and_then(|r| r.strip_prefix("bytes=")).map(|r| match r.split_once('-') {
                Some(("", n)) => (len - n.parse::<usize>().unwrap().min(len), len),
                Some((a, "")) => (a.parse().unwrap(), len),
                Some((a, z)) => (a.parse().unwrap(), (z.parse::<usize>().unwrap() + 1).min(len)),
                None => (0, len),
            });
            let (status, slice) = match range {
                Some((from, to)) => {
                    out.push(("content-range".to_string(), format!("bytes {from}-{}/{len}", to - 1)));
                    (206, data[from..to].to_vec())
                }
                None => (200, data.clone()),
            };
            if method == "HEAD" {
                out.push(("content-length".to_string(), len.to_string()));
                return (200, out, Vec::new());
            }
            (status, out, slice)
        }
        // まとめて消す（中身の <Key>…</Key> を消す）
        "POST" if query.contains_key("delete") => {
            let text = String::from_utf8_lossy(&body).into_owned();
            let mut done = String::new();
            for part in text.split("<Key>").skip(1) {
                let key = part.split("</Key>").next().unwrap_or_default().replace("&amp;", "&");
                b.objects.remove(&key);
                b.log.push("DELETE object".into());
                done += &format!("<Deleted><Key>{key}</Key></Deleted>");
            }
            xml(200, format!("<DeleteResult>{done}</DeleteResult>"))
        }
        // 部品に分けた上げ方を始める
        "POST" if query.contains_key("uploads") => {
            b.next_id += 1;
            let id = format!("up/{}+x", b.next_id); // 記号を含む番号（URL に正しく書けているかも確かめる）
            b.uploads.insert(id.clone(), (key.clone(), BTreeMap::new()));
            b.log.push("POST uploads".into());
            xml(200, format!("<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>{key}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"))
        }
        // 完了する
        "POST" if query.contains_key("uploadId") => {
            let Some((key, parts)) = b.uploads.remove(&query["uploadId"]) else { return error(404, "NoSuchUpload") };
            let listed = String::from_utf8_lossy(&body).matches("<PartNumber>").count();
            if listed != parts.len() {
                return error(400, "InvalidPart");
            }
            let last = parts.len();
            if parts.iter().any(|(n, data)| (*n as usize) < last && data.len() < 5 * 1024 * 1024) {
                return error(400, "EntityTooSmall");
            }
            let all: Vec<u8> = parts.into_values().flatten().collect();
            let tag = etag(&all);
            b.log.push(format!("POST complete {last} parts"));
            b.objects.insert(key.clone(), all);
            xml(200, format!("<CompleteMultipartUploadResult><Key>{key}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>", tag.replace('"', "&quot;")))
        }
        // 部品を送る・今あるオブジェクトを部品にする
        "PUT" if query.contains_key("uploadId") => {
            let number: u32 = query["partNumber"].parse().unwrap();
            let data = match headers.get("x-amz-copy-source") {
                Some(source) => {
                    let source = decode(source);
                    let source_key = source.trim_start_matches('/').split_once('/').map(|(_, k)| k.to_string()).unwrap_or_default();
                    let Some(all) = b.objects.get(&source_key) else { return error(404, "NoSuchKey") };
                    if headers.get("x-amz-copy-source-if-match").is_some_and(|t| *t != etag(all)) {
                        return error(412, "PreconditionFailed");
                    }
                    let range = headers["x-amz-copy-source-range"].strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                    let (from, to): (usize, usize) = (range.0.parse().unwrap(), range.1.parse().unwrap());
                    let data = all[from..=to].to_vec();
                    b.log.push(format!("PUT copy {from}-{to}"));
                    data
                }
                None => {
                    b.log.push(format!("PUT part {}", body.len()));
                    body
                }
            };
            let tag = etag(&data);
            let copied = headers.contains_key("x-amz-copy-source");
            let Some((_, parts)) = b.uploads.get_mut(&query["uploadId"]) else { return error(404, "NoSuchUpload") };
            parts.insert(number, data);
            if copied {
                xml(200, format!("<CopyPartResult><ETag>{}</ETag><LastModified>2026-12-24T00:00:00.000Z</LastModified></CopyPartResult>", tag.replace('"', "&quot;")))
            } else {
                (200, vec![("etag".to_string(), tag)], Vec::new())
            }
        }
        "PUT" => {
            let tag = etag(&body);
            b.log.push(format!("PUT object {}", body.len()));
            b.objects.insert(key, body);
            (200, vec![("etag".to_string(), tag)], Vec::new())
        }
        "DELETE" if query.contains_key("uploadId") => {
            b.uploads.remove(&query["uploadId"]);
            b.log.push("DELETE upload".into());
            (204, Vec::new(), Vec::new())
        }
        // オブジェクトを消す
        "DELETE" => {
            b.objects.remove(&key);
            b.log.push("DELETE object".into());
            (204, Vec::new(), Vec::new())
        }
        _ => error(400, "NotImplemented"),
    }
}

/// 接続1つ: 要求を読んで答える、を繰り返す
async fn serve(mut socket: tokio::net::TcpStream, shared: Shared) {
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let head_end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let mut chunk = [0u8; 65536];
            match socket.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let mut lines = head.split("\r\n");
        let mut first = lines.next().unwrap_or("").split(' ');
        let (method, target) = (first.next().unwrap_or("").to_string(), first.next().unwrap_or("").to_string());
        let headers: HashMap<String, String> = lines.filter_map(|l| l.split_once(':')).map(|(k, v)| (k.trim().to_lowercase(), v.trim().to_string())).collect();
        let length: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
        while buf.len() < head_end + length {
            let mut chunk = vec![0u8; 1 << 20];
            match socket.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        }
        let body = buf[head_end..head_end + length].to_vec();
        buf.drain(..head_end + length);
        if std::env::var_os("S3_TEST_LOG").is_some() {
            eprintln!("{method} {target} range={:?} len={length}", headers.get("range"));
        }
        let (status, mut out_headers, out_body) = answer(&shared, &method, &target, &headers, body);
        if !out_headers.iter().any(|(k, _)| k == "content-length") {
            out_headers.push(("content-length".to_string(), out_body.len().to_string()));
        }
        let mut reply = format!("HTTP/1.1 {status} X\r\n");
        for (k, v) in &out_headers {
            reply += &format!("{k}: {v}\r\n");
        }
        reply += "\r\n";
        if socket.write_all(reply.as_bytes()).await.is_err() || socket.write_all(&out_body).await.is_err() {
            return;
        }
    }
}

/// サーバーを始める。返すのは、接続先（http://127.0.0.1:番号）と、バケットの中身
async fn start() -> (String, Shared) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let shared: Shared = Arc::default();
    let for_server = shared.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, for_server.clone()));
        }
    });
    (endpoint, shared)
}

/// 認証の情報（もどきのサーバーは確かめない）を、1 回だけ置く
fn set_keys() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| unsafe {
        std::env::set_var("AWS_ACCESS_KEY_ID", "test");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
    });
}

/// フォルダ dir の下のファイル（dir から見た場所。/ 区切り）
fn files_under(dir: &str) -> Vec<String> {
    let root = std::path::PathBuf::from(dir);
    let (mut out, mut stack) = (Vec::new(), vec![root.clone()]);
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            if e.path().is_dir() {
                stack.push(e.path());
            } else {
                out.push(e.path().strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out.sort();
    out
}

/// S3 にある、HIVE 形式の Parquet（HIVE・HIVE_A・HIVE_W の場所が s3://…）
#[tokio::test(flavor = "multi_thread")]
async fn s3_の_hive() {
    set_keys();
    let (endpoint, shared) = start().await;
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/手元の置き場")).unwrap();
    let run_src = |mark: &str, body: &str| {
        let src = format!("LIB_W 手元 '{dir}'; CSV_W 字 '{dir}'; HIVE_W 手元の庫 '{dir}/手元の置き場';\nHIVE{mark} 遠く 's3://b/置き場' endpoint='{endpoint}';\n{body}");
        async move {
            let mut stats = Vec::new();
            run_script(&parse_script(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                }
            })
            .await
            .map(|_| stats)
            .map_err(|e| e.to_string())
        }
    };
    // 見出しの後ろの行は、並べ直す（読む順は、ファイルの順で変わるため）
    let read = |name: &str| {
        let text = std::fs::read_to_string(format!("{dir}/{name}")).unwrap();
        let mut lines: Vec<&str> = text.lines().collect();
        lines[1..].sort();
        lines.join(" ")
    };
    let keys = || shared.lock().unwrap().objects.keys().cloned().collect::<Vec<_>>();
    // 番号 1〜rows。年は 2026・2027、地域は 東京・osaka
    let step = |rows: usize, stmt: &str| format!("STREAM sys.for keep=(i -> 番号) rows={rows};\n   年 = 2026 + mod(番号, 2);\n   地域 = '東京';\n   IF mod(番号, 3) = 0 THEN 地域 = 'osaka';\n   {stmt}\nRUN;");
    let check = |from: &str| format!("STREAM {from} keep=(番号 年 地域);\n   OUTPUT 字.確認;\nRUN;");

    // 手元で分けて書いたものを、そのままの形で S3 に置く（ほかの道具が S3 に書いたフォルダの代わり）
    run_src("", &step(6, "OUTPUT 手元の庫.売上 partition=(年 地域);")).await.unwrap();
    for file in files_under(&format!("{dir}/手元の置き場")) {
        let data = std::fs::read(format!("{dir}/手元の置き場/{file}")).unwrap();
        shared.lock().unwrap().objects.insert(format!("置き場/{file}"), data);
    }
    shared.lock().unwrap().objects.insert("置き場/売上/_SUCCESS".into(), Vec::new());
    assert_eq!(keys().len(), 5, "{:?}", keys());

    // 読む: 分けた列が、キーの名前から戻る
    run_src("", &check("遠く.売上")).await.unwrap();
    assert_eq!(read("確認.csv"), "番号,年,地域 1,2027,東京 2,2026,東京 3,2027,osaka 4,2026,東京 5,2027,東京 6,2026,osaka");
    // 分けた列で絞る（先頭の列の =、日本語の値）
    for (cond, want) in [("年 = '2027'", "1,2027,東京 3,2027,osaka 5,2027,東京"), ("年 = '2026' and 地域 = '東京'", "2,2026,東京 4,2026,東京"), ("地域 = 'osaka'", "3,2027,osaka 6,2026,osaka")] {
        run_src("", &check(&format!("遠く.売上 where=({cond})"))).await.unwrap();
        assert_eq!(read("確認.csv"), format!("番号,年,地域 {want}"), "{cond}");
    }
    // 無いデータセット
    let err = run_src("", &check("遠く.無い")).await.unwrap_err();
    assert!(err.contains("データセット「遠く.無い」が見つかりません（探した場所: s3://b/置き場/無い/）"), "{err}");
    // sys.ds にも出る
    run_src("", "STREAM sys.ds where=(library = '遠く') keep=dataset;\n   OUTPUT 字.確認;\nRUN;").await.unwrap();
    assert_eq!(read("確認.csv"), "dataset 遠く.売上");

    // ---- 書く ----
    let take_log = || std::mem::take(&mut shared.lock().unwrap().log);
    // 読むだけのライブラリには、書けない。HIVE_A は、置き換えられない
    const ADD: &str = "APPEND 遠く.売上;\n   番号 = 7;\n   年 = '2027';\n   地域 = '東京';\n   INSERT;\nRUN;";
    let err = run_src("", ADD).await.unwrap_err();
    assert!(err.contains("ライブラリ「遠く」は読むだけのライブラリです。行を足すには、HIVE_A 遠く"), "{err}");
    let err = run_src("_A", &step(1, "OUTPUT 遠く.売上;")).await.unwrap_err();
    assert!(err.contains("行を足すことだけができます（HIVE_A）"), "{err}");
    let before = keys();
    take_log();
    // 足す: 今あるキーの分け方で、新しいオブジェクトを上げるだけ。次のステップで読める
    let stats = run_src("_A", &format!("{ADD}\n{}", check("遠く.売上 where=(年 = '2027')"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 遠く.売上: 1 行を足しました（HIVE 形式の Parquet。フォルダ 1 個にファイルを足しました）") && s.ends_with("→ s3://b/置き場/売上")), "{stats:?}");
    assert_eq!(read("確認.csv"), "番号,年,地域 1,2027,東京 3,2027,osaka 5,2027,東京 7,2027,東京");
    let after = keys();
    assert!(before.iter().all(|k| after.contains(k)), "{after:?}");
    let added: Vec<&String> = after.iter().filter(|k| !before.contains(k)).collect();
    assert_eq!(added.len(), 1, "{added:?}");
    assert!(added[0].starts_with("置き場/売上/年=2027/地域=東京/part-"), "{added:?}");
    assert!(!take_log().iter().any(|l| l.starts_with("DELETE")));
    // 分け方を変えては、書けない。読んでいるデータセットには、足せない
    let err = run_src("_W", &step(1, "OUTPUT 遠く.売上 partition=(年);")).await.unwrap_err();
    assert!(err.contains("partition=(年) が、今あるフォルダの分け方と違います（今あるフォルダは、年 地域 で分けてあります"), "{err}");
    let err = run_src("_A", "APPEND 遠く.売上;\n   FOREACH 遠く.売上 keep=(番号 年 地域);\n      INSERT;\n   END;\nRUN;").await.unwrap_err();
    assert!(err.contains("このステップが読んでいるデータセットには、行を足せません"), "{err}");
    // 初めて書くデータセット: partition= が要る
    let err = run_src("_W", &step(2, "OUTPUT 遠く.新規;")).await.unwrap_err();
    assert!(err.contains("データセット「遠く.新規」のフォルダが、まだありません。初めて書くときは、フォルダを分ける列を partition= に書きます"), "{err}");
    run_src("_W", &format!("{}\n{}", step(2, "OUTPUT 遠く.新規 partition=(地域);"), check("遠く.新規"))).await.unwrap();
    assert_eq!(read("確認.csv"), "番号,年,地域 1,2027,東京 2,2026,東京");
    assert_eq!(keys().iter().filter(|k| k.starts_with("置き場/新規/地域=東京/part-")).count(), 1, "{:?}", keys());
    // 置き換える: 新しいものを上げてから、前の .parquet を全部消す（DuckDB の data_0.parquet も。_SUCCESS とメモは残す）
    {
        let mut s = shared.lock().unwrap();
        let data = s.objects[added[0]].clone();
        s.objects.insert("置き場/売上/年=2027/地域=東京/data_0.parquet".into(), data);
        s.objects.insert("置き場/売上/年=2027/地域=東京/メモ.txt".into(), b"memo".to_vec());
    }
    take_log();
    let stats = run_src("_W", &format!("{}\n{}", step(2, "OUTPUT 遠く.売上;"), check("遠く.売上"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT 遠く.売上: 2 行書き込み（HIVE 形式の Parquet。フォルダ 2 個") && s.ends_with("→ s3://b/置き場/売上")), "{stats:?}");
    assert_eq!(read("確認.csv"), "番号,年,地域 1,2027,東京 2,2026,東京");
    let left: Vec<String> = keys().into_iter().filter(|k| k.starts_with("置き場/売上/")).collect();
    assert_eq!(left.len(), 4, "{left:?}");
    assert!(left.contains(&"置き場/売上/年=2027/地域=東京/メモ.txt".to_string()), "{left:?}");
    assert!(left.contains(&"置き場/売上/_SUCCESS".to_string()), "{left:?}");
    // 上げ終えてから消している
    let log = take_log();
    let first_delete = log.iter().position(|l| l == "DELETE object").unwrap();
    assert!(!log[first_delete..].iter().any(|l| l.starts_with("PUT") || l.starts_with("POST")), "{log:?}");
    assert_eq!(log.iter().filter(|l| *l == "DELETE object").count(), 6, "{log:?}");

    // ---- 行を足すステップ（APPEND データセット; … INSERT; … RUN;。リファレンス 15章・17.9）----
    // PDV は、ファイルの列（番号）の後ろに、分ける列（年 地域）。分ける列は、文字列（フォルダの名前に書く文字そのもの）
    // 手元の HIVE: 今あるフォルダと、新しいフォルダに足す。分ける列が NULL の行は、NULL のフォルダに入る
    let stats = run_src("", &format!("APPEND 手元の庫.売上;\n   番号 = 10;\n   年 = '2027';\n   地域 = '福岡';\n   INSERT;\n   番号 = 11;\n   地域 = null;\n   INSERT;\nRUN;\n{}", check("手元の庫.売上 where=(番号 >= 10)"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 手元の庫.売上: 2 行を足しました（HIVE 形式の Parquet。フォルダ 2 個にファイルを足しました）")), "{stats:?}");
    assert!(!stats.iter().any(|s| s.contains("版")), "{stats:?}");
    assert_eq!(read("確認.csv"), "番号,年,地域 10,2027,福岡 11,2027,");
    let local = files_under(&format!("{dir}/手元の置き場"));
    assert!(local.iter().any(|f| f.starts_with("売上/年=2027/地域=福岡/part-")) && local.iter().any(|f| f.starts_with("売上/年=2027/地域=__HIVE_DEFAULT_PARTITION__/part-")), "{local:?}");
    // 分ける列に、文字列でない値は入れられない。まだ無いデータセットには足せない
    run_src("", "APPEND 手元の庫.売上;\n   番号 = 12;\n   年 = 2027;\n   INSERT;\nRUN;").await.unwrap_err();
    let err = run_src("", "APPEND 手元の庫.無い;\n   番号 = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("データセットが、まだありません"), "{err}");
    // S3 の HIVE: 新しいオブジェクトを上げるだけ
    let before = keys();
    let stats = run_src("_A", &format!("APPEND 遠く.売上;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      番号 = n + 20;\n      年 = '2026';\n      地域 = '東京';\n      INSERT;\n   END;\nRUN;\n{}", check("遠く.売上"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 遠く.売上: 2 行を足しました（HIVE 形式の Parquet。フォルダ 1 個にファイルを足しました）") && s.ends_with("→ s3://b/置き場/売上")), "{stats:?}");
    assert_eq!(read("確認.csv"), "番号,年,地域 1,2027,東京 2,2026,東京 21,2026,東京 22,2026,東京");
    let after = keys();
    assert!(before.iter().all(|k| after.contains(k)), "{after:?}");
    let added: Vec<&String> = after.iter().filter(|k| !before.contains(k)).collect();
    assert!(added.len() == 1 && added[0].starts_with("置き場/売上/年=2026/地域=東京/part-"), "{added:?}");
    let err = run_src("_A", "APPEND 遠く.無い2;\n   番号 = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("データセットが、まだありません（探した場所: s3://b/置き場/無い2/）"), "{err}");
    let err = run_src("", "APPEND 遠く.売上;\n   番号 = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("HIVE_A 遠く"), "{err}");

    // 手元の work に、上げるためのフォルダが残っていない
    assert!(files_under(&dir).iter().all(|f| !f.contains("_s3hive_")), "{:?}", files_under(&dir));
}

#[tokio::test(flavor = "multi_thread")]
async fn s3_に書き出す_足す() {
    set_keys();
    let (endpoint, shared) = start().await;
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let run_src = |mark: &str, body: &str| {
        let src = format!("LIB_W 手元 '{dir}'; CSV_W 字 '{dir}';\nLIB{mark} 遠く 's3://b/置き場' endpoint='{endpoint}';\n{body}");
        async move {
            let mut stats = Vec::new();
            run_script(&parse_script(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                }
            })
            .await
            .map(|_| stats)
            .map_err(|e| e.to_string())
        }
    };
    let read = |name: &str| std::fs::read_to_string(format!("{dir}/{name}")).unwrap().replace("\r\n", " ");
    let take_log = || std::mem::take(&mut shared.lock().unwrap().log);
    let step = |rows: usize, stmt: &str| format!("STREAM sys.for keep=i rows={rows};\n   {stmt}\nRUN;");
    let check = "STREAM 遠く.小;\n   OUTPUT 字.確認;\nRUN;";

    // 印が無ければ、書けない
    let err = run_src("", &step(1, "OUTPUT 遠く.小;")).await.unwrap_err();
    assert!(err.contains("ライブラリ「遠く」は読むだけのライブラリです"), "{err}");
    assert!(shared.lock().unwrap().objects.is_empty());

    // OUTPUT: 手元に書いてから上げる。次のステップで読める
    let stats = run_src("_W", &format!("{}\n{check}", step(3, "OUTPUT 遠く.小;"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT 遠く.小: 3 行書き込み") && s.ends_with("→ s3://b/置き場/小.parquet")), "{stats:?}");
    assert_eq!(read("確認.csv"), "i 1 2 3 ");
    assert!(shared.lock().unwrap().objects.contains_key("置き場/小.parquet"));
    take_log();

    // 行を足す（小さいオブジェクト）: 降ろして、足す分とまとめて送り直す。LIB_A でも足せる
    let add = |rows: usize, stmt: &str| format!("APPEND 遠く.小;\n   FOREACH sys.for keep=i rows={rows};\n      {stmt}\n   END;\nRUN;");
    let stats = run_src("_A", &format!("{}\n{check}", add(2, "INSERT;"))).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 遠く.小: 2 行を足しました") && s.ends_with("→ s3://b/置き場/小.parquet")), "{stats:?}");
    assert_eq!(read("確認.csv"), "i 1 2 3 1 2 ");
    assert!(!take_log().iter().any(|l| l.starts_with("PUT copy")));
    // append の印では、置き換えられない
    let err = run_src("_A", &step(1, "OUTPUT 遠く.小;")).await.unwrap_err();
    assert!(err.contains("行を足すことだけができます"), "{err}");
    // まだ無いオブジェクトには、足せない（作らない）。0 行なら触れない（どちらも、オブジェクトはそのまま）
    let err = run_src("_A", "APPEND 遠く.新;\n   i = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("データセットが、まだありません"), "{err}");
    assert!(!shared.lock().unwrap().objects.contains_key("置き場/新.parquet"));
    let before = shared.lock().unwrap().objects["置き場/小.parquet"].clone();
    take_log();
    run_src("_W", &add(2, "IF i > 9 THEN INSERT;")).await.unwrap();
    assert_eq!(shared.lock().unwrap().objects["置き場/小.parquet"], before);
    assert!(!take_log().iter().any(|l| l.starts_with("PUT") || l.starts_with("POST")));
    // 読んでいるデータセットには足せない。LIVE; には、まだ使えない
    let err = run_src("_W", "APPEND 遠く.小;\n   FOREACH 遠く.小 keep=i;\n      INSERT;\n   END;\nRUN;").await.unwrap_err();
    assert!(err.contains("このステップが読んでいるデータセットには、行を足せません"), "{err}");
    run_src("", &step(1, "OUTPUT 手元.元1;")).await.unwrap();
    let err = run_src("_W", "BIND ds 対象 = (元1);\nSTREAM 手元.@対象;\n   OUTPUT 遠く.x;\nLIVE;").await.unwrap_err();
    assert!(err.contains("LIVE; の出力先に、S3 のライブラリは、まだ使えません"), "{err}");

    // 大きいオブジェクト（5 MiB より大きい）: 今あるものを S3 の中でそのまま部品にして、足す分だけを送る
    let big = "STREAM sys.for keep=i rows=1500000;\n   k = mod(i, 7);\n   x = mod(i * 7919, 1000003);\n   y = mod(i * 104729, 999983);\n   OUTPUT 遠く.大;\nRUN;";
    run_src("_W", big).await.unwrap();
    let old = shared.lock().unwrap().objects["置き場/大.parquet"].clone();
    assert!(old.len() > 5 * 1024 * 1024, "{}", old.len());
    take_log();
    let more = "APPEND 遠く.大;\n   FOREACH sys.for keep=i rows=10;\n      k = 7;\n      x = i;\n      y = i;\n      INSERT;\n   END;\nRUN;";
    run_src("_A", more).await.unwrap();
    let log = take_log();
    assert_eq!(log[..2], ["POST uploads".to_string(), format!("PUT copy 0-{}", old.len() - 1)], "{log:?}");
    assert!(log[2].starts_with("PUT part ") && log[3] == "POST complete 2 parts" && log.len() == 4, "{log:?}");
    // 前からある部分は、1バイトも変わらない。後ろに、足した分が付く
    let new = shared.lock().unwrap().objects["置き場/大.parquet"].clone();
    assert!(new.len() > old.len() && new[..old.len()] == old[..]);
    // 足したものを、読める（前からある行と、足した行）
    run_src("", "STREAM 遠く.大;\n   n = 1;\n   GROUPBY 字.集計 key=k sum=(n x);\nRUN;").await.unwrap();
    let rows = read("集計.csv");
    assert!(rows.starts_with("k,n,x 0,214285,") && rows.ends_with(" 7,10,55 "), "{rows}");

    // 行を足すステップ（APPEND データセット; … INSERT; … RUN;。リファレンス 17.9）: 列の形は、S3 のオブジェクトの目次から決める
    run_src("_W", &format!("{}\n{check}", step(3, "OUTPUT 遠く.小;"))).await.unwrap();
    take_log();
    let stats = run_src("_A", &format!("APPEND 遠く.小;\n   i = 10;\n   INSERT;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      i = n + 10;\n      INSERT;\n   END;\nRUN;\n{check}")).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 遠く.小: 3 行を足しました（版 2 ができます") && s.ends_with("→ s3://b/置き場/小.parquet")), "{stats:?}");
    assert_eq!(read("確認.csv"), "i 1 2 3 10 11 12 ");
    // もう一度足すと、版 3
    let stats = run_src("_A", &format!("APPEND 遠く.小;\n   i = 20;\n   INSERT;\nRUN;\n{check}")).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 遠く.小: 1 行を足しました（版 3 ができます")), "{stats:?}");
    assert_eq!(read("確認.csv"), "i 1 2 3 10 11 12 20 ");
    // INSERT を通らなければ、オブジェクトに触れない
    let before = shared.lock().unwrap().objects["置き場/小.parquet"].clone();
    run_src("_A", "APPEND 遠く.小;\n   i = 1;\n   IF i > 9 THEN INSERT;\nRUN;").await.unwrap();
    assert_eq!(shared.lock().unwrap().objects["置き場/小.parquet"], before);
    // 誤り: まだ無いオブジェクト・読むだけのライブラリ・型の違う値
    let err = run_src("_A", "APPEND 遠く.無い;\n   i = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("データセットが、まだありません（探した場所: s3://b/置き場/無い.parquet）"), "{err}");
    let err = run_src("", "APPEND 遠く.小;\n   i = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("ライブラリ「遠く」は読むだけのライブラリです"), "{err}");
    run_src("_A", "APPEND 遠く.小;\n   i = 'a';\n   INSERT;\nRUN;").await.unwrap_err();
    // 大きいオブジェクトにも足せる（前からある部分は、S3 の中でそのまま使う）
    let old = shared.lock().unwrap().objects["置き場/大.parquet"].clone();
    take_log();
    run_src("_A", "APPEND 遠く.大;\n   i = 0;\n   k = 8;\n   x = 1;\n   y = 1;\n   INSERT;\nRUN;").await.unwrap();
    let log = take_log();
    assert!(log.iter().any(|l| l == &format!("PUT copy 0-{}", old.len() - 1)), "{log:?}");
    let new = shared.lock().unwrap().objects["置き場/大.parquet"].clone();
    assert!(new.len() > old.len() && new[..old.len()] == old[..]);

    // 送りかけのものは、残っていない
    assert!(shared.lock().unwrap().uploads.is_empty());
}
