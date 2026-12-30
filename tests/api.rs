//! Web API を読む仮想データセット（.ysgio の type = "api"）を通しで確かめるテスト（リファレンス 26章）。
//! この PC の中に小さなサーバーを立てて、定義 → 通信 → ページ送り → 行、の全部を通す。

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use datafusion::prelude::*;
use etl_engine::exec::{run_script, RunOptions, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse_script;

/// 小さなサーバー。/items?shop=a は 2 ページ（2 行 + 1 行）、shop=b は 1 行だけ、ほかの店は断る。
/// 返すのは (ポートの番号, 呼ばれた回数)
fn serve() -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|n| n > 2) {
                line.clear();
            }
            count.fetch_add(1, Ordering::SeqCst);
            let target = first.split(' ').nth(1).unwrap_or("");
            let has = |p: &str| target.split(['?', '&']).any(|q| q == p);
            let (status, body) = if !has("size=2") {
                ("400 Bad Request", r#"{"error":{"code":"noSize"}}"#)
            } else if has("shop=a") && has("cursor=p2") {
                ("200 OK", r#"{"data":[{"name":"みかん","price":"80","stock":{"n":0},"at":"2026-12-01T00:00:00Z"}]}"#)
            } else if has("shop=a") {
                ("200 OK", r#"{"next":"p2","data":[{"name":"りんご","price":120,"stock":{"n":3}},{"name":"なし","price":200.5}]}"#)
            } else if has("shop=b") {
                ("200 OK", r#"{"data":[{"name":"ぶどう","price":500,"stock":{"n":1}}]}"#)
            } else if has("shop=text") {
                ("403 Forbidden", "please\nwait")
            } else if has("shop=c") {
                ("404 Not Found", r#"{"error":{"code":"notFound"}}"#)
            } else {
                ("403 Forbidden", r#"{"error":{"code":"closed"}}"#)
            };
            let _ = write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        }
    });
    (port, calls)
}

fn definition(port: u16) -> String {
    format!(
        r#"# 店の品物の一覧
type = "api"
url = "http://127.0.0.1:{port}/items"
args = [["shop", "shop"]]
params = {{ size = "2" }}
rows = "data"
page = ["cursor", "next"]
columns = [
   ["name",  "string"],
   ["price", "float"],
   ["stock", "int", "stock.n"],
]
error = "error.code"
[errors]
notFound = "この店は見つかりません"
"#
    )
}

/// 作業用のフォルダ（ライブラリ t）に 品物.ysgio を置き、スクリプトを実行する。(t.out の中身, パンドラの箱, 呼ばれた回数) を返す
async fn run(body: &str) -> Result<(Vec<String>, Vec<String>, usize), String> {
    let (port, calls) = serve();
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(tmp.path().join("品物.ysgio"), definition(port)).unwrap();
    let src = format!("LIB_W t '{dir}';\n{body}");
    let script = parse_script(&src).map_err(|e| e.to_string())?;
    let mut pandora = Vec::new();
    run_script(&script, &RunOptions { threads: 1, ..RunOptions::default() }, &mut |e| {
        if let StepEvent::Done(_, r) = e {
            pandora.extend(r.pandora.lines());
        }
    })
    .await
    .map_err(|e| e.message().into_owned())?;
    let ctx = SessionContext::new();
    ctx.register_parquet("x", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let batches = ctx.sql("SELECT * FROM x").await.unwrap().collect().await.unwrap();
    let table = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
    let rows = table.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect();
    Ok((rows, pandora, calls.load(Ordering::SeqCst)))
}

#[tokio::test]
async fn ページを送って全部の行を読む() {
    let (rows, pandora, calls) = run("STREAM t.品物 key=('a' -> shop);\n   OUTPUT t.out;\nRUN;").await.unwrap();
    assert_eq!(rows, ["|a|りんご|120.0|3|", "|a|なし|200.5||", "|a|みかん|80.0|0|"]);
    assert!(pandora.is_empty(), "{pandora:?}");
    assert_eq!(calls, 2);
}

#[tokio::test]
async fn rows_に届いたら続きは読まない() {
    let (rows, _, calls) = run("STREAM t.品物 keep=name key=('a' -> shop) rows=2;\n   OUTPUT t.out;\nRUN;").await.unwrap();
    assert_eq!(rows, ["|りんご|", "|なし|"]);
    assert_eq!(calls, 1);
    // where= に合う行が足りなければ、次のページへ進む
    let (rows, _, calls) = run("STREAM t.品物 keep=name key=('a' -> shop) where=(price < 150) rows=2;\n   OUTPUT t.out;\nRUN;").await.unwrap();
    assert_eq!(rows, ["|りんご|", "|みかん|"]);
    assert_eq!(calls, 2);
}

#[tokio::test]
async fn 内側で店ごとに読み_断られたら_0_行にして知らせる() {
    let body = "STREAM sys.for keep=i rows=4;
   IF i = 1 THEN 店 = 'a';
   ELSE IF i = 2 THEN 店 = 'c';
   ELSE IF i = 3 THEN 店 = 'b';
   ELSE 店 = 'z';
   FOREACH t.品物 keep=(name stock) key=(店 -> shop);
      OUTPUT t.out keep=(店 name stock);
   END;
RUN;";
    let (rows, pandora, calls) = run(body).await.unwrap();
    assert_eq!(rows, ["|a|りんご|3|", "|a|なし||", "|a|みかん|0|", "|b|ぶどう|1|"]);
    assert_eq!(pandora.len(), 2, "{pandora:?}");
    // errors = にある理由は、その文で。無い理由は、状態の番号と理由の名前で
    assert!(pandora[0].contains("t.品物: この店は見つかりません。0行としました") && pandora[0].contains("shop = 'c'"), "{pandora:?}");
    assert!(pandora[1].contains("t.品物: 相手が断りました（403 closed）。0行としました"), "{pandora:?}");
    assert_eq!(calls, 5);
}

#[tokio::test]
async fn lookup_で_1_行を引く() {
    let (rows, _, _) = run("STREAM sys.for keep=i rows=1;\n   LOOKUP t.品物 keep=(name price) key=('b' -> shop);\n   OUTPUT t.out keep=(name price);\nRUN;").await.unwrap();
    assert_eq!(rows, ["|ぶどう|500.0|"]);
}

/// 受け取った行の番号（counter）: ページをまたいで続き、where= で絞った後の行を数え、飛ばした行も数える。呼び出しごとに 1 から
#[tokio::test]
async fn 受け取った行の番号はページをまたいで続く() {
    for (stmt, want) in [
        ("keep=(name counter) key=('a' -> shop)", vec!["|りんご|1|", "|なし|2|", "|みかん|3|"]),
        ("keep=(name counter -> n) key=('a' -> shop) where=(price < 150)", vec!["|りんご|1|", "|みかん|2|"]),
        ("keep=(name counter) key=('a' -> shop) rows=2..3", vec!["|なし|2|", "|みかん|3|"]),
    ] {
        let (rows, pandora, _) = run(&format!("STREAM t.品物 {stmt};\n   OUTPUT t.out;\nRUN;")).await.unwrap();
        assert_eq!(rows, want, "{stmt}");
        assert!(pandora.is_empty(), "{stmt}: {pandora:?}");
    }
    let body = "STREAM sys.for keep=i rows=2;
   IF i = 1 THEN 店 = 'a';
   ELSE 店 = 'b';
   FOREACH t.品物 keep=(name counter) key=(店 -> shop);
      OUTPUT t.out keep=(店 name counter);
   END;
RUN;";
    let (rows, _, _) = run(body).await.unwrap();
    assert_eq!(rows, ["|a|りんご|1|", "|a|なし|2|", "|a|みかん|3|", "|b|ぶどう|1|"]);
    // LOOKUP の row= で 2 ページ目の行を引いても、番号はその行のもの
    let (rows, _, calls) = run("STREAM sys.for keep=i rows=1;\n   LOOKUP t.品物 keep=(name counter) key=('a' -> shop) row=3;\n   OUTPUT t.out keep=(name counter);\nRUN;").await.unwrap();
    assert_eq!(rows, ["|みかん|3|"]);
    assert_eq!(calls, 2);
}

#[tokio::test]
async fn 定義の誤りはファイル名と行を付けて知らせる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(tmp.path().join("品物.ysgio"), "type = \"api\"\nurl = \"http://example.com/items\"\ncolumns = [[\"name\", \"string\"]]\n").unwrap();
    let script = parse_script(&format!("LIB_W t '{dir}';\nSTREAM t.品物;\n   OUTPUT t.out;\nRUN;")).unwrap();
    let e = run_script(&script, &RunOptions::default(), &mut |_| {}).await.unwrap_err().message().into_owned();
    assert!(e.contains("品物.ysgio: 2行目") && e.contains("https:// で始めます"), "{e}");
}

/// 画面で定義を作るときの「試しに呼ぶ」
#[test]
fn 試しに呼ぶ() {
    use etl_engine::api_try::try_api;
    let (port, calls) = serve();
    let url = format!("http://127.0.0.1:{port}/items");
    let p = |a: &str, b: &str| (a.to_string(), b.to_string());
    let places = try_api(&url, &[p("size", "2"), p("shop", "a")], None).unwrap();
    assert_eq!((places[0].path.as_str(), places[0].rows), ("data", 2));
    assert_eq!(places[0].columns.iter().map(|c| (c.name.as_str(), c.ty.name(), c.path.as_str())).collect::<Vec<_>>(), [("name", "string", "name"), ("price", "float", "price"), ("n", "int", "stock.n")]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(try_api(&url, &[p("size", "2"), p("shop", "c")], None).unwrap_err().contains("相手が断りました（404）"));
    // JSON でない返事で断られたら、その文を出す
    assert_eq!(try_api(&url, &[p("size", "2"), p("shop", "text")], None).unwrap_err(), "相手が断りました（403）: please wait");
    // キーは、決まった相手のほかへは送らない（呼ぶ前に断る）
    let e = try_api(&url, &[], Some(("youtube", "X-goog-api-key"))).unwrap_err();
    assert!(e.contains("キー「youtube」を送れる相手は"), "{e}");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
