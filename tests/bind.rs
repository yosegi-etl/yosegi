//! バインド変数（リファレンス 10章）を通しで確かめるテスト。値の元は、work の下の bind フォルダの Parquet（bind.名前）

use datafusion::prelude::*;
use etl_engine::exec::{run_script, RunOptions, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse_script;

/// スクリプトを実行し、(最後に書いたデータセットの中身, 統計, パンドラの箱) を返す。エラーならメッセージ
async fn run(body: &str) -> Result<(String, Vec<String>, Vec<String>), String> {
    run_with(body, &[]).await
}

/// 起動時の引数（名前=値）を渡して実行する
async fn run_with(body: &str, args: &[(&str, &str)]) -> Result<(String, Vec<String>, Vec<String>), String> {
    let args = args.iter().map(|(n, v)| (n.to_string(), v.to_string())).collect();
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let src = format!("LIB_W t '{dir}';\n{body}");
    let script = parse_script(&src).map_err(|e| e.to_string())?;
    let (mut stats, mut boxes, mut last) = (Vec::new(), Vec::new(), None);
    run_script(&script, &RunOptions { threads: 4, args, ..RunOptions::default() }, &mut |e| {
        if let StepEvent::Done(_, r) = e {
            stats.extend(r.stats.iter().map(|s| s.to_string()));
            boxes.extend(r.pandora.lines());
            // バインド変数の置き場（bind.名前）に書いたものは、数えない
            if let Some(w) = r.written.iter().rev().find(|w| !w.name.as_deref().is_some_and(|n| n.starts_with("bind."))) {
                last = w.name.clone();
            }
        }
    })
    .await
    .map_err(|e| e.message().into_owned())?;
    let table = match last {
        Some(name) => {
            let ctx = SessionContext::new();
            let file = format!("{dir}/{}.parquet", name.trim_start_matches("t."));
            ctx.register_parquet("x", &file, ParquetReadOptions::default()).await.unwrap();
            let batches = ctx.sql("SELECT * FROM x").await.unwrap().collect().await.unwrap();
            datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
        }
        None => String::new(),
    };
    Ok((table, stats, boxes))
}

fn rows(table: &str) -> Vec<String> {
    table.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect()
}

/// 値が2個以上あるバインド変数を、in ( ) の外で使うと、1番目の値だけを使い、パンドラの箱で知らせる
#[tokio::test(flavor = "multi_thread")]
async fn 値が何個もある変数を1つの値として使うと知らせる() {
    let (table, _, boxes) = run(
        "BIND str 店 = ('東京' '大阪' '福岡');
BIND int 上限 = 2;
STREAM sys.for keep=i rows=2;
   名 = @店;
   IF 名 = @店 and i <= @上限 THEN x = 1;
   y = '大阪' in (@店);
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|東京|1|true|", "|2|東京|1|true|"]);
    // 値が1個の @上限 と、in ( ) の中の @店 は、知らせない
    assert_eq!(
        boxes,
        [
            "5行目 代入: バインド変数 @店 には値が 3 個ありますが、ここで使うのは 1 番目の値だけです（全部の値と比べるなら in (@店) と書きます）（1 回。最初: 1 番目の値は '東京'）",
            "6行目 IF: バインド変数 @店 には値が 3 個ありますが、ここで使うのは 1 番目の値だけです（全部の値と比べるなら in (@店) と書きます）（1 回。最初: 1 番目の値は '東京'）",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn 初期値を条件と式で使う() {
    let (table, _, boxes) = run(
        "BIND int 上限 = 6;
BIND float 倍 = 2.0;
BIND int 対象 = (2 4 9);
BIND str 名前 = 'x';
STREAM sys.for keep=i rows=10;
   OUTPUT t.n;
RUN;
STREAM t.n where=(i in (@対象, 5) and i <= @上限);
   j = i * @倍;
   s = @名前 || 'y';
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|2|4.0|xy|", "|4|8.0|xy|", "|5|10.0|xy|"], "{table}");
    assert!(boxes.is_empty(), "{boxes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn ステップで入れた値を後ろのステップで使う() {
    // 入れ替える: 全部消してから、足す。入る順は行の順で、重なる値は 1 つに数える
    let (table, stats, boxes) = run(
        "BIND int 対象 = (99);
BIND int 最後 = 0;
BIND date 無し = '2026-01-01'd;
STREAM bind.対象;
   DELETE;
RUN;
STREAM bind.最後;
   DELETE;
RUN;
STREAM bind.無し;
   DELETE;
RUN;
APPEND bind.対象;
   FOREACH sys.for keep=i rows=10;
      value = mod(i, 6);
      IF mod(i, 3) = 0 THEN INSERT;
   END;
RUN;
APPEND bind.無し;
   FOREACH sys.for keep=i rows=10;
      value = ymd(2026, 1, 2);
      IF i > 99 THEN INSERT;
   END;
RUN;
APPEND bind.最後;
   FOREACH sys.for keep=i rows=10;
      value = i;
      INSERT;
   END;
RUN;
STREAM sys.for keep=i rows=10;
   OUTPUT t.n keep=i;
RUN;
STREAM t.n where=(i in (@対象));
   最後 = @最後;
   無し = @無し;
   外 = 0;
   IF i not in (@対象) THEN 外 = 1;
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    // どのバインド変数も値の並び: @最後 には 1〜10 が入り、式の中の @最後 は1番目の値
    assert_eq!(rows(&table), ["|3|1||0|"], "{table}");
    assert!(stats.iter().any(|s| s.starts_with("DELETE bind.対象: 1 行を消しました")), "{stats:?}");
    assert!(stats.iter().any(|s| s.starts_with("INSERT bind.最後: 10 行を足しました")), "{stats:?}");
    assert!(stats.iter().any(|s| s.contains("バインド変数 @最後 の値が変わりました（今の値は、STREAM bind.最後; で読めます）")), "{stats:?}");
    // 値が 10 個になった @最後 を、in ( ) の外で使っている: 1番目の値だけを使うと知らせる
    assert_eq!(boxes, ["36行目 代入: バインド変数 @最後 には値が 10 個ありますが、ここで使うのは 1 番目の値だけです（全部の値と比べるなら in (@最後) と書きます）（1 回。最初: 1 番目の値は 1）"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn 入れ直すと入れ替わり_空の配列はどの行も合わない() {
    let (table, stats, _) = run(
        "BIND int 対象 = (1 2 3);
STREAM bind.対象;
   DELETE;
RUN;
STREAM sys.for keep=i rows=4;
   中 = 0;
   IF i in (@対象) THEN 中 = 1;
   外 = 0;
   IF i not in (@対象) THEN 外 = 1;
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|0|1|", "|2|0|1|", "|3|0|1|", "|4|0|1|"], "{table}");
    assert!(stats.iter().any(|s| s.starts_with("DELETE bind.対象: 3 行を消しました")), "{stats:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn 日付と文字列の配列() {
    let (table, _, _) = run(
        "BIND date 日 = ('2000-01-01'd);
BIND str 店 = ('無');
STREAM bind.日;
   DELETE;
RUN;
STREAM bind.店;
   DELETE;
RUN;
APPEND bind.日;
   FOREACH sys.for keep=i rows=3;
      value = ymd(2026, 12, 1 + i * 10);
      INSERT;
   END;
RUN;
APPEND bind.店;
   FOREACH sys.for keep=i rows=3;
      value = '店' || str(i);
      INSERT;
   END;
RUN;
STREAM sys.for keep=i rows=40;
   d = ymd(2026, 12, 1) + i;
   s = '店' || str(i);
   IF d in (@日) or s in (@店) THEN OUTPUT t.o keep=i;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|", "|2|", "|3|", "|10|", "|20|", "|30|"], "{table}");
}

#[tokio::test(flavor = "multi_thread")]
async fn 書き方の誤り() {
    for (body, want) in [
        ("STREAM sys.for keep=i rows=1; x = @無い; OUTPUT t.o; RUN;", "宣言されていません"),
        ("BIND a; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "BIND の後には、型と名前を書きます"),
        ("BIND a int; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "「a」は、バインド変数の型ではありません（型は str・int・float・bool・date・datetime・ds"),
        ("BIND a = 1; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "BIND の後には、型と名前を書きます"),
        ("BIND int a = (1 'x'); STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "初期値 'x' は書けません"),
        ("BIND int a = (); STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "値を1つ以上書きます"),
        ("BIND int a = 1; BIND int A = 2; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "宣言済み"),
        ("BIND int a = 1; STREAM sys.for keep=i rows=1; @a = 1; OUTPUT t.o; RUN;", "バインド変数 @a には、代入できません"),
        ("BIND int a = 1; STREAM sys.for keep=i rows=1; BIND int a = 1; RUN;", "BIND は、ステップの外（STREAM より上）に書く宣言です"),
        ("BIND int a = 1; STREAM sys.for keep=i rows=1; BIND @a = 2; RUN;", "BIND は、ステップの外（STREAM より上）に書く宣言です"),
        ("BIND int a = 1; STREAM sys.for keep=i rows=1 where=(i in (@a + 1)); OUTPUT t.o; RUN;", ""),
    ] {
        let err = run(body).await.expect_err(body);
        assert!(err.contains(want), "{body}\n→ {err}");
    }
}

/// 値が多くても（1,000 個を超えて、ハッシュテーブルで引くときも）、どの型でも、where= でも IF でも、答えは同じ
#[tokio::test(flavor = "multi_thread")]
async fn 値の多い_in() {
    let types = [
        ("int", "i * 3", "x"),
        ("float", "i * 3 * 1.0", "f"),
        ("float", "i * 3 * 1.0", "x"),
        ("int", "i * 3", "f"),
        ("str", "'K' || str(i * 3)", "s"),
        ("date", "'2000-01-01'd + i * 3", "d"),
        ("datetime", "dhms('2000-01-01'd + i * 3, 0, 0, 0)", "t"),
    ];
    // x = 1..6000（5 の倍数の行は NULL）。値は 3, 6, … で、n 個。重なりと NULL も足す
    let data = "STREAM sys.for keep=(i -> x) rows=6000;
   f = x * 1.0; s = 'K' || str(x); d = '2000-01-01'd + x; t = dhms(d, 0, 0, 0); 群 = 'a';
   IF mod(x, 5) = 0 THEN x = null;
   IF x is null THEN f = null;
   IF x is null THEN s = null;
   IF x is null THEN d = null;
   IF x is null THEN t = null;
   OUTPUT t.元;
RUN;
";
    for n in [1000i64, 1001, 1900] {
        // 5 の倍数でない行 4800 のうち、3 の倍数で 3n 以下のもの
        let hit = (1..=n).filter(|i| i % 5 != 0).count();
        for (ty, value, column) in types {
            let bind = format!("BIND {ty} a;\n{data}APPEND bind.a; FOREACH sys.for keep=i rows={n}; value = {value}; INSERT; INSERT; END; RUN;\n");
            for (step, want) in [
                (format!("STREAM t.元 where=({column} in (@a));"), hit),
                (format!("STREAM t.元 where=({column} not in (@a));"), 4800 - hit),
                (format!("STREAM t.元 where=({column} in (@a) or 群 = 'b');"), hit),
                (format!("STREAM t.元; 当 = 0; IF {column} in (@a) THEN 当 = 1; IF 当 = 0 THEN 群 = null;"), hit),
            ] {
                let (table, _, _) = run(&format!("{bind}{step} 個 = 1; IF 群 = 'a' THEN GROUPBY t.o key=群 sum=個; RUN;")).await.unwrap_or_else(|e| panic!("{n} {ty} {step}: {e}"));
                assert_eq!(rows(&table), [format!("|a|{want}|")], "{n} {ty} {step}");
            }
        }
    }
    // 定数と並べて書く・2 つのバインド変数・型が合わないときは、いつものエラー
    let two = format!("BIND int a; BIND int b = (1 2);\n{data}APPEND bind.a; FOREACH sys.for keep=i rows=1500; value = i + 100; INSERT; END; RUN;\n");
    let (table, stats, _) = run(&format!("{two}STREAM t.元 where=(x in (@a, @b, 3)); 個 = 1; GROUPBY t.o key=群 sum=個; RUN;")).await.unwrap();
    assert_eq!(rows(&table), ["|a|1203|"], "{table}");
    let stats = format!("{stats:?}");
    assert!(stats.contains("x >= Int64(1) AND x <= Int64(1600)") && stats.contains("@a の 1500 個の値は、ハッシュテーブルで引きます"), "{stats}");
    let err = run(&format!("{two}STREAM t.元 where=(s in (@a)); OUTPUT t.o; RUN;")).await.unwrap_err();
    assert!(err.contains("文字列と整数は比べられません") && err.contains("@a"), "{err}");
    // 上限は無い
    let (table, _, _) = run("BIND int a;\nAPPEND bind.a; FOREACH sys.for keep=i rows=30000; value = i; INSERT; END; RUN;\nSTREAM sys.for keep=i rows=40000; 群 = 'a'; 個 = 1; IF i in (@a) THEN GROUPBY t.o key=群 sum=個; RUN;").await.unwrap();
    assert_eq!(rows(&table), ["|a|30000|"], "{table}");
}

/// データセット型で使う元のデータ: t.n（i = 1..6）と t.a（i = 1..3）・t.b（i = 4..5）
const DATA: &str = "STREAM sys.for keep=i rows=6;
   名 = '名' || str(i);
   OUTPUT t.n;
   IF i <= 3 THEN OUTPUT t.a keep=i;
   IF i = 4 or i = 5 THEN OUTPUT t.b keep=i;
RUN;
";

#[tokio::test(flavor = "multi_thread")]
async fn データセット型を_stream_lookup_output_で使う() {
    let (table, stats, _) = run(&format!(
        "BIND ds 入力 = a;
BIND ds 表 = n;
BIND ds 出力 = o;
{DATA}STREAM t.@入力;
   LOOKUP t.@表 keep=名 key=i;
   OUTPUT t.@出力;
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|名1|", "|2|名2|", "|3|名3|"], "{table}");
    assert!(stats.iter().any(|s| s.starts_with("STREAM t.a: 3 行処理")), "{stats:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_と_foreach_に_データセットが2個以上入っていたらエラー() {
    // 参照の表は、1つのデータセットから作る（何個も続けて読めるのは STREAM だけ）
    let e = run(&format!("BIND ds 表 = (n a);\n{DATA}STREAM t.a;\n   LOOKUP t.@表 keep=名 key=i;\n   OUTPUT t.o;\nRUN;")).await.unwrap_err();
    assert!(e.contains("LOOKUP @表: バインド変数 @表 に、データセットが 2 個入っています（LOOKUP で読めるデータセットは 1 つです。何個も続けて読めるのは、STREAM ライブラリ名.@表; です）"), "{e}");
    let e = run(&format!("BIND ds 表 = (n a);\n{DATA}STREAM t.a;\n   FOREACH t.@表 keep=名 key=i;\n      OUTPUT t.o;\n   END;\nRUN;")).await.unwrap_err();
    assert!(e.contains("FOREACH @表: バインド変数 @表 に、データセットが 2 個入っています"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn データセット型の配列と_ステップでの入れ替え() {
    // 初期値は t.a だけ。全部消してから、t.b・t.a の順に足す（重なる名前は1つ）
    let (table, stats, _) = run(&format!(
        "BIND ds 入力 = (a);
BIND ds 出力 = o1;
{DATA}STREAM bind.入力;
   DELETE;
RUN;
STREAM bind.出力;
   DELETE;
RUN;
APPEND bind.入力;
   FOREACH sys.for keep=i rows=3;
      dataset = substr('bab', i, 1);
      INSERT;
   END;
RUN;
APPEND bind.出力;
   dataset = 'o2';
   INSERT;
RUN;
STREAM t.@入力 where=(i = 5);
   OUTPUT t.@出力;
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|5|"], "{table}");
    let short: Vec<&String> = stats.iter().filter(|s| s.contains("バインド") || s.starts_with("OUTPUT") || s.starts_with("STREAM")).collect();
    assert!(stats.iter().any(|s| s.starts_with("INSERT bind.入力: 3 行を足しました")), "{short:#?}");
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT t.o2: 1 行")), "{short:#?}");

    let (table, _, _) = run(&format!(
        "BIND ds 入力 = (a);
{DATA}STREAM bind.入力;
   DELETE;
RUN;
APPEND bind.入力;
   FOREACH sys.for keep=i rows=2;
      dataset = substr('ba', i, 1);
      INSERT;
   END;
RUN;
STREAM t.@入力;
   OUTPUT t.o;
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|4|", "|5|", "|1|", "|2|", "|3|"], "{table}");
}

#[tokio::test(flavor = "multi_thread")]
async fn 空のデータセット型() {
    // 空にする: 全部の値を消すステップ
    let empty = "STREAM bind.対象;
   DELETE;
RUN;
";
    // OUTPUT は _NULL_ になる（ほかの出力先は書く）
    let (table, stats, _) = run(&format!(
        "BIND ds 対象 = o1;
{DATA}{empty}STREAM t.a;
   OUTPUT t.@対象;
   OUTPUT t.o2;
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table).len(), 3, "{table}");
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT _NULL_: 3 行")), "{stats:?}");

    // STREAM は実行しない
    let (_, stats, _) = run(&format!(
        "BIND ds 対象 = a;
{DATA}{empty}STREAM t.@対象;
   OUTPUT t.o;
RUN;"
    ))
    .await
    .unwrap();
    assert!(stats.iter().any(|s| s.contains("STREAM t.@対象: バインド変数が空で、読むデータセットが無いので、このステップは実行しませんでした")), "{stats:?}");
    assert!(!stats.iter().any(|s| s.starts_with("OUTPUT t.o")), "{stats:?}");

    // LOOKUP・内側 FOREACH は、1件も見つからない
    let (table, _, _) = run(&format!(
        "BIND ds 対象 = n;
{DATA}{empty}STREAM t.a;
   LOOKUP t.@対象 keep=名 key=i in=有;
   見 = 0;
   IF 有 THEN 見 = 1;
   件 = 0;
   FOREACH t.@対象 keep=(名 -> 名2) key=i;
      件 ++;
   END;
   OUTPUT t.o keep=(i 名 見 件);
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1||0|0|", "|2||0|0|", "|3||0|0|"], "{table}");

    // 集計の出力先が空ならエラー
    let err = run(&format!(
        "BIND ds 対象 = o;
{DATA}{empty}STREAM t.a;
   GROUPBY t.@対象 key=i sum=i;
RUN;"
    ))
    .await
    .unwrap_err();
    assert!(err.contains("バインド変数 @対象 が空です"), "{err}");
}

/// エディタの「このステップを実行」（keep_binds）: 前の実行の値から始める。宣言の型か初期値が変わっていたら、新しい初期値から
#[tokio::test(flavor = "multi_thread")]
async fn 前の実行の値から始める() {
    let work = WorkDir::create(None).unwrap();
    let go = async |src: &str, keep_binds: bool| {
        etl_engine::exec::run_script_in(&parse_script(src).unwrap(), &RunOptions { keep_binds, ..RunOptions::default() }, &work, &mut |_| {}).await.unwrap();
        let df = SessionContext::new().read_parquet(work.path().join("n.parquet").to_str().unwrap(), ParquetReadOptions::default()).await.unwrap();
        df.collect().await.unwrap().iter().map(|b| b.num_rows()).sum::<usize>()
    };
    let add = "APPEND bind.n; value = 9; INSERT; RUN;\n";
    let read = "STREAM bind.n; OUTPUT work.n; RUN;";
    assert_eq!(go(&format!("BIND int n = (1 2);\n{add}{read}"), false).await, 3);
    // 前の値（1 2 9）のまま。もう一度変えれば、変えた値が残る
    assert_eq!(go(&format!("BIND int n = (1 2);\n{read}"), true).await, 3);
    assert_eq!(go(&format!("BIND int n = (1 2);\nSTREAM bind.n where=(value = 1); DELETE; RUN;\n{read}"), true).await, 2);
    assert_eq!(go(&format!("BIND int n = (1 2);\n{read}"), true).await, 2);
    // ふつうの実行は、初期値から
    assert_eq!(go(&format!("BIND int n = (1 2);\n{read}"), false).await, 2);
    go(&format!("BIND int n = (1 2);\n{add}{read}"), false).await;
    // 初期値・型の宣言を書き換えたら、新しい初期値から
    assert_eq!(go(&format!("BIND int n = 5;\n{read}"), true).await, 1);
    assert_eq!(go(&format!("BIND str n = ('a' 'b' 'c' 'd');\n{read}"), true).await, 4);
    // 空の宣言も
    assert_eq!(go(&format!("BIND str n;\n{add}{read}").replace("9", "'x'"), false).await, 1);
    assert_eq!(go(&format!("BIND str n;\n{read}"), true).await, 1);
}

/// エディタ: BIND を書いたら、実行しなくても bind.名前 ができる。書き換えた変数だけ作り直し、消した変数は消す
#[tokio::test(flavor = "multi_thread")]
async fn 宣言に合わせて作る() {
    let work = WorkDir::create(None).unwrap();
    let sync = async |src: &str| etl_engine::exec::sync_binds(&etl_engine::parser::bind_decls(src).unwrap(), &work).await.unwrap();
    let rows = |name: &str| {
        let file = work.path().join("bind").join(format!("{name}.parquet"));
        file.exists().then(|| etl_engine::view::view_version(&file, None, None, 10, &std::sync::atomic::AtomicBool::new(false)).unwrap().matched)
    };
    // ほかの文が書きかけでも、どこに書いた BIND も拾う
    assert!(sync("BIND int a = (1 2);\nSTREAM 売上.\n  x = ;\nRUN;\nBIND ds b = 'x y' str c;\nSTREAM ").await);
    assert_eq!((rows("a"), rows("b"), rows("c")), (Some(2), Some(1), Some(0)));
    // 同じ宣言なら、何もしない。実行で変わった値は残る
    let script = "BIND int a = (1 2);\nBIND ds b = 'x y' str c;\nAPPEND bind.a; value = 3; INSERT; RUN;";
    etl_engine::exec::run_script_in(&parse_script(script).unwrap(), &RunOptions::default(), &work, &mut |_| {}).await.unwrap();
    assert!(!sync(script).await);
    assert_eq!(rows("a"), Some(3));
    // b だけを書き換え、c を消す: a の値はそのまま
    assert!(sync("BIND ds b = (p q r);\nBIND int a = (1 2);").await);
    assert_eq!((rows("a"), rows("b"), rows("c")), (Some(3), Some(3), None));
    // a を書き換えると、新しい初期値になる
    assert!(sync("BIND ds b = (p q r);\nBIND int a = 7;").await);
    assert_eq!(rows("a"), Some(1));
    // 打ちかけの BIND は、読めない（エディタは、何もしない）。bind という変数への代入は、宣言ではない
    for broken in ["BIND int a = ", "BIND int a = 1\nSTREAM x;", "BIND ds b = 'x", "BIN", "BIND int a = 1; BIND int a = 2;"] {
        assert_eq!(etl_engine::parser::bind_decls(broken).is_err(), broken != "BIN", "{broken}");
    }
    assert!(etl_engine::parser::bind_decls("STREAM x; bind = 1; OUTPUT o; RUN;").unwrap().is_empty());
}

/// エディタの「バインドログ」: 版ごとの値。版は変数ごとに数える
#[tokio::test(flavor = "multi_thread")]
async fn 版ごとの値() {
    let work = WorkDir::create(None).unwrap();
    let src = "BIND ds a = 'x y' int n = (1 2);\nBIND date d = '2026-12-28'd str e;\nSTREAM bind.a; dataset = 'z'; UPDATE; RUN;\nAPPEND bind.n; value = 3; INSERT; RUN;\nSTREAM bind.n where=(value = 1); DELETE; RUN;\nSTREAM bind.a; DELETE; RUN;";
    let decls = etl_engine::parser::bind_decls(src).unwrap();
    let log = async || -> Vec<String> {
        let rows = etl_engine::exec::bind_history(&decls, &work).await.unwrap();
        rows.into_iter().map(|(name, versions)| format!("{name}: {}", versions.iter().map(|v| v.join(",")).collect::<Vec<_>>().join(" | "))).collect()
    };
    assert_eq!(log().await, ["a: ", "n: ", "d: ", "e: "]);
    etl_engine::exec::run_script_in(&parse_script(src).unwrap(), &RunOptions::default(), &work, &mut |_| {}).await.unwrap();
    assert_eq!(log().await, ["a: x y | z | ", "n: 1,2 | 1,2,3 | 2,3", "d: 2026-12-28", "e: "]);
}

/// エディタの「初期化」: ステップで変えた値を、宣言の初期値に戻す（版も 1 に戻る）。宣言に無い名前はエラー
#[tokio::test(flavor = "multi_thread")]
async fn 初期値に戻す() {
    let work = WorkDir::create(None).unwrap();
    let script = parse_script("BIND ds a = 'x y' int n = (1 2);\nSTREAM bind.a; dataset = 'z'; UPDATE; RUN;\nAPPEND bind.n; value = 3; INSERT; RUN;").unwrap();
    etl_engine::exec::run_script_in(&script, &RunOptions::default(), &work, &mut |_| {}).await.unwrap();
    let file = |name: &str| work.path().join("bind").join(format!("{name}.parquet"));
    let versions = |name: &str| etl_engine::update::list_of(&file(name)).unwrap().len();
    let rows = |name: &str| etl_engine::view::view_version(&file(name), None, None, 10, &std::sync::atomic::AtomicBool::new(false)).unwrap().matched;
    assert_eq!((versions("a"), rows("n")), (1, 3));
    let decls = &script.steps[0].binds;
    etl_engine::exec::reset_bind(&decls, "A", &work).unwrap();
    // ほかの変数は、そのまま
    assert_eq!((versions("a"), rows("n")), (0, 3));
    etl_engine::exec::reset_bind(&decls, "n", &work).unwrap();
    assert_eq!(rows("n"), 2);
    let e = etl_engine::exec::reset_bind(&decls, "無い", &work).unwrap_err().to_string();
    assert!(e.contains("宣言（BIND 型 無い = 初期値;）が、今のスクリプトにありません"), "{e}");
}

/// そのまま書けない名前（空白を含むなど）は、引用符で囲んで入れられる
#[tokio::test(flavor = "multi_thread")]
async fn データセット型に空白を含む名前() {
    run("BIND ds a = 'x y' ds b = (c 'd e');\nSTREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;").await.unwrap();
    // 使うと、その名前のデータセットを探す（ここには無いので、統計に、その名前で「在りません」と出る）
    let (_, stats, _) = run("BIND ds a = 'x y';\nSTREAM t.@a; OUTPUT t.o; RUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.contains("STREAM t.x y: 読むデータセットが 1 つも在りません")), "{stats:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn データセット型の書き方の誤り() {
    for (body, want) in [
        ("BIND a ds = t.a; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "「a」は、バインド変数の型ではありません"),
        ("BIND ds a = (a 1); STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "データセット型なので、初期値 1 は書けません"),
        ("BIND ds a = (a 'x/y'); STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "データセット名として使えません"),
        ("BIND ds a = ' x'; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "データセット名として使えません"),
        ("BIND ds a = m_:; STREAM sys.for keep=i rows=1; OUTPUT t.o; RUN;", "データセット名として使えません"),
        ("BIND ds a = a; STREAM sys.for keep=i rows=1; x = @a; OUTPUT t.o; RUN;", "データセット型なので、式の中では使えません"),
        ("BIND int a = 1; STREAM t.@a; OUTPUT t.o; RUN;", "整数なので、データセット名の所には書けません"),
        ("STREAM t.@a; OUTPUT t.o; RUN;", "宣言されていません"),
        ("BIND ds a = a; APPEND bind.a; dataset = 'x/y'; INSERT; RUN;\nSTREAM t.@a; OUTPUT t.o; RUN;", "データセット名として使えません"),
    ] {
        let err = run(body).await.expect_err(body);
        assert!(err.contains(want), "{body}\n→ {err}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn 整数と実数が混ざった配列は実数() {
    let (table, _, _) = run(
        "BIND float 値 = (1 2.5);
STREAM sys.for keep=i rows=3;
   x = i * 1.0;
   IF x in (@値) or x + 0.5 in (@値) THEN OUTPUT t.o keep=i;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|", "|2|"], "{table}");
}

#[tokio::test(flavor = "multi_thread")]
async fn どのバインド変数も値の並び() {
    // 1つで書いた初期値は、1個の並び。( ) で書いたものと区別は無い: 式の中では1番目の値、in ( ) の中では全部の値
    let (table, _, _) = run(
        "BIND int 一つ = 2;
BIND int 三つ = (3 4 5);
STREAM sys.for keep=i rows=5 where=(i in (@一つ) or i in (@三つ));
   a = @一つ;
   b = @三つ;
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|2|2|3|", "|3|2|3|", "|4|2|3|", "|5|2|3|"], "{table}");
    // 1つで宣言した変数にも、2つ以上の値を足せる（入った順。重なりは1つ）
    let (table, stats, boxes) = run(
        "BIND int 一つ = 2;
STREAM bind.一つ;
   DELETE;
RUN;
APPEND bind.一つ;
   FOREACH sys.for keep=i rows=4;
      value = mod(i, 3) * 10;
      INSERT;
   END;
RUN;
STREAM bind.一つ;
   先頭 = @一つ;
   OUTPUT t.o;
RUN;",
    )
    .await
    .unwrap();
    // bind.一つ には、足した 4 行がそのまま入っている（バインド変数としては、重なる 10 を 1 つに数えて 3 個）
    assert_eq!(rows(&table), ["|10|10|", "|20|10|", "|0|10|", "|10|10|"], "{table}");
    assert!(stats.iter().any(|s| s.contains("バインド変数 @一つ の値が変わりました")), "{stats:?}");
    assert_eq!(boxes, ["13行目 代入: バインド変数 @一つ には値が 3 個ありますが、ここで使うのは 1 番目の値だけです（全部の値と比べるなら in (@一つ) と書きます）（1 回。最初: 1 番目の値は 10）"]);
    // データセット型も同じ: STREAM は全部を並べた順に読み、OUTPUT は1番目（LOOKUP・FOREACH は、1つだけ入っているデータセットを読む）
    let (table, _, boxes) = run(
        "BIND ds 元 = (a b);
BIND ds 表 = a;
BIND ds 先 = (o 捨てる);
STREAM sys.for keep=i rows=2; OUTPUT t.a; RUN;
STREAM sys.for keep=i rows=1; j = i + 10; OUTPUT t.b keep=(j -> i); RUN;
STREAM t.@元;
   LOOKUP t.@表 keep=(i -> 見つけた) key=i;
   OUTPUT t.@先;
RUN;",
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|1|1|", "|2|2|", "|11||"], "{table}");
    // 出力先に2個入っている: 書き出す先は1番目だけ、と知らせる（STREAM t.@元 は全部読むので、知らせない）
    assert_eq!(boxes, ["9行目 OUTPUT: バインド変数 @先 にはデータセットが 2 個入っていますが、ここで書き出す先は 1 番目のデータセットだけです（何個も続けて使えるのは、STREAM ライブラリ名.@先; で読むときだけです）（1 回。最初: 1 番目のデータセットは o）"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn bind_の値を直す_消す_前の版を読む() {
    let rows = |t: &str| rows(t).iter().map(|l| l.trim_matches('|').to_string()).collect::<Vec<_>>();
    let head = "BIND str 店舗 = ('東京' '大阪' '福岡');\nBIND int 上限 = 100;\n";
    let edit = "STREAM bind.店舗;\n   IF value = '大阪' THEN DELETE;\n   IF value = '福岡' THEN value = '博多';\n   UPDATE;\nRUN;\n";
    // 読んでいる値を直す・消す。後ろのステップの @店舗 と bind.店舗 は、新しい姿
    let (table, stats, _) = run(&format!("{head}{edit}STREAM bind.店舗;\n   先頭 = @店舗;\n   OUTPUT t.r;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["東京|東京", "博多|東京"]);
    assert!(stats.iter().any(|s| s.starts_with("UPDATE bind.店舗（変えた列: value）: 2 行を更新しました")), "{stats:?}");
    assert!(stats.iter().any(|s| s.starts_with("DELETE bind.店舗: 1 行を消しました")), "{stats:?}");
    assert!(stats.iter().any(|s| s.contains("バインド変数 @店舗 の値が変わりました")), "{stats:?}");
    // bind.店舗 は、ふつうの Parquet と同じに、前の版を読める（version=1 は、宣言の初期値の姿）
    let (table, _, _) = run(&format!("{head}{edit}STREAM bind.店舗 version=1;\n   OUTPUT t.r;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["東京", "大阪", "福岡"]);
    // 全部消すと、@店舗 は NULL
    let (table, stats, _) = run(&format!(
        "{head}STREAM bind.店舗;\n   DELETE;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   空か = 0;\n   IF @店舗 is null THEN 空か = 1;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["1|1"]);
    assert!(stats.iter().any(|s| s.starts_with("DELETE bind.店舗: 3 行を消しました")), "{stats:?}");
    // where= で読まなかった値はそのまま。NULL に直した値は、バインド変数には入らない
    let (table, _, _) = run(&format!(
        "{head}STREAM bind.店舗 where=(value ^= '東京');\n   IF value = '福岡' THEN value = null;\n   ELSE value = value || '店';\n   UPDATE;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   c0 = ('東京' in (@店舗));\n   c1 = ('大阪店' in (@店舗));\n   c2 = ('福岡' in (@店舗));\n   OUTPUT t.r keep=(c0 c1 c2);\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["true|true|false"]);
    // 直した結果、前にある値と重なったら、バインド変数としては 1 つ
    let (table, _, _) = run(&format!("{head}STREAM bind.店舗;\n   value = '東京';\n   UPDATE;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   FOREACH v in (@店舗);\n      OUTPUT t.r keep=v;\n   END;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["東京"]);
    // 初期値の無い宣言: 空（列の形だけがある）。真偽値・日時も、宣言の型で持つ
    let (table, _, _) = run("BIND date 締め日 bool 済 = true datetime 時 = '2026-12-25 10:30:00'dt float 率;\nSTREAM bind.済;\n   OUTPUT t.r;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["true"]);
    // 書き方の誤り
    for (body, want) in [
        // sys.bind は無い（バインド変数の中身は、bind.名前）
        ("STREAM sys.bind; OUTPUT t.r; RUN;", "システム仮想データセット「sys.bind」はありません"),
        ("STREAM bind.無い; DELETE; RUN;", "バインド変数「無い」は宣言されていません"),
        ("STREAM bind.店舗; OUTPUT bind.店舗; RUN;", "bind.店舗 "),
        ("STREAM bind.店舗; GROUPBY bind.店舗 key=value; RUN;", "bind.店舗 "),
        ("STREAM sys.for keep=i rows=1; APPEND bind.店舗 keep=(i -> value); RUN;", "APPEND データセット; は、ステップの頭に書きます（ステップの中には書けません）"),
        ("STREAM bind.店舗 version=9; OUTPUT t.r; RUN;", "版 9 はありません"),
        ("STREAM bind.上限; value = 1001; UPDATE; RUN;\nSTREAM sys.for keep=i rows=1; x = @上限 + 'a'; OUTPUT t.r; RUN;", ""),
    ] {
        let err = run(&format!("{head}{body}")).await.expect_err(body);
        assert!(err.contains(want), "{body}\n→ {err}");
    }
    // bind は、予約のライブラリ
    let err = run("LIB bind '.';\nSTREAM sys.for keep=i rows=1; OUTPUT t.r; RUN;").await.unwrap_err();
    assert!(err.contains("bind ライブラリはバインド変数の置き場なので、LIB で定義できません"), "{err}");
}

/// 行を足すステップ（APPEND bind.名前; … INSERT; … RUN;。リファレンス 10.2・6章）
#[tokio::test(flavor = "multi_thread")]
async fn bind_に行を足す_insert() {
    let rows = |t: &str| rows(t).iter().map(|l| l.trim_matches('|').to_string()).collect::<Vec<_>>();
    let head = "BIND str 店舗 = ('東京' '大阪') float 率 ds 先 = a;\n";
    // 1 行を足す。列（value）の型は、宣言の型（実数の変数には、整数も入る）。足したステップが終わると、新しい版
    let (table, stats, _) = run(&format!(
        "{head}APPEND bind.店舗;\n   value = '札幌';\n   INSERT;\nRUN;\nAPPEND bind.率;\n   value = 2;\n   INSERT;\nRUN;\nSTREAM bind.店舗;\n   率 = @率;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["東京|2.0", "大阪|2.0", "札幌|2.0"]);
    assert!(stats.iter().any(|s| s.starts_with("INSERT bind.店舗: 1 行を足しました（版 2 ができます。前の版には、足した行はありません）")), "{stats:?}");
    assert!(stats.iter().any(|s| s.contains("バインド変数 @率 の値が変わりました")), "{stats:?}");
    // 何行も足す（FOREACH の中で INSERT）。bind.名前 の前の版には、足した行は無い
    let (table, _, _) = run(&format!(
        "{head}APPEND bind.店舗;\n   FOREACH sys.for keep=i rows=3;\n      value = '店' || str(i);\n      INSERT;\n   END;\nRUN;\nSTREAM bind.店舗 version=1;\n   個 = 0;\n   IF '店3' in (@店舗) THEN 個 = 1;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["東京|1", "大阪|1"]);
    // データセット型は、列の名前が dataset
    let (table, _, _) = run(&format!(
        "{head}STREAM sys.for keep=i rows=2; OUTPUT t.a; RUN;\nSTREAM sys.for keep=i rows=1; j = i + 10; OUTPUT t.b keep=(j -> i); RUN;\nAPPEND bind.先;\n   dataset = 'b';\n   INSERT;\nRUN;\nSTREAM t.@先;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["1", "2", "11"]);
    // 誤り
    for (body, want) in [
        ("APPEND bind.無い;\n   value = 'a';\n   INSERT;\nRUN;", "バインド変数「無い」は宣言されていません"),
        ("APPEND bind.率;\n   value = 'x';\n   INSERT;\nRUN;", ""),
        ("APPEND bind.先;\n   dataset = 'a/b';\n   INSERT;\nRUN;", "データセット名として使えません"),
    ] {
        let err = run(&format!("{head}{body}")).await.expect_err(body);
        assert!(err.contains(want), "{body}\n→ {err}");
    }
}

/// 足した値の数え方（もう在る値と NULL は数えない）・入れ替え・上限
#[tokio::test(flavor = "multi_thread")]
async fn bind_に値を足す() {
    let rows = |t: &str| rows(t).iter().map(|l| l.trim_matches('|').to_string()).collect::<Vec<_>>();
    let head = "BIND str 店舗 = ('東京' '大阪');\nBIND int 上限 = 100;\nBIND ds 先 = a;\n";
    // 今の値の後ろに足す。もう在る値と NULL は、バインド変数としては数えない。足したステップが終わると、新しい版
    let (table, stats, _) = run(&format!(
        "{head}APPEND bind.店舗;\n   FOREACH sys.for keep=i rows=4;\n      value = '店' || str(mod(i, 2));\n      IF i = 3 THEN value = '東京';\n      IF i = 4 THEN value = null;\n      INSERT;\n   END;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   c0 = ('東京' in (@店舗));\n   c1 = ('大阪' in (@店舗));\n   c2 = ('店1' in (@店舗));\n   c3 = ('店0' in (@店舗));\n   OUTPUT t.r keep=(c0 c1 c2 c3);\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["true|true|true|true"]);
    assert!(stats.iter().any(|s| s.contains("バインド変数 @店舗 の値が変わりました")), "{stats:?}");
    // もう在る値を足しても、バインド変数は変わらない（「値が変わりました」も出ない）
    let (table, stats, _) = run(&format!("{head}APPEND bind.店舗;\n   value = '東京';\n   INSERT;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   c0 = ('東京' in (@店舗));\n   c1 = ('大阪' in (@店舗));\n   OUTPUT t.r keep=(c0 c1);\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["true|true"]);
    assert!(!stats.iter().any(|s| s.contains("の値が変わりました")), "{stats:?}");
    // 入れ替え: 全部消してから足すと、足した値が1番目になる
    let (table, _, _) = run(&format!(
        "{head}STREAM bind.店舗;\n   DELETE;\nRUN;\nAPPEND bind.店舗;\n   FOREACH sys.for keep=i rows=2;\n      value = '新' || str(i);\n      INSERT;\n   END;\nRUN;\nSTREAM bind.店舗;\n   先頭 = @店舗;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["新1|新1", "新2|新1"]);
    // データセット型にも足せる（STREAM は全部を読む）
    let (table, _, _) = run(&format!(
        "{head}STREAM sys.for keep=i rows=2; OUTPUT t.a; RUN;\nSTREAM sys.for keep=i rows=1; j = i + 10; OUTPUT t.b keep=(j -> i); RUN;\nAPPEND bind.先;\n   dataset = 'b';\n   INSERT;\nRUN;\nSTREAM t.@先;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["1", "2", "11"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn 今の値を_bind_名前_で見る() {
    let rows = |t: &str| rows(t).iter().map(|l| l.trim_matches('|').to_string()).collect::<Vec<_>>();
    let head = "BIND str 店舗 = ('東京' '大阪' '福岡');\nBIND date 締め日 = '2026-12-25'd;\nBIND int 上限 = 100;\nBIND ds 先 = a;\n";
    // 値を、その型のまま読むのは、bind.名前（列は value。日付は日付のまま）。データセット型の列は dataset
    let (table, _, _) = run(&format!("{head}STREAM bind.締め日;\n   翌日 = value + 1;\n   OUTPUT t.r;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["2026-12-25|2026-12-26"]);
    let (table, _, _) = run(&format!("{head}STREAM bind.店舗 keep=value;\n   OUTPUT t.r;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["東京", "大阪", "福岡"]);
    let (table, _, _) = run(&format!("{head}STREAM bind.先;\n   OUTPUT t.r keep=dataset;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["a"]);
    // 名前を変える・where=・内側の FOREACH と LOOKUP
    let (table, _, _) = run(&format!(
        "{head}STREAM sys.for keep=i rows=2;\n   上限 = @上限;\n   FOREACH bind.店舗 keep=(value -> 店) where=(value ^= '大阪');\n      OUTPUT t.r;\n   END;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["1|100|東京", "1|100|福岡", "2|100|東京", "2|100|福岡"]);
    // 値は、ステップを始めるときのもの。入れ直した後のステップでは、新しい値。どんなバインド変数があるかは、sys.ds で見られる
    let (table, _, _) = run(&format!(
        "{head}STREAM bind.店舗;\n   DELETE;\nRUN;\nSTREAM bind.上限;\n   DELETE;\nRUN;\nAPPEND bind.店舗;\n   FOREACH sys.for keep=i rows=5;\n      value = 'x' || str(i);\n      IF i > 3 THEN INSERT;\n   END;\nRUN;\nSTREAM bind.店舗;\n   OUTPUT t.r;\nRUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["x4", "x5"]);
    let (table, _, _) = run(&format!("{head}STREAM sys.ds where=(library = 'bind') keep=(name dataset);\n   OUTPUT t.r;\nRUN;")).await.unwrap();
    assert_eq!(rows(&table), ["上限|bind.上限", "先|bind.先", "店舗|bind.店舗", "締め日|bind.締め日"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn 起動時の引数を_sys_args_で受け取る() {
    let body = "BIND str 月 = '2601';
BIND int 倍 = 1;
STREAM bind.月;
   LOOKUP sys.args keep=(value -> 渡された月) where=(name = '月');
   value = coalesce(渡された月, value);
   UPDATE;
RUN;
STREAM bind.倍;
   LOOKUP sys.args keep=(value -> 渡された倍) where=(name = '倍');
   value = coalesce(int(num(渡された倍)), value);
   UPDATE;
RUN;
STREAM sys.for keep=i rows=1;
   月 = @月;
   n = i * @倍;
   LOOKUP sys.args keep=(value -> 区分) where=(name = '区分');
   FOREACH sys.args keep=(name -> 名);
      数 += 1;
   END;
   OUTPUT t.o keep=(月 n 区分 数);
RUN;";
    // 渡したとき: その値が入る。rows= を書かなければ全部の行
    let (table, stats, _) = run_with(body, &[("月", "2612"), ("倍", "3"), ("区分", "月次")]).await.unwrap();
    assert_eq!(rows(&table), ["|2612|3|月次|3|"], "{table}");
    assert!(stats.iter().any(|s| s.starts_with("UPDATE bind.月（変えた列: value）: 1 行を更新しました")), "{stats:#?}");
    // 渡さないとき: 見つからないので、coalesce で今の値のまま（初期値が残る。バインド変数の版も増えない）
    let (table, stats, _) = run(body).await.unwrap();
    assert!(!stats.iter().any(|s| s.contains("の値が変わりました")), "{stats:#?}");
    assert_eq!(rows(&table), ["|2601|1|||"], "{table}");
    // INSERT は後ろに足すので、式の中の @月（1番目）は初期値のまま。全部の値は in ( ) で使う
    let (table, _, _) = run_with(
        "BIND str 月 = '2601'; APPEND bind.月; FOREACH sys.args keep=(name value); IF name = '月' THEN INSERT; END; RUN; STREAM sys.for keep=i rows=1; 月 = @月; 有 = 0; IF '2612' in (@月) THEN 有 = 1; OUTPUT t.o keep=(月 有); RUN;",
        &[("月", "2612")],
    )
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|2601|1|"], "{table}");
    // rows= で数を絞れる
    let (table, _, _) = run_with("STREAM sys.args rows=1; OUTPUT t.o; RUN;", &[("a", "1"), ("b", "")]).await.unwrap();
    assert_eq!(rows(&table), ["|a|1|"], "{table}");
}

#[tokio::test(flavor = "multi_thread")]
async fn データセットの一覧を_sys_datasets_で受け取る() {
    // 一覧は、ステップを始めるときの中身（前のステップで書いたものが入る）。work は最後
    let (table, stats, _) = run(&format!(
        "{DATA}BIND ds 対象 = (a);
STREAM sys.for keep=i rows=1; OUTPUT work.w; RUN;
APPEND bind.対象;
   FOREACH sys.ds where=(library = 't' and name ^= 'n') keep=(name -> dataset);
      INSERT;
   END;
RUN;
STREAM sys.ds where=(library = 't' and name ^= 'n' or library = 'work');
   大きい = (size > 0 and year(datepart(modified)) >= 2026);
   OUTPUT t.一覧 keep=(library name dataset 大きい);
RUN;"
    ))
    .await
    .unwrap();
    assert_eq!(rows(&table), ["|t|a|t.a|true|", "|t|b|t.b|true|", "|work|w|work.w|true|"], "{table}");
    assert!(stats.iter().any(|s| s.contains("バインド変数 @対象 の値が変わりました")), "{stats:#?}");
}
