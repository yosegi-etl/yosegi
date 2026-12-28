//! UPDATE 文（Parquet の行の更新。版つき。リファレンス 17章）
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use etl_engine::exec::{run, RunOptions};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse;

/// 元の行: 番号 1〜6
async fn base(dir: &str) {
    let ctx = SessionContext::new();
    ctx.sql("SELECT column1 AS 番号, column2 AS 状態, column3 AS 額 FROM (VALUES (1, '未', 10), (2, '未', 20), (3, '済', 30), (4, '未', 40), (5, '済', 50), (6, '未', 60))")
        .await
        .unwrap()
        .write_parquet(&format!("{dir}/売上.parquet"), DataFrameWriteOptions::new().with_single_file_output(true), None)
        .await
        .unwrap();
}

/// ステップを1つ動かして、統計の文をつないで返す
async fn step(dir: &str, body: &str) -> Result<String, String> {
    let src = format!("LIB_W t '{dir}';\n{body}");
    let program = parse(&src).map_err(|e| e.to_string())?;
    let result = run(&program, &RunOptions::default()).await.map_err(|e| e.to_string())?;
    Ok(result.stats.iter().map(|s| s.text.clone()).collect::<Vec<_>>().join("\n"))
}

/// ファイルを DataFusion のふつうの読み方で読む（＝ほかの道具から見える姿）。「番号:状態:額」を番号の順に
async fn plain(dir: &str, name: &str) -> String {
    let ctx = SessionContext::new();
    let df = ctx.read_parquet(format!("{dir}/{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
    let batches = df.sort(vec![col("番号").sort(true, true)]).unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in &batches {
        for r in 0..b.num_rows() {
            let cell = |c: usize| if b.column(c).is_null(r) { "NULL".to_string() } else { datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap() };
            out.push((0..b.num_columns()).map(cell).collect::<Vec<_>>().join(":"));
        }
    }
    out.join(" ")
}

/// このエンジンで読んだ姿（写しを作って、それを読む）
async fn seen(dir: &str, option: &str) -> String {
    step(dir, &format!("STREAM t.売上 {option};\n  OUTPUT t.写し;\nRUN;")).await.unwrap();
    plain(dir, "写し").await
}

const BASE: &str = "1:未:10 2:未:20 3:済:30 4:未:40 5:済:50 6:未:60";

#[tokio::test(flavor = "multi_thread")]
async fn update_で行を更新する() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    // このエンジンで書いたファイルにする（ふだん更新するのは、このエンジンで書いたファイル）
    std::fs::rename(tmp.path().join("売上.parquet"), tmp.path().join("元.parquet")).unwrap();
    step(&dir, "STREAM t.元;\n  OUTPUT t.売上;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, BASE);

    // 版 2: 条件に合う行（2・4・6 行目）の 状態 と 額 を変える
    let stats = step(&dir, "STREAM t.売上 where=(状態 = '未' and 額 >= 20);\n  状態 = '済';\n  額 = 額 + 1;\n  UPDATE;\nRUN;").await.unwrap();
    assert!(stats.contains("UPDATE t.売上（変えた列: 状態 額）: 3 行を更新しました（版 2 ができます。前の版の行は、そのまま残ります）"), "{stats}");
    const V2: &str = "1:未:10 2:済:21 3:済:30 4:済:41 5:済:50 6:済:61";
    assert_eq!(seen(&dir, "").await, V2);
    // ほかの道具から見える姿は、元のまま（行の数も）
    assert_eq!(plain(&dir, "売上").await, BASE);
    // 条件は、更新した後の値で見る
    assert_eq!(seen(&dir, "where=(状態 = '未')").await, "1:未:10");
    assert_eq!(seen(&dir, "where=(額 = 21 or 額 = 20)").await, "2:済:21");

    // 版 3: STREAM に keep= があってもよい。IF の中にも書ける。NULL にも変えられる。ほかの OUTPUT に、行番号は出ない。
    // UPDATE を通った行は、そこで終わり（後ろの OUTPUT には来ない）
    let stats = step(&dir, "STREAM t.売上 keep=(番号 額);\n  IF 番号 = 3 THEN 額 = NULL;\n  ELSE 額 = 額 * 2;\n  IF 番号 <= 3 THEN UPDATE;\n  OUTPUT t.全部;\nRUN;").await.unwrap();
    assert!(stats.contains("3 行を更新しました（版 3"), "{stats}");
    assert_eq!(plain(&dir, "全部").await, "4:82 5:100 6:122");
    const V3: &str = "1:未:20 2:済:42 3:済:NULL 4:済:41 5:済:50 6:済:61";
    assert_eq!(seen(&dir, "").await, V3);
    // parallel=rowgroup と書いても読める（Row Group が 1 個なので、分けずに読む。最後の列は、並列の領域の番号）
    assert_eq!(seen(&dir, "parallel=rowgroup").await, V3.split(' ').map(|r| format!("{r}:1")).collect::<Vec<_>>().join(" "));

    // 版を選んで読む: その時点の姿。last は最新
    assert_eq!(seen(&dir, "version=1").await, BASE);
    assert_eq!(seen(&dir, "version=2").await, V2);
    assert_eq!(seen(&dir, "version=3 where=(額 > 45)").await, "5:済:50 6:済:61");
    assert_eq!(seen(&dir, "version=last").await, V3);
    for (option, want) in [("version=4", "版 4 はありません（ある版は 1 〜 3）"), ("version=0", "version= には、版の番号（1 から）か last を書きます"), ("version=前", "version= には")] {
        let e = step(&dir, &format!("STREAM t.売上 {option};\n  OUTPUT t.写し;\nRUN;")).await.err().unwrap_or_default();
        assert!(e.contains(want), "「{want}」が無い: {e}");
    }
    let e = step(&dir, "STREAM t.売上 version=2;\n  額 = 0;\n  UPDATE;\nRUN;").await.err().unwrap_or_default();
    assert!(e.contains("前の版を読みながら、UPDATE・DELETE はできません"), "{e}");
    let e = step(&dir, "STREAM sys.for keep=i rows=2 version=1;\n  OUTPUT t.写し;\nRUN;").await.err().unwrap_or_default();
    assert!(e.contains("版を選んで読めるのは、手元の Parquet のデータセットだけです"), "{e}");
    // エディタで開いたときも、最新の姿（条件も、更新した後の値で見る）
    let stop = std::sync::atomic::AtomicBool::new(false);
    let view = etl_engine::view::view_output(&tmp.path().join("売上.parquet"), Some("状態 = '済'"), 100, &stop).map_err(|e| e.to_string()).unwrap();
    assert_eq!((view.index.len(), view.matched, view.total), (5, 5, 6));

    // 変える行が無ければ、版は増えない
    let stats = step(&dir, "STREAM t.売上 where=(番号 > 100);\n  額 = 0;\n  UPDATE;\nRUN;").await.unwrap();
    assert!(stats.contains("0 行を更新しました（変える行が無かったので、版は増えません）"), "{stats}");
    assert_eq!(etl_engine::update::list_of(&tmp.path().join("売上.parquet")).unwrap().iter().map(|u| (u.version, u.rows)).collect::<Vec<_>>(), [(2, 3), (3, 3)]);

    // LOOKUP で引いても、更新した後の値
    let stats = step(&dir, "STREAM t.売上 keep=番号 where=(番号 = 2);\n  LOOKUP t.売上 key=番号 keep=(額 -> 引いた額);\n  OUTPUT t.引いた;\nRUN;").await.unwrap();
    assert_eq!(plain(&dir, "引いた").await, "2:42", "{stats}");

    // 行を足しても（ほかのデータセットの行を FOREACH で読んで INSERT。版 4）、更新分は残る
    step(&dir, "STREAM t.売上 where=(番号 = 1);\n  番号 = 7;\n  OUTPUT t.足す分;\nRUN;").await.unwrap();
    step(&dir, "APPEND t.売上;\n  FOREACH t.足す分 keep=(番号 状態 額);\n    INSERT;\n  END;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, format!("{V3} 7:未:20"));
    assert_eq!(plain(&dir, "売上").await, format!("{BASE} 7:未:20"));
    // 足した行も、更新できる（版 5）
    step(&dir, "STREAM t.売上 where=(番号 = 7);\n  状態 = '済';\n  UPDATE;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, format!("{V3} 7:済:20"));

    // OUTPUT で書き直すと、今の姿が元の行になり、版は無くなる
    step(&dir, "STREAM t.売上;\n  OUTPUT t.売上;\nRUN;").await.unwrap();
    assert_eq!(plain(&dir, "売上").await, format!("{V3} 7:済:20"));
    assert_eq!(etl_engine::update::list_of(&tmp.path().join("売上.parquet")).unwrap(), []);
}

#[tokio::test(flavor = "multi_thread")]
async fn update_のエラー() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    std::fs::write(tmp.path().join("読むだけ.txt"), "").unwrap();
    for (body, want) in [
        ("STREAM t.売上;\n  UPDATE t.売上;\nRUN;", "UPDATE に、出力先は書きません"),
        ("STREAM t.売上;\n  UPDATE key=番号;\nRUN;", "UPDATE に key= は書けません"),
        ("STREAM t.売上;\n  額 = 0;\n  UPDATE keep=額;\nRUN;", "UPDATE に keep= は書けません"),
        ("STREAM t.売上;\n  UPDATE;\nRUN;", "変える列がありません"),
        ("STREAM t.売上;\n  額 = 0;\n  UPDATE drop=額;\nRUN;", "変える列がありません"),
        ("STREAM t.売上;\n  額 = 0;\n  UPDATE drop=無い;\nRUN;", "列「無い」が、データセットにありません（ある列: 番号, 状態, 額）"),
        ("STREAM t.売上 keep=番号;\n  IF 番号 = 1 THEN 額 = 0;\n  UPDATE;\nRUN;", "列「額」に値を入れていますが、STREAM で読んでいません"),
        ("STREAM t.売上:;\n  UPDATE;\nRUN;", "STREAM で読むデータセットが1つのときだけ"),
        ("STREAM sys.for keep=i rows=3;\n  UPDATE;\nRUN;", "sys.for は仮想データセットなので、更新できません"),
        ("STREAM t.売上;\n  新 = 1;\n  UPDATE;\nRUN;", "変える列がありません"),
        ("STREAM t.売上 keep=(番号 状態 -> s);\n  番号 = s;\n  UPDATE;\nRUN;", "変数「番号」（整数）に文字列の値は代入できません"),
        ("STREAM t.売上;\n  額 = 0;\n  UPDATE;\n  OUTPUT t.売上;\nRUN;", "OUTPUT で置き換えながら、UPDATE はできません"),
    ] {
        let e = step(&dir, body).await.err().unwrap_or_default();
        assert!(e.contains(want), "「{want}」が無い: {e}");
    }
    // 読むだけのライブラリのデータセットは、更新できない
    let src = format!("LIB t '{dir}';\nSTREAM t.売上;\n  額 = 0;\n  UPDATE;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(e.contains("LIB_W"), "{e}");
    // LIVE; のステップでは、使えない
    let e = step(&dir, "BIND ds 対象 = (売上);\nSTREAM t.@対象;\n  UPDATE;\nLIVE;").await.err().unwrap_or_default();
    assert!(e.contains("LIVE; のステップでは、読んでいるデータセットを直せません"), "{e}");
    // データセット型のバインド変数に 2 個入っているときは、直すことも、版を選ぶこともできない
    std::fs::copy(tmp.path().join("売上.parquet"), tmp.path().join("売上2.parquet")).unwrap();
    for (body, want) in [
        ("BIND ds 対象 = (売上 売上2);\nSTREAM t.@対象;\n  額 = 0;\n  UPDATE;\nRUN;", "UPDATE・DELETE で直せるのは、STREAM で読むデータセットが 1 つのときだけです（バインド変数に 2 個入っています）"),
        ("BIND ds 対象 = (売上 売上2);\nSTREAM t.@対象 version=1;\n  OUTPUT work.x;\nRUN;", "version= で版を選べるのは、STREAM で読むデータセットが 1 つのときだけです（バインド変数に 2 個入っています）"),
    ] {
        let e = step(&dir, body).await.err().unwrap_or_default();
        assert!(e.contains(want), "「{want}」が無い: {e}");
    }
    // どれも、ファイルを変えていない
    assert_eq!(plain(&dir, "売上").await, BASE);
    assert_eq!(etl_engine::update::list_of(&tmp.path().join("売上.parquet")).unwrap(), []);
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_で行を消す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    let file = tmp.path().join("売上.parquet");

    // 版 2: 条件に合う行（3・5 行目）を消す
    let stats = step(&dir, "STREAM t.売上;\n  IF 状態 = '済' THEN DELETE;\nRUN;").await.unwrap();
    assert!(stats.contains("DELETE t.売上: 2 行を消しました（版 2 ができます。消した行は、前の版には残ります）"), "{stats}");
    const V2: &str = "1:未:10 2:未:20 4:未:40 6:未:60";
    assert_eq!(seen(&dir, "").await, V2);
    assert_eq!(seen(&dir, "where=(額 >= 40)").await, "4:未:40 6:未:60");
    // 前の版には残る。ほかの道具から見える姿も、元のまま
    assert_eq!(seen(&dir, "version=1").await, BASE);
    assert_eq!(plain(&dir, "売上").await, BASE);
    // LOOKUP でも、消した行は見つからない
    step(&dir, "STREAM t.売上 version=1 keep=番号;\n  LOOKUP t.売上 key=番号 keep=(額 -> 引いた額) in=有;\n  IF 有 = 1 THEN OUTPUT t.引いた;\nRUN;").await.unwrap();
    assert_eq!(plain(&dir, "引いた").await, "1:10 2:20 4:40 6:60");

    // 版 3: 更新。版 4: 更新した行を消す（WHERE で読む行を絞ってもよい。消す前に、ほかの OUTPUT に控えられる）
    step(&dir, "STREAM t.売上 where=(番号 <= 2);\n  額 = 額 + 5;\n  UPDATE;\nRUN;").await.unwrap();
    let stats = step(&dir, "STREAM t.売上 where=(額 = 15);\n  OUTPUT t.消した;\n  DELETE;\nRUN;").await.unwrap();
    assert!(stats.contains("1 行を消しました（版 4"), "{stats}");
    assert_eq!(plain(&dir, "消した").await, "1:未:15");
    assert_eq!(seen(&dir, "").await, "2:未:25 4:未:40 6:未:60");
    assert_eq!(seen(&dir, "version=3").await, "1:未:15 2:未:25 4:未:40 6:未:60");
    assert_eq!(seen(&dir, "version=2").await, V2);
    // エディタで開いたときも、消した行は出ない
    let stop = std::sync::atomic::AtomicBool::new(false);
    let view = etl_engine::view::view_output(&file, None, 100, &stop).map_err(|e| e.to_string()).unwrap();
    assert_eq!((view.index.len(), view.total), (3, 3));
    // 消す行が無ければ、版は増えない
    let stats = step(&dir, "STREAM t.売上 where=(番号 > 100);\n  DELETE;\nRUN;").await.unwrap();
    assert!(stats.contains("0 行を消しました（消す行が無かったので、版は増えません）"), "{stats}");
    assert_eq!(etl_engine::update::list_of(&file).unwrap().iter().map(|u| (u.version, u.rows, u.deleted)).collect::<Vec<_>>(), [(2, 2, true), (3, 2, false), (4, 1, true)]);

    // 書けない形。読んでいるデータセットへの OUTPUT とは、混ぜられない。APPEND は、ステップの頭に書く文
    for (body, want) in [
        ("STREAM t.売上;\n  DELETE t.売上;\nRUN;", "DELETE には、何も付けません"),
        ("STREAM t.売上:;\n  DELETE;\nRUN;", "STREAM で読むデータセットが1つのときだけ"),
        ("STREAM sys.for keep=i rows=3;\n  DELETE;\nRUN;", "sys.for は仮想データセットなので、更新できません"),
        ("STREAM t.売上;\n  IF 番号 = 2 THEN DELETE;\n  OUTPUT t.売上;\nRUN;", "OUTPUT で置き換えながら、DELETE はできません"),
        ("STREAM t.売上;\n  DELETE;\n  APPEND t.売上;\nRUN;", "APPEND データセット; は、ステップの頭に書きます"),
        ("STREAM t.売上 version=2;\n  DELETE;\nRUN;", "前の版を読みながら、UPDATE・DELETE はできません"),
    ] {
        let e = step(&dir, body).await.err().unwrap_or_default();
        assert!(e.contains(want), "「{want}」が無い: {e}");
    }
    let src = format!("LIB t '{dir}';\nSTREAM t.売上;\n  DELETE;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(e.contains("LIB_W"), "{e}");
    assert_eq!(seen(&dir, "").await, "2:未:25 4:未:40 6:未:60");

    // OUTPUT で書き直すと、消した行は本当に無くなり、版も無くなる
    step(&dir, "STREAM t.売上;\n  OUTPUT t.売上;\nRUN;").await.unwrap();
    assert_eq!(plain(&dir, "売上").await, "2:未:25 4:未:40 6:未:60");
    assert_eq!(etl_engine::update::list_of(&file).unwrap(), []);
}

/// UPDATE と DELETE は、その行の処理をそこで終えて、次の行に移る。だから、1つのステップに混ぜて書ける（1つの行は、どちらか1回だけ）
#[tokio::test(flavor = "multi_thread")]
async fn update_と_delete_を条件で分ける() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    let file = tmp.path().join("売上.parquet");
    let stats = step(&dir, "STREAM t.売上;\n  IF 状態 = '済' THEN DELETE;\n  額 = 額 + 1;\n  IF 番号 <= 2 THEN UPDATE;\n  OUTPUT t.残り;\nRUN;").await.unwrap();
    // 消した行（3・5）は、額 = 額 + 1 にも UPDATE にも来ない。更新した行（1・2）は、OUTPUT に来ない
    assert!(stats.contains("DELETE t.売上: 2 行を消しました（版 2 ができます"), "{stats}");
    assert!(stats.contains("UPDATE t.売上（変えた列: 額）: 2 行を更新しました（版 2 ができます"), "{stats}");
    assert_eq!(plain(&dir, "残り").await, "4:未:41 6:未:61");
    assert_eq!(seen(&dir, "").await, "1:未:11 2:未:21 4:未:40 6:未:60");
    // 1つのステップの更新と削除は、同じ1つの版になる
    let mut listed: Vec<(u32, u64, bool)> = etl_engine::update::list_of(&file).unwrap().iter().map(|u| (u.version, u.rows, u.deleted)).collect();
    listed.sort();
    assert_eq!(listed, [(2, 2, false), (2, 2, true)]);
    assert_eq!(seen(&dir, "version=1").await, BASE);
    assert_eq!(seen(&dir, "version=2").await, "1:未:11 2:未:21 4:未:40 6:未:60");
    // 次のステップは、版 3。片方だけに行が来ても、版は 1 つ増える。繰り返しの中の UPDATE も、その行をそこで終える
    let stats = step(&dir, "STREAM t.売上;\n  IF 番号 = 100 THEN DELETE;\n  FOREACH j in (1 .. 3);\n    額 = 額 + j;\n    IF j = 2 THEN UPDATE;\n  END;\n  OUTPUT t.来ない;\nRUN;").await.unwrap();
    assert!(stats.contains("4 行を更新しました（版 3"), "{stats}");
    assert!(stats.contains("0 行を消しました"), "{stats}");
    assert_eq!(seen(&dir, "").await, "1:未:14 2:未:24 4:未:43 6:未:63");
    assert_eq!(plain(&dir, "来ない").await, "");
    // 途中でエラーになったら、どちらも繋がない
    let len = std::fs::metadata(&file).unwrap().len();
    let e = step(&dir, "STREAM t.売上;\n  IF 番号 = 1 THEN DELETE;\n  新 = 1;\n  UPDATE;\nRUN;").await.err().unwrap_or_default();
    assert!(e.contains("変える列がありません"), "{e}");
    assert_eq!(std::fs::metadata(&file).unwrap().len(), len);
    step(&dir, "STREAM t.売上 where=(番号 = 6);\n  DELETE;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, "1:未:14 2:未:24 4:未:43");
    // drop= の違う UPDATE を、1つのステップにいくつも書ける（1つの行は、どれか1つにだけ当たる。合わせて1つの版）
    let stats = step(&dir, "STREAM t.売上;\n  IF 番号 = 1 THEN do;\n    状態 = '済';\n    UPDATE drop=額;\n  END;\n  IF 番号 = 2 THEN do;\n    額 = 0;\n    状態 = '変えない';\n    UPDATE drop=状態;\n  END;\n  状態 = '両';\n  額 = 額 + 1;\n  UPDATE;\nRUN;").await.unwrap();
    assert!(stats.contains("UPDATE t.売上（変えた列: 状態）: 1 行を更新しました"), "{stats}");
    assert!(stats.contains("UPDATE t.売上（変えた列: 額）: 1 行を更新しました"), "{stats}");
    assert_eq!(seen(&dir, "").await, "1:済:14 2:未:0 4:両:44");
    let listed = etl_engine::update::list_of(&file).unwrap();
    let last = listed.last().unwrap().version;
    let mut columns: Vec<String> = listed.iter().filter(|u| u.version == last).map(|u| u.columns.join("+")).collect();
    columns.sort();
    assert_eq!(columns, ["状態", "状態+額", "額"]);
    assert_eq!(seen(&dir, &format!("version={}", last - 1)).await, "1:未:14 2:未:24 4:未:43");
}

/// 更新分のあるファイルでも、更新が当たっていない Row Group は、条件と統計で読み飛ばす。parallel=rowgroup でも読める
#[tokio::test(flavor = "multi_thread")]
async fn 更新のあるファイルの読み飛ばしと並列() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // Row Group 3 個（番号 1・2 / 3・4 / 5・6）
    let mut options = datafusion::config::TableParquetOptions::default();
    options.global.max_row_group_size = 2;
    SessionContext::new()
        .sql("SELECT column1 AS 番号, column2 AS 状態, column3 AS 額 FROM (VALUES (1, '未', 10), (2, '未', 20), (3, '済', 30), (4, '未', 40), (5, '済', 50), (6, '未', 60))")
        .await
        .unwrap()
        .write_parquet(&format!("{dir}/売上.parquet"), DataFrameWriteOptions::new().with_single_file_output(true), Some(options))
        .await
        .unwrap();
    assert_eq!(etl_engine::update::Source::open(&tmp.path().join("売上.parquet"), None, false).unwrap().row_groups(), 3);
    // 並列の領域の番号（最後の列）を落とす
    let regionless = |s: String| s.split(' ').map(|r| r.rsplit_once(':').map_or(r, |(a, _)| a).to_string()).collect::<Vec<_>>().join(" ");
    // 1 行目の額を 55 に（最初の Row Group の統計は 10〜20 のまま）
    step(&dir, "STREAM t.売上 where=(番号 = 1);\n  額 = 55;\n  UPDATE;\nRUN;").await.unwrap();
    // 額 >= 50: 最初の Row Group は統計では外れるが、額に更新が当たっているので読む。2 つ目（30・40）は読み飛ばす
    assert_eq!(seen(&dir, "where=(額 >= 50)").await, "1:未:55 5:済:50 6:未:60");
    assert_eq!(regionless(seen(&dir, "parallel=rowgroup where=(額 >= 50)").await), "1:未:55 5:済:50 6:未:60");
    let stats = step(&dir, "STREAM t.売上 parallel=rowgroup where=(額 >= 50);\n  OUTPUT t.写し;\nRUN;").await.unwrap();
    assert!(stats.contains("Row Group 3 個") && stats.contains("で 1 個を読み飛ばし"), "{stats}");
    // 統計に、重ねた更新分の行の数が出る（前の版を読むときは、その版までの分。版 1 なら出ない）
    assert!(stats.contains("t.売上: 版 2 の姿を読みました（更新分 1 行 を、元の行に重ねます）"), "{stats}");
    let stats = step(&dir, "STREAM t.売上 version=1;\n  OUTPUT t.写し;\nRUN;").await.unwrap();
    assert!(!stats.contains("の姿を読みました"), "{stats}");
    // 番号 >= 5: 番号には更新が無いので、最初の Row Group も読み飛ばす
    let stats = step(&dir, "STREAM t.売上 parallel=rowgroup where=(番号 >= 5);\n  OUTPUT t.写し;\nRUN;").await.unwrap();
    assert!(stats.contains("で 2 個を読み飛ばし"), "{stats}");
    assert_eq!(regionless(plain(&dir, "写し").await), "5:済:50 6:未:60");
    assert_eq!(seen(&dir, "where=(番号 >= 5)").await, "5:済:50 6:未:60");
    // 条件が無ければ、全部の行（更新を重ねた姿）
    assert_eq!(regionless(seen(&dir, "parallel=rowgroup").await), "1:未:55 2:未:20 3:済:30 4:未:40 5:済:50 6:未:60");
    // parallel=rowgroup で読みながら、更新と削除もできる（行番号は、ファイルの中の番号のまま）
    let stats = step(&dir, "STREAM t.売上 parallel=rowgroup where=(額 >= 40);\n  IF 番号 = 4 THEN DELETE;\n  額 = 額 + 1;\n  UPDATE;\nRUN;").await.unwrap();
    assert!(stats.contains("3 行を更新しました（版 3") && stats.contains("1 行を消しました"), "{stats}");
    assert_eq!(seen(&dir, "").await, "1:未:56 2:未:20 3:済:30 5:済:51 6:未:61");
    assert_eq!(regionless(seen(&dir, "parallel=rowgroup where=(額 > 50)").await), "1:未:56 5:済:51 6:未:61");
    assert_eq!(seen(&dir, "version=1").await, "1:未:10 2:未:20 3:済:30 4:未:40 5:済:50 6:未:60");
    let stats = step(&dir, "STREAM t.売上 keep=番号;\n  LOOKUP t.売上 key=番号 keep=(額 -> 引いた額);\n  OUTPUT t.写し;\nRUN;").await.unwrap();
    assert_eq!(stats.matches("版 3 の姿を読みました（更新分 4 行・削除 1 行 を、元の行に重ねます）").count(), 1, "{stats}");

    // エディタ: プロパティに版が出る。行数は、消した行を除く。版を選んで開ける
    let src = format!("LIB_W t '{dir}';\n");
    let places = etl_engine::language::Places { base: tmp.path(), work: None };
    let p = etl_engine::language::properties(&src, places, "t.売上").unwrap();
    assert_eq!(p.rows, Some(5));
    let versions: Vec<(u32, u64, u64, String)> = p.versions.iter().map(|v| (v.version, v.updated, v.deleted, v.columns.join("+"))).collect();
    assert_eq!(versions, [(2, 1, 0, "額".to_string()), (3, 3, 1, "額".to_string())]);
    assert!(p.notes.iter().any(|n| n.contains("消した行（1 行）を除いた数")), "{:?}", p.notes);
    let sizes = etl_engine::language::sizes(&src, etl_engine::language::Places { base: tmp.path(), work: None }, "t");
    assert_eq!(sizes.iter().find(|s| s.name == "売上").map(|s| s.rows), Some(5));
    let file = tmp.path().join("売上.parquet");
    let stop = std::sync::atomic::AtomicBool::new(false);
    let count = |version| etl_engine::view::view_version(&file, version, None, 100, &stop).map(|v| v.total);
    assert_eq!(count(None), Ok(5));
    assert_eq!(count(Some(1)), Ok(6));
    assert_eq!(count(Some(2)), Ok(6));
    assert_eq!(count(Some(3)), Ok(5));
    assert!(count(Some(4)).unwrap_err().contains("版 4 はありません"));
    let v = etl_engine::view::view_version(&file, Some(2), Some("額 = 55"), 100, &stop).unwrap();
    assert_eq!((v.matched, v.total), (1, 6));
}

/// APPEND データセット; … INSERT; … RUN;（行を足すステップ。リファレンス 17.9）
#[tokio::test(flavor = "multi_thread")]
async fn insert_で行を足す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    std::fs::rename(tmp.path().join("売上.parquet"), tmp.path().join("元.parquet")).unwrap();
    step(&dir, "STREAM t.元;\n  OUTPUT t.売上;\nRUN;").await.unwrap();

    // 版 2: 1 行を足す。PDV は、足す先と同じ列の、空の 1 行から始まる（入れなかった列は NULL）
    let stats = step(&dir, "APPEND t.売上;\n  番号 = 7;\n  状態 = '新';\n  INSERT;\nRUN;").await.unwrap();
    assert!(stats.contains("INSERT t.売上: 1 行を足しました（版 2 ができます。前の版には、足した行はありません）"), "{stats}");
    assert!(!stats.contains("_append_") && !stats.contains("行処理"), "{stats}");
    assert_eq!(seen(&dir, "").await, format!("{BASE} 7:新:NULL"));
    // 前の版には、足した行は無い
    assert_eq!(seen(&dir, "version=1").await, BASE);
    // ほかの道具からも、足した行は見える（ふつうの Row Group として入っている）
    assert_eq!(plain(&dir, "売上").await, format!("{BASE} 7:新:NULL"));
    // 空の 1 行の置き場は、残らない
    assert!(!std::fs::read_dir(tmp.path()).unwrap().flatten().any(|e| e.file_name().to_string_lossy().contains("_append_")));

    // 版 3: 何行も足す（FOREACH の中で INSERT）。INSERT の後も、PDV はそのまま（OUTPUT と同じ。入れた値は、次の行に引き継ぐ）。足す先に無い変数は、作業用
    let stats = step(
        &dir,
        "APPEND t.売上;\n  FOREACH sys.for keep=(i -> n) rows=3;\n    番号 = n + 7;\n    IF n = 1 THEN 状態 = '一';\n    額 = n * 100;\n    IF n ^= 3 THEN INSERT;\n  END;\nRUN;",
    )
    .await
    .unwrap();
    assert!(stats.contains("INSERT t.売上: 2 行を足しました（版 3 ができます"), "{stats}");
    assert_eq!(seen(&dir, "").await, format!("{BASE} 7:新:NULL 8:一:100 9:一:200"));
    assert_eq!(seen(&dir, "version=2").await, format!("{BASE} 7:新:NULL"));

    // 版 4: 足した行も、UPDATE・DELETE できる。前の版を読むと、足す前・直す前の姿
    step(&dir, "STREAM t.売上;\n  IF 番号 = 8 THEN DELETE;\n  IF 番号 = 9 THEN 額 = 999;\n  IF 番号 = 9 THEN UPDATE;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, format!("{BASE} 7:新:NULL 9:一:999"));
    assert_eq!(seen(&dir, "version=3").await, format!("{BASE} 7:新:NULL 8:一:100 9:一:200"));
    assert_eq!(seen(&dir, "version=1").await, BASE);
    // 版 5: さらに足す。版 4 を読むと、直した後・足す前
    step(&dir, "APPEND t.売上;\n  番号 = 10;\n  INSERT;\nRUN;").await.unwrap();
    assert_eq!(seen(&dir, "").await, format!("{BASE} 7:新:NULL 9:一:999 10:NULL:NULL"));
    assert_eq!(seen(&dir, "version=4").await, format!("{BASE} 7:新:NULL 9:一:999"));

    // INSERT を 1 度も通らなければ、1 行も足さず、版も増えない
    let stats = step(&dir, "APPEND t.売上;\n  番号 = 11;\n  IF 番号 > 99 THEN INSERT;\nRUN;").await.unwrap();
    assert!(stats.contains("INSERT t.売上: 0 行を足しました（足す行が無かったので、版は増えません）"), "{stats}");
    let err = step(&dir, "STREAM t.売上 version=6;\n  OUTPUT t.写し;\nRUN;").await.unwrap_err();
    assert!(err.contains("版 6 はありません（ある版は 1 〜 5）"), "{err}");

    // INSERT は、イテレーションを終えない（UPDATE・DELETE と違う）。INSERT; INSERT; で、同じ行が 2 行入る。間で値を変えれば、違う行
    let stats = step(&dir, "APPEND t.売上;\n  番号 = 20;\n  INSERT;\n  INSERT;\n  額 = 5;\n  INSERT;\nRUN;").await.unwrap();
    assert!(stats.contains("INSERT t.売上: 3 行を足しました（版 6 ができます"), "{stats}");
    assert_eq!(seen(&dir, "").await, format!("{BASE} 7:新:NULL 9:一:999 10:NULL:NULL 20:NULL:NULL 20:NULL:NULL 20:NULL:5"));
    assert_eq!(seen(&dir, "version=5").await, format!("{BASE} 7:新:NULL 9:一:999 10:NULL:NULL"));

    // INSERT が無いステップは、実行しない
    let stats = step(&dir, "APPEND t.売上;\n  番号 = 1;\nRUN;").await.unwrap();
    assert!(stats.contains("APPEND t.売上: このステップは、外に残すものが無いので実行しませんでした（INSERT がありません）"), "{stats}");

    // 誤り
    for (body, want) in [
        ("APPEND t.無い;\n  x = 1;\n  INSERT;\nRUN;", "データセットが、まだありません"),
        ("STREAM t.売上;\n  INSERT;\nRUN;", "INSERT は、APPEND データセット; で始めたステップの中に書きます"),
        ("APPEND t.売上 keep=番号;\n  INSERT;\nRUN;", "APPEND データセット の後には、; を書きます"),
        ("APPEND t.売上;\n  INSERT t.売上;\nRUN;", "INSERT には、何も付けません"),
        ("APPEND t.売上;\n  番号 = 'x';\n  INSERT;\nRUN;", ""),
        ("APPEND t.売上;\n  番号 = 1;\n  INSERT;\nLIVE;", "RUN; で閉じます"),
        ("APPEND sys.for;\n  i = 1;\n  INSERT;\nRUN;", "Parquet のデータセット（手元と S3。HIVE のライブラリのものも）・CSV・DB の表だけです"),
        ("APPEND _NULL_;\n  INSERT;\nRUN;", "_NULL_ にはできません"),
    ] {
        let err = step(&dir, body).await.expect_err(body);
        assert!(err.contains(want), "{body}\n→ {err}");
    }
}

/// UPDATE; は、ステップの中で値を入れた列だけを変える。drop= の列は変えない。データセットに無い変数（計算の途中の値）は、関係ない
#[tokio::test(flavor = "multi_thread")]
async fn 値を入れた列を更新する() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    base(&dir).await;
    let before = seen(&dir, "").await;
    // 途中の変数「倍」は、列ではないので書かない。値を入れていない列（番号・状態）も書かない
    let stats = step(&dir, "STREAM t.売上 where=(番号 = 1);\n  倍 = 額 * 2;\n  額 = 倍;\n  UPDATE;\nRUN;").await.unwrap();
    assert!(stats.contains("UPDATE t.売上（変えた列: 額）: 1 行を更新しました"), "{stats}");
    let first = seen(&dir, "").await;
    assert_eq!(first.split(' ').next(), Some("1:未:20"), "{before} -> {first}");
    // 条件で値を入れなかった行は、今の値のまま（読む列は、自動で足りる）
    step(&dir, "STREAM t.売上 where=(番号 <= 2);\n  IF 番号 = 2 THEN 状態 = '保留';\n  額 = 1;\n  UPDATE drop=額;\nRUN;").await.unwrap();
    let second = seen(&dir, "").await;
    assert_eq!(second.split(' ').take(2).collect::<Vec<_>>(), ["1:未:20", "2:保留:20"], "{second}");
    // STREAM の keep= で付け替えた変数は、元の列に入る。drop= は、列の名前でも、付け替えた名前でもよい
    let stats = step(&dir, "STREAM t.売上 keep=(番号 状態 -> s 額 -> g) where=(番号 = 1);\n  s = '済';\n  g = 0;\n  UPDATE drop=g;\nRUN;").await.unwrap();
    assert!(stats.contains("（変えた列: 状態）"), "{stats}");
    step(&dir, "STREAM t.売上 keep=(番号 状態 -> s 額 -> g) where=(番号 = 1);\n  s = '変えない';\n  g = 5;\n  UPDATE drop=状態;\nRUN;").await.unwrap();
    let third = seen(&dir, "").await;
    assert_eq!(third.split(' ').next(), Some("1:済:5"), "{third}");
    // LOOKUP で入れた値も
    step(&dir, "STREAM t.売上 where=(番号 = 1);\n  額 = 20;\n  OUTPUT t.直し;\nRUN;").await.unwrap();
    step(&dir, "STREAM t.売上 where=(番号 = 1);\n  LOOKUP t.直し keep=額 key=番号;\n  UPDATE;\nRUN;").await.unwrap();
    let last = seen(&dir, "").await;
    assert_eq!(last.split(' ').next(), Some("1:済:20"), "{last}");
}
