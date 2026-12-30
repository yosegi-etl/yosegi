//! スクリプトの実行を通しで確認するテスト（データ作成 → 実行 → 出力の確認）。

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use etl_engine::virtual_ds::DEFAULT_CACHE_ROWS;
use etl_engine::exec::{run, run_script, RunOptions, RunResult, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::{ParseError, Program, Script};

/// 行の値を確かめるための出力先（OUTPUT の無いステップに、テストが足す）
const PROBE: &str = "確認.行";

/// OUTPUT の無いステップの終わり（RUN; / LIVE; の前。同じ行）に、確認用の OUTPUT を足す。
/// 出力先の無いステップは動かないので、行の値・エラー・統計を確かめるテストは、こうして1つ出力先を持たせる。
/// 行番号は変わらない（LIB は1行目の頭に足す）。構文エラーは、足す前のスクリプトで確かめる
fn with_probe(src: &str) -> String {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let (mut out, mut start, mut added) = (String::new(), 0, false);
    let (mut in_step, mut has_output, mut quote, mut comment) = (false, false, false, false);
    let bytes = src.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if comment {
            if c == b'*' && bytes.get(i + 1) == Some(&b'/') {
                comment = false;
                i += 1;
            }
        } else if quote {
            quote = c != b'\'';
        } else if c == b'\'' {
            quote = true;
        } else if c == b'/' && bytes.get(i + 1) == Some(&b'*') {
            comment = true;
            i += 1;
        } else if c == b';' {
            let stmt = &src[start..i];
            let upper = stmt.trim().to_ascii_uppercase();
            let first = upper.split_whitespace().next().unwrap_or("");
            if first == "STREAM" {
                (in_step, has_output) = (true, false);
            }
            has_output |= upper.contains("OUTPUT") || first == "GROUPBY" || first == "GPBY" || upper.contains(" GROUPBY ");
            if in_step && (upper == "RUN" || first == "LIVE") {
                if !has_output {
                    let lead = stmt.len() - stmt.trim_start().len();
                    out.push_str(&stmt[..lead]);
                    out.push_str(&format!("OUTPUT {PROBE}; "));
                    out.push_str(&stmt[lead..]);
                    start = i;
                    added = true;
                }
                in_step = false;
            }
            out.push_str(&src[start..=i]);
            start = i + 1;
        }
        i += 1;
    }
    out.push_str(&src[start..]);
    if !added {
        return src.to_string();
    }
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("e2e_probe").join(N.fetch_add(1, Ordering::SeqCst).to_string());
    std::fs::create_dir_all(&dir).unwrap();
    format!("LIB_W {} '{}'; {out}", PROBE.split('.').next().unwrap(), dir.to_str().unwrap().replace('\\', "/"))
}

fn parse(src: &str) -> Result<Program, ParseError> {
    etl_engine::parser::parse(src)?;
    etl_engine::parser::parse(&with_probe(src))
}

fn parse_script(src: &str) -> Result<Script, ParseError> {
    etl_engine::parser::parse_script(src)?;
    etl_engine::parser::parse_script(&with_probe(src))
}

/// 確認用の OUTPUT（with_probe）に書かれた行
fn probe(result: &RunResult) -> Vec<datafusion::arrow::array::RecordBatch> {
    let written = result.written.iter().find(|w| w.name.as_deref() == Some(PROBE)).expect("確認用の OUTPUT");
    let file = std::fs::File::open(&written.path).unwrap();
    let reader = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap();
    reader.map(|b| b.unwrap()).collect()
}

async fn write(ctx: &SessionContext, sql: &str, path: &str) {
    ctx.sql(sql)
        .await
        .unwrap()
        .write_parquet(path, DataFrameWriteOptions::new().with_single_file_output(true), None)
        .await
        .unwrap();
}

async fn query_one(ctx: &SessionContext, sql: &str) -> String {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string()
}

/// STREAM の keep= / where=: keep= の順に PDV に入り、where= だけで使う列は出力されない。
/// where= の NULL は SQL 方式（NULL を含む比較は不明で、その行は対象外）。
#[tokio::test]
async fn 外周の_var_と_where() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS id, column2 AS s, column3 AS n, column4 AS extra FROM (VALUES
            (1, 'x', 10, 'e1'), (2, CAST(NULL AS VARCHAR), 20, 'e2'), (3, 'y', CAST(NULL AS BIGINT), 'e3'), (4, 'x', 40, 'e4'))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in keep=(n id) where=(s ^= 'y' and n < 30);
  OUTPUT t.out;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // id=1: 残る / id=2: s が NULL なので s ^= 'y' は不明 → 除外（SQL 方式）/ id=3: s='y' で除外 / id=4: n=40 で除外
    let out = query_one(&ctx, "SELECT * FROM o").await;
    let expected = "\
+----+----+
| n  | id |
+----+----+
| 10 | 1  |
+----+----+";
    assert_eq!(out, expected);
}

/// LOOKUP / 内側 FOREACH の where=: 条件を満たす行だけでハッシュテーブルを作る。
/// NULL は SAS 方式（有効 ^= 0 は 有効 が NULL の行も真）。
#[tokio::test]
async fn 参照データの_where() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(&ctx, "SELECT column1 AS k FROM (VALUES ('A'), ('B'), ('C'))", &format!("{dir}/main.parquet")).await;
    write(
        &ctx,
        "SELECT column1 AS k, column2 AS n, column3 AS v, column4 AS flag FROM (VALUES
            ('A', 3, 'a3', 0), ('A', 2, 'a2', 1), ('A', 1, 'a1', CAST(NULL AS BIGINT)),
            ('B', 9, 'b9', 0), ('B', 5, 'b5', CAST(NULL AS BIGINT)),
            ('C', 1, 'c1', 0))",
        &format!("{dir}/m.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.main;
  LOOKUP t.m keep=v where=(flag ^= 0) in=hit key=k;
  件数 = 0;
  FOREACH t.m where=(flag ^= 0) keep=n key=k;
    件数 ++;
  END;
  OUTPUT t.out;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // flag ^= 0 は flag が NULL だと不明なので、その行も除外される（SQL 方式）
    // A: a2 だけ残る → LOOKUP は a2、件数 1、n は 2 / B・C: 全行除外でミスヒット（0件なら keep= の n は NULL）
    let out = query_one(&ctx, "SELECT * FROM o").await;
    let expected = "\
+---+----+------+---+
| k | v  | 件数 | n |
+---+----+------+---+
| A | a2 | 1    | 2 |
| B |    | 0    |   |
| C |    | 0    |   |
+---+----+------+---+";
    assert_eq!(out, expected);
}

/// key=(変数 -> 列): 参照データの列と、名前の違う PDV の変数を対応づける（LOOKUP / 内側 FOREACH）。
/// 名前だけの指定（店）と混ぜて書ける。
#[tokio::test]
async fn key_の対応づけ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS 取引先, column2 AS 店 FROM (VALUES ('A', 1), ('A', 2), ('B', 1), ('Z', 1))",
        &format!("{dir}/main.parquet"),
    )
    .await;
    write(
        &ctx,
        "SELECT column1 AS 顧客, column2 AS 店, column3 AS 名前 FROM (VALUES
            ('A', 1, 'a1'), ('A', 2, 'a2'), ('B', 1, 'b1'), ('B', 1, 'b1x'))",
        &format!("{dir}/m.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.main;
  LOOKUP t.m keep=名前 in=hit key=(取引先 -> 顧客 店);
  引いた名前 = 名前;
  判定 = hit;
  件数 = 0;
  FOREACH t.m keep=名前 key=(取引先 -> 顧客); 件数 ++; END;
  OUTPUT t.out;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // LOOKUP は (顧客, 店) で引く（B/1 は2件あり、最初に読んだ b1）。件数は顧客だけで数える（A=2, B=2, Z=0）。
    let out = query_one(&ctx, "SELECT 取引先, 店, 引いた名前, 判定, 件数 FROM o").await;
    let expected = "\
+--------+----+------------+------+------+
| 取引先 | 店 | 引いた名前 | 判定 | 件数 |
+--------+----+------------+------+------+
| A      | 1  | a1         | 1    | 2    |
| A      | 2  | a2         | 1    | 2    |
| B      | 1  | b1         | 1    | 2    |
| Z      | 1  |            | 0    | 0    |
+--------+----+------------+------+------+";
    assert_eq!(out, expected);
}

/// 仮想データセット sys.for（spec §3A）: 行番号 1, 2, 3, … の行を作り、where= に合う行を rows= 行（PDV の変数を使える）、
/// 内側 FOREACH で繰り返す。rows= が NULL なら 0 行（パンドラの箱）。LOOKUP は row= 行目の1行。
#[tokio::test]
async fn 仮想データセット_sys_for() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS id, column2 AS 回数 FROM (VALUES ('A', 3), ('B', 0), ('C', CAST(NULL AS BIGINT)), ('D', 5))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  LOOKUP sys.for keep=(i -> 何番目) in=範囲内 row=回数;
  判定 = 範囲内;
  FOREACH sys.for keep=(i -> 番号) where=(i ^= 2) rows=回数;
    OUTPUT t.out;
  END;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert_eq!(
        result.pandora.lines(),
        [
            "3行目 LOOKUP sys.for: row= の値が 1 より小さいため、0行としました（1 回。最初: row = 0）",
            "3行目 LOOKUP sys.for: row= の値が NULL のため、0行としました（1 回。最初: row = NULL）",
            "5行目 FOREACH sys.for: rows= の値が NULL のため、0行としました（1 回。最初: rows = NULL）",
        ]
    );

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // A: 1,3,4（2 は除いて 3 行）／ B: 0 行 ／ C: rows= が NULL なので 0 行 ／ D: 1,3,4,5,6
    // 何番目: row= 行目の行番号（B は 0、C は NULL なので該当なし）
    let out = query_one(&ctx, "SELECT id, 何番目, 判定, 番号 FROM o").await;
    let expected = "\
+----+--------+------+------+
| id | 何番目 | 判定 | 番号 |
+----+--------+------+------+
| A  | 3      | 1    | 1    |
| A  | 3      | 1    | 3    |
| A  | 3      | 1    | 4    |
| D  | 5      | 1    | 1    |
| D  | 5      | 1    | 3    |
| D  | 5      | 1    | 4    |
| D  | 5      | 1    | 5    |
| D  | 5      | 1    | 6    |
+----+--------+------+------+";
    assert_eq!(out, expected);
}

/// STREAM の仮想データセット（リファレンス 17章）: key= / where= / rows= の定数で行を作り、1行ずつ処理する。
/// 中で Parquet の LOOKUP も使える。OUTPUT が無ければ画面表示用の結果を返す。
#[tokio::test]
async fn 外周の仮想データセット() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT column1 AS 番号, column2 AS 名前 FROM (VALUES (2, 'two'), (4, 'four'))", &format!("{dir}/m.parquet")).await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=(i -> 番号) where=(i ^= 3) rows=4;
  LOOKUP t.m keep=名前 key=番号;
  二乗 = 番号 * 番号;
  OUTPUT t.out;
  GROUPBY t.sum key=名前 sum=二乗;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    let out = query_one(&ctx, "SELECT * FROM o").await;
    let expected = "\
+------+------+------+
| 番号 | 名前 | 二乗 |
+------+------+------+
| 1    |      | 1    |
| 2    | two  | 4    |
| 4    | four | 16   |
| 5    |      | 25   |
+------+------+------+";
    assert_eq!(out, expected);
    ctx.register_parquet("s", &format!("{dir}/sum.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    let sum = query_one(&ctx, "SELECT * FROM s").await;
    let expected = "\
+------+------+
| 名前 | 二乗 |
+------+------+
| four | 16   |
| two  | 4    |
|      | 26   |
+------+------+";
    assert_eq!(sum, expected);

    // OUTPUT が無ければ画面表示用の結果
    let result = run(&parse("STREAM sys.for keep=(i -> 番号) rows=7..7; RUN;").unwrap(), &RunOptions::default())
        .await
        .unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result))
        .unwrap()
        .to_string();
    let expected = "\
+------+
| 番号 |
+------+
| 7    |
+------+";
    assert_eq!(shown, expected);

    // rows= が無ければエラー
    let e = run(&parse("STREAM sys.for; RUN;").unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("STREAM sys.for: 仮想データセットの STREAM には rows= が必要です"), "{e}");

    // rows= に届く前に定義を呼んだ回数が上限に届けば、打ち切ってパンドラの箱へ。
    // where= が無ければ row= の前は直接飛ぶ（上限に数えない）。where= があれば作って捨てる（上限に数える）
    let opts = RunOptions { vds_row_limit: 3, ..RunOptions::default() };
    for (src, expected) in [
        ("STREAM sys.for keep=(i -> 番号) rows=10..14; RUN;", vec!["10", "11", "12"]),
        ("STREAM sys.for keep=(i -> 番号) where=(i ^= 2) rows=5; RUN;", vec!["1", "3"]),
        ("STREAM sys.for keep=(i -> 番号) where=(i >= 1) rows=2..6; RUN;", vec!["2", "3"]),
    ] {
        let result = run(&parse(src).unwrap(), &opts).await.unwrap();
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
        let got: Vec<&str> = shown.lines().skip(3).filter(|l| l.starts_with("| ")).map(|l| l.trim_matches(|c| c == '|' || c == ' ')).collect();
        assert_eq!(got, expected, "{src}");
        assert_eq!(result.pandora.items().len(), 1, "{src}");
        assert!(result.pandora.lines()[0].contains("上限（3 回）に達したため"), "{src}");
    }
    // ちょうど rows= に届けば打ち切りではない
    let result = run(&parse("STREAM sys.for keep=(i -> 番号) rows=10..12; RUN;").unwrap(), &opts).await.unwrap();
    assert!(result.pandora.is_empty());
}

/// 日付の定数と日付の計算（リファレンス 9章）: where= で日付を絞り込み、日付 ± 整数・日付 - 日付 を出力する
#[tokio::test]
async fn 日付の定数と計算() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS id, CAST(column2 AS DATE) AS 受付日 FROM (VALUES
           (1, '2026-01-31'), (2, '2026-02-27'), (3, '2026-03-01'), (4, NULL))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in where=(受付日 >= '2026-02-01'd or 受付日 = '2026-01-31'D);
  締日 = 受付日 + 2;
  前日 = 受付日 - 1;
  経過 = '2026-12-31'd - 受付日;
  起点 = '2026-01-01'd;
  OUTPUT t.out;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    // 日付の定数との比較は DataFusion に渡す（読み込み時に絞り込む）
    assert!(result.stats.iter().any(|s| s.contains("DataFusion に渡した条件: 受付日 >= Date32(\"2026-02-01\")")), "{:?}", result.stats);

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    let out = query_one(&ctx, "SELECT * FROM o ORDER BY id").await;
    let expected = "\
+----+------------+------------+------------+------+------------+
| id | 受付日     | 締日       | 前日       | 経過 | 起点       |
+----+------------+------------+------------+------+------------+
| 1  | 2026-01-31 | 2026-02-02 | 2026-01-30 | 334  | 2026-01-01 |
| 2  | 2026-02-27 | 2026-03-01 | 2026-02-26 | 307  | 2026-01-01 |
| 3  | 2026-03-01 | 2026-03-03 | 2026-02-28 | 305  | 2026-01-01 |
+----+------------+------------+------------+------+------------+";
    assert_eq!(out, expected);
}

/// 日付の関数（リファレンス 9章）。存在しない日付を ymd で作ると NULL
#[tokio::test]
async fn 日付の関数() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=3;
  日付 = ymd(2026, 2, 26) + 番号;
  年 = year(日付); 月 = month(日付); 日 = day(日付);
  曜日 = weekday(日付); 四半期 = Qtr(日付);
  作成 = ymd(2026, 2, 26 + 番号);
RUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result))
        .unwrap()
        .to_string();
    let expected = "\
+------+------------+------+----+----+------+--------+------------+
| 番号 | 日付       | 年   | 月 | 日 | 曜日 | 四半期 | 作成       |
+------+------------+------+----+----+------+--------+------------+
| 1    | 2026-02-27 | 2026 | 2  | 27 | 6    | 1      | 2026-02-27 |
| 2    | 2026-02-28 | 2026 | 2  | 28 | 7    | 1      | 2026-02-28 |
| 3    | 2026-03-01 | 2026 | 3  | 1  | 1    | 1      |            |
+------+------------+------+----+----+------+--------+------------+";
    assert_eq!(shown, expected);
}

/// sys.dfor（リファレンス 17章）: 始めの日の月から1か月ずつ、月初日にそろえた月の行を作る。
/// where= が無ければ row= の前は直接飛ぶ（作らない）。
#[tokio::test]
async fn sys_month() {
    let src = "STREAM sys.dfor keep=(month_start -> 月初日) key=('2026-01-31'd -> start_date) rows=12..14;\nRUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    let expected = "\
+------------+
| 月初日     |
+------------+
| 2026-12-01 |
| 2027-01-01 |
| 2027-02-01 |
+------------+";
    assert_eq!(shown, expected);
    let stats = result.stats.iter().find(|s| s.starts_with("STREAM sys.dfor")).unwrap();
    assert_eq!(
        stats,
        "STREAM sys.dfor（仮想データセット）: 呼び出し 1 回、増分 3 回で作った行 3 行 → 飛ばした行 11 行、where= に合って渡した行 3 行（1回あたり最大 3 行）／ where=: なし"
    );
}

/// sys.tfor（リファレンス 17章）: 行の細かさは keep= の列で決まり（hour_start・minute_start・second_start）、始めの日時をその幅の区切りにそろえて進める。
/// 内側では PDV の日時を key= に渡せる。where= が無ければ row= の前は直接飛ぶ
#[tokio::test]
async fn 時_分_秒の組み込み() {
    let src = "STREAM sys.tfor keep=(hour_start -> 日時) key=('2026-12-31 22:35:20'dt -> start_datetime) rows=3;
  件数 = 0;
  FOREACH sys.tfor keep=(minute_start -> 分の枠) key=(日時 -> start_datetime) where=(minute_start >= start_datetime + 1800) rows=2;
    件数 ++;
  END;
  LOOKUP sys.tfor keep=(second_start -> 十秒後) key=(日時 -> start_datetime) row=11;
RUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    let expected = "\
+---------------------+------+---------------------+---------------------+
| 日時                | 件数 | 分の枠              | 十秒後              |
+---------------------+------+---------------------+---------------------+
| 2026-12-31T22:00:00 | 2    | 2026-12-31T22:31:00 | 2026-12-31T22:00:10 |
| 2026-12-31T23:00:00 | 2    | 2026-12-31T23:31:00 | 2026-12-31T23:00:10 |
| 2027-01-01T00:00:00 | 2    | 2027-01-01T00:31:00 | 2027-01-01T00:00:10 |
+---------------------+------+---------------------+---------------------+";
    assert_eq!(shown, expected);
    let stats = result.stats.iter().find(|s| s.starts_with("LOOKUP sys.tfor")).unwrap();
    assert_eq!(
        stats,
        "LOOKUP sys.tfor（仮想データセット）: 呼び出し 3 回、増分 3 回で作った行 3 行 → 飛ばした行 30 行、where= に合って渡した行 3 行（1回あたり最大 1 行）／ where=: なし"
    );
    // key= の型は日時
    let e = run(&parse("STREAM sys.tfor keep=hour_start key=('2026-01-01'd -> start_datetime) rows=1; RUN;").unwrap(), &RunOptions::default())
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("start_datetime"), "{e}");
}

/// 祝日の .vds（vds/ja_JP/祝日.vds。spec §3A.6）: 祝日なら祝日名、祝日でなければ NULL の1行を返す。
/// 内閣府の CSV の範囲の外は NULL。2026 年の祝日・休日は 18 日
#[tokio::test]
async fn 祝日の_vds() {
    let dir = format!("{}/vds/ja_JP", env!("CARGO_MANIFEST_DIR")).replace('\\', "/");
    let src = format!(
        "LIB_W 暦 '{dir}';
STREAM sys.for keep=i rows=1;
  祝日数 = 0;
  FOREACH sys.dfor keep=(date -> 日付) key=('2026-01-01'd -> start_date) where=(year(date) = 2026) rows=365;
    LOOKUP 暦.祝日 keep=祝日名 key=(日付 -> 日付);
    IF 祝日名 is not null THEN 祝日数 ++;
  END;
  LOOKUP 暦.祝日 keep=(祝日名 -> 元日) key=('2026-01-01'd -> 日付);
  LOOKUP 暦.祝日 keep=(祝日名 -> 国民の休日) key=('2026-09-22'd -> 日付);
  LOOKUP 暦.祝日 keep=(祝日名 -> 平日) in=見つかった_ key=('2026-12-21'd -> 日付);
  見つかった = 見つかった_;
  LOOKUP 暦.祝日 keep=(祝日名 -> 即位の日) key=('2019-05-01'd -> 日付);
  LOOKUP 暦.祝日 keep=(祝日名 -> 範囲外) key=('2028-01-01'd -> 日付);
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    // 平日も1行返る（in= は 1、祝日名は NULL）。範囲の外も NULL
    let expected = "\
+---+--------+------------+--------+------+------------+------+------------+------------------+--------+
| i | 祝日数 | 日付       | 祝日名 | 元日 | 国民の休日 | 平日 | 見つかった | 即位の日         | 範囲外 |
+---+--------+------------+--------+------+------------+------+------------+------------------+--------+
| 1 | 18     | 2026-12-31 |        | 元日 | 休日       |      | 1          | 休日（祝日扱い） |        |
+---+--------+------------+--------+------+------------+------+------------+------------------+--------+";
    assert_eq!(shown, expected);
}

/// ユーザ仮想データセットのキャッシュ（spec §3A.3）: 同じ引数・増分の行は本体を実行せずに使い回す。
/// 結果も、定義の中のパンドラの箱の回数も、キャッシュを使わないとき（--vds-cache-rows=0）と同じ。統計に当たった割合を出す
#[tokio::test]
async fn 仮想データセットのキャッシュ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(
        tmp.path().join("割.vds"),
        "DATASET key=(n int) keep=(値);\n  値 = 10 / (n - 3) + _STEP_;\n  OUTPUT;\nEND;",
    )
    .unwrap();
    let src = format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=i rows=10;
  n = mod(i, 4);
  LOOKUP t.割 keep=値 key=(n -> n);
  FOREACH t.割 keep=(値 -> 二つ目) key=(n -> n) rows=2..2;
  END;
RUN;"
    );
    let run_with = |cache: usize| {
        let src = src.clone();
        async move {
            let r = run(&parse(&src).unwrap(), &RunOptions { vds_cache_rows: cache, ..RunOptions::default() }).await.unwrap();
            let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&r)).unwrap().to_string();
            (shown, r.pandora.lines(), r.stats)
        }
    };
    let (shown, pandora, stats) = run_with(DEFAULT_CACHE_ROWS).await;
    let (shown0, pandora0, stats0) = run_with(0).await;
    assert_eq!(shown, shown0);
    assert_eq!(pandora, pandora0);
    // n = 3 の行（i = 3, 7）で 0 で割る。LOOKUP（増分 0）と FOREACH（増分 0, 1）で 2 + 4 回
    assert_eq!(pandora, ["2行目 割.vds 代入: 0 で割ったため NULL にしました（6 回。最初: 10 / 0）"]);
    let find = |stats: &[etl_engine::report::Stat], head: &str| stats.iter().find(|s| s.starts_with(head)).unwrap().clone();
    // n は 0〜3 の 4 種類なので、LOOKUP は 10 回のうち 6 回、FOREACH は増分 20 回のうち 12 回がキャッシュに当たる
    assert_eq!(
        find(&stats, "LOOKUP t.割"),
        "LOOKUP t.割（仮想データセット）: 呼び出し 10 回、増分 10 回（キャッシュに当たった 6 回、60.0%）で作った行 10 行 → where= に合って渡した行 10 行（1回あたり最大 1 行）／ where=: なし"
    );
    assert!(find(&stats, "FOREACH t.割").contains("増分 20 回（キャッシュに当たった 12 回、60.0%）"), "{stats:?}");
    assert!(find(&stats0, "LOOKUP t.割").contains("（キャッシュに当たった 0 回、0.0%）"), "{stats0:?}");
}

/// sys.dfor（リファレンス 17章）: 受付日の曜日を LOOKUP し、受付日の翌日からの営業日（土日以外）を
/// 日付・時刻の counter: where= で絞った後の番号。飛ばした行も数え、外側の行ごとに 1 から。where= には書けない
#[tokio::test]
async fn 日付と時刻の_counter() {
    let table = |src: &'static str| async move {
        let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
        assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
        datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string()
    };
    // 番号の列だけを取り出す（見出しの下の行の、最後の欄）
    let last = |t: &str| t.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.trim_end_matches('|').rsplit('|').next().unwrap().trim().to_string()).collect::<Vec<_>>();
    // 土日を除く: 除いた行は数えない。12/25(金)・28・29・30
    let t = table("STREAM sys.dfor keep=(date counter -> n) key=('2026-12-25'd -> start_date) where=(weekday(date) ^= 1 and weekday(date) ^= 7) rows=4; RUN;").await;
    assert_eq!(last(&t), ["1", "2", "3", "4"], "{t}");
    assert!(t.contains("2026-12-28 | 2"), "{t}");
    // row=3 なら 3 から（where= があるときも、無くて直接飛ぶときも。さかのぼる向き・時刻も同じ）
    for src in [
        "STREAM sys.dfor keep=(date counter) key=('2026-12-25'd -> start_date) where=(weekday(date) ^= 1) rows=3..4; RUN;",
        "STREAM sys.dfor keep=(month_start counter) key=('2026-12-25'd -> start_date) rows=3..4; RUN;",
        "STREAM sys.desc_dfor keep=(date counter) key=('2026-12-25'd -> start_date) rows=3..4; RUN;",
        "STREAM sys.tfor keep=(hour_start counter) key=('2026-12-25 10:00:00'dt -> start_datetime) rows=3..4; RUN;",
        "STREAM sys.desc_tfor keep=(hour_start counter) key=('2026-12-25 10:00:00'dt -> start_datetime) where=(hour(hour_start) ^= 9) rows=3..4; RUN;",
    ] {
        let t = table(src).await;
        assert_eq!(last(&t), ["3", "4"], "{src}\n{t}");
    }
    // 外側の行が替わるたびに 1 から（2 + 2 行を回しても、最後の番号は 2）。LOOKUP では row= と同じ
    let t = table("STREAM sys.for keep=i rows=2; d = '2026-12-25'd; FOREACH sys.dfor keep=(date counter) key=(d -> start_date) rows=2; END; LOOKUP sys.dfor keep=(counter -> m date -> e) key=(d -> start_date) row=5; n = counter * 10 + m; RUN;").await;
    assert_eq!(last(&t), ["25", "25"], "{t}");
    // where= には書けない
    for src in ["STREAM sys.dfor keep=(date counter) key=('2026-12-25'd -> start_date) where=(counter <= 3) rows=2; RUN;", "STREAM sys.tfor keep=hour_start key=('2026-12-25 10:00:00'dt -> start_datetime) where=(counter = 3) rows=2; RUN;"] {
        let e = run(&parse(src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
        assert!(e.contains("where= に、列「counter」は書けません"), "{e}");
    }
    // 番号だけでは、細かさが決まらない
    let e = run(&parse("STREAM sys.dfor keep=counter key=('2026-12-25'd -> start_date) rows=2; RUN;").unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("細かさの列を 1 つだけ"), "{e}");
}

/// rows=始まり..終わり: where= に合った行の、何行目から何行目まで。変数・式も書け、終わりが前なら 0 行。終わりを省けるのは、行の数が決まっているものだけ
#[tokio::test]
async fn 仮想データセットの_rows_の範囲() {
    let go = |src: &'static str| async move {
        let result = run_with_args(src).await;
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
        let cells: Vec<String> = shown.lines().skip(1).filter(|l| l.starts_with('|')).map(|l| l.trim_matches('|').split('|').map(str::trim).collect::<Vec<_>>().join(",")).skip(1).collect();
        (cells, result.pandora.lines())
    };
    async fn run_with_args(src: &str) -> RunResult {
        let args = ["a", "b", "c", "d"].iter().map(|n| (n.to_string(), "x".to_string())).collect();
        run(&parse(src).unwrap(), &RunOptions { args, ..RunOptions::default() }).await.unwrap_or_else(|e| panic!("{src}: {e}"))
    }
    let none: Vec<String> = Vec::new();
    for (src, expected) in [
        ("STREAM sys.for keep=(i counter) where=(mod(i, 5) = 0) rows=2..4; RUN;", vec!["10,2", "15,3", "20,4"]),
        ("STREAM sys.for keep=i rows=3..3; RUN;", vec!["3"]),
        ("STREAM sys.for keep=i rows=3..2; RUN;", vec![]),
        // 行の数が決まっているもの: 終わりを省く・多めに書く
        ("STREAM sys.args rows=3.. keep=name; RUN;", vec!["c", "d"]),
        ("STREAM sys.args keep=name rows=3..100; RUN;", vec!["c", "d"]),
        ("STREAM sys.args keep=name where=(name ^= 'b') rows=2..; RUN;", vec!["c", "d"]),
        // 内側では変数と式も書ける（外側の行ごと: 1..3・2..4・3..5 の合計）
        ("STREAM sys.for keep=i rows=3; 計 = 0; FOREACH sys.for keep=j rows=i..(i + 2); 計 += j; END; RUN;", vec!["1,3,6", "2,4,9", "3,5,12"]),
    ] {
        let (cells, notes) = go(src).await;
        // 変数の並びは i・計・j
        let expected: Vec<String> = expected.iter().map(|s| s.to_string()).collect();
        let cells: Vec<String> = if src.contains("計") { cells.iter().map(|c| { let v: Vec<&str> = c.split(',').collect(); format!("{},{},{}", v[0], v[2], v[1]) }).collect() } else { cells };
        assert_eq!((cells, notes), (expected, none.clone()), "{src}");
    }
    // 始まりが 1 より小さい・終わりが NULL なら 0 行にして知らせる
    let (_, notes) = go("STREAM sys.for keep=i rows=1; a = 0; IF i = 2 THEN b = 1; FOREACH sys.for keep=j rows=a..3; END; FOREACH sys.for keep=k rows=1..b; END; RUN;").await;
    assert_eq!(notes.len(), 2, "{notes:?}");
    assert!(notes[0].contains("rows= の始まりの値が 1 より小さいため、0行としました") && notes[1].contains("rows= の終わりの値が NULL のため、0行としました"), "{notes:?}");
}

/// counter は、どの仮想データセットでも keep= に書ける（sys.for・行の数が決まっているもの・.vds）。書かなければ付かず、定義に同じ名前の列があればそちら
#[tokio::test]
async fn 仮想データセットの_counter() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // 1 つの増分で 2 行返す定義と、自分の counter 列を持つ定義
    std::fs::write(tmp.path().join("二行.vds"), "DATASET key=(n int) keep=(値);\n  値 = n + _STEP_;\n  OUTPUT;\n  値 = 0 - 値;\n  OUTPUT;\nEND;").unwrap();
    std::fs::write(tmp.path().join("自前.vds"), "DATASET key=(n int) keep=(counter);\n  counter = n * 100 + _STEP_;\n  OUTPUT;\nEND;").unwrap();
    let table = |body: &str| {
        let src = format!("LIB_W t '{dir}';\n{body}");
        async move {
            let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap_or_else(|e| panic!("{src}\n{e}"));
            datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string()
        }
    };
    // 見出しと行の欄（空白を除いて , でつなぐ）
    let cells = |t: &str| t.lines().filter(|l| l.starts_with('|')).map(|l| l.trim_matches('|').split('|').map(str::trim).collect::<Vec<_>>().join(",")).collect::<Vec<_>>();
    // sys.for: i は作った行の番号、counter は絞った後の番号
    let t = table("STREAM sys.for keep=(i counter) where=(mod(i, 5) = 0) rows=2..3; RUN;").await;
    assert_eq!(cells(&t), ["i,counter", "10,2", "15,3"], "{t}");
    let t = table("STREAM sys.for keep=(counter -> n) rows=2; RUN;").await;
    assert_eq!(cells(&t), ["n", "1", "2"], "{t}");
    // 1 つの増分で何行返しても、受け取った行を数える
    let t = table("STREAM t.二行 keep=(値 counter) key=(7 -> n) where=(値 ^= 7) rows=3; RUN;").await;
    assert_eq!(cells(&t), ["値,counter", "-7,1", "8,2", "-8,3"], "{t}");
    // keep= を省けば付かない（行の数が決まっているもの）。書けば付く
    let t = table("STREAM sys.dir key=('{dir}' -> dir) keep=(name counter) where=(index(name, '.vds') > 0); RUN;".replace("{dir}", &dir).as_str()).await;
    assert_eq!(cells(&t), ["name,counter", "二行.vds,1", "自前.vds,2"], "{t}");
    let t = table("STREAM sys.dir key=('{dir}' -> dir); RUN;".replace("{dir}", &dir).as_str()).await;
    assert!(!t.contains("counter"), "{t}");
    // 定義に同じ名前の列があれば、その列（where= にも書ける）
    let t = table("STREAM t.自前 keep=counter key=(3 -> n) where=(counter > 300) rows=2; RUN;").await;
    assert_eq!(cells(&t), ["counter", "301", "302"], "{t}");
    // 無ければ、where= には書けない
    let e = run(&parse("STREAM sys.for keep=i where=(counter > 3) rows=2; RUN;").unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("STREAM sys.for: where= に、列「counter」は書けません"), "{e}");
}

/// 内側 FOREACH で3つ数えて3営業日後を求める。次の営業日は LOOKUP の where= で引く。外周では where= で月初の日だけを選ぶ。
#[tokio::test]
async fn sys_day() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS id, CAST(column2 AS DATE) AS 受付日 FROM (VALUES
           (1, '2026-12-25'), (2, '2026-12-28'), (3, '2027-01-02'), (4, NULL))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  曜日 = weekday(受付日);
  LOOKUP sys.dfor keep=(date -> 次の営業日) key=(受付日 -> start_date) where=(date > start_date and weekday(date) ^= 1 and weekday(date) ^= 7);
  営業日数 = 0;
  FOREACH sys.dfor keep=(date -> 日付) key=(受付日 -> start_date) where=(date > start_date and weekday(date) ^= 1 and weekday(date) ^= 7) rows=3;
    営業日数 ++;
  END;
  三営業日後 = 日付;
  OUTPUT t.out;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    // key= の値が NULL なら該当なし（パンドラの箱には入れない）
    assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    let out = query_one(&ctx, "SELECT id, 曜日, 次の営業日, 営業日数, 三営業日後 FROM o ORDER BY id").await;
    // 1: 12/25(金) の後の土日以外は 12/28, 29, 30 ／ 3: 1/2(土) の後は 1/4, 5, 6
    let expected = "\
+----+------+------------+----------+------------+
| id | 曜日 | 次の営業日 | 営業日数 | 三営業日後 |
+----+------+------------+----------+------------+
| 1  | 6    | 2026-12-28 | 3        | 2026-12-30 |
| 2  | 2    | 2026-12-29 | 3        | 2026-12-31 |
| 3  | 7    | 2027-01-04 | 3        | 2027-01-06 |
| 4  |      |            | 0        |            |
+----+------+------------+----------+------------+";
    assert_eq!(out, expected);

    // 外周: 2026-11-01 から、月を4つ（keep= の列が月ごとなので、行も1か月ごと）
    let result = run(
        &parse(
            "STREAM sys.dfor keep=(month_start -> 月初日) key=('2026-11-01'd -> start_date) rows=4;
  月末日 = add_months(月初日, 1) - 1;
  日数 = 月末日 - 月初日 + 1;
RUN;",
        )
        .unwrap(),
        &RunOptions::default(),
    )
    .await
    .unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result))
        .unwrap()
        .to_string();
    let expected = "\
+------------+------------+------+
| 月初日     | 月末日     | 日数 |
+------------+------------+------+
| 2026-11-01 | 2026-11-30 | 30   |
| 2026-12-01 | 2026-12-31 | 31   |
| 2027-01-01 | 2027-01-31 | 31   |
| 2027-02-01 | 2027-02-28 | 28   |
+------------+------------+------+";
    assert_eq!(shown, expected);
}

/// 繰り返し（リファレンス 23.1）: 値の範囲・日付の範囲・値の並び、入れ子。
/// 開始か終了が NULL なら0回、繰り返しの後は最後の回の値が残る。
#[tokio::test]
async fn 繰り返し() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=3;
  回数 = 0;
  合計 = 0;
  IF 番号 = 3 THEN 上限 = 番号 - 1000;
  ELSE 上限 = 番号 * 2;
  FOREACH i in (1 .. 上限);
    回数 ++;
    合計 += i;
  END;
  日数 = 0;
  FOREACH 日 in ('2026-12-30'd .. '2027-01-02'd);
    日数 ++;
  END;
  FOREACH 区分 in ('A', 'B');
    FOREACH 区分2 in ('x', 'y');
      回数2 ++;
    END;
  END;
RUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result))
        .unwrap()
        .to_string();
    // 3行目は上限が負の数なので0回。i は1行ごとに NULL から始まるので、3行目は NULL（前の行の値は残らない）。
    // 回数2 も1行ごとに数え直す
    let expected = "\
+------+------+------+------+---+------+------------+------+-------+-------+
| 番号 | 回数 | 合計 | 上限 | i | 日数 | 日         | 区分 | 区分2 | 回数2 |
+------+------+------+------+---+------+------------+------+-------+-------+
| 1    | 2    | 3    | 2    | 2 | 4    | 2027-01-02 | B    | y     | 4     |
| 2    | 4    | 10   | 4    | 4 | 4    | 2027-01-02 | B    | y     | 4     |
| 3    | 0    | 0    | -997 |   | 4    | 2027-01-02 | B    | y     | 4     |
+------+------+------+------+---+------+------------+------+-------+-------+";
    assert_eq!(shown, expected);

    // 開始か終了が NULL なら0回（エラーにしない）
    let src = "STREAM sys.for keep=(i -> 番号) rows=1;
  回数 = 0;
  IF 番号 = 0 THEN 上限 = 1;
  FOREACH i in (1 .. 上限); 回数 ++; END;
RUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result))
        .unwrap()
        .to_string();
    assert!(shown.contains("| 1    | 0    |      |   |"), "{shown}");

    // 回数の上限
    let src = "STREAM sys.for keep=(i -> 番号) rows=1; FOREACH i in (1 .. 9); END; RUN;";
    let opts = RunOptions { vds_row_limit: 8, ..RunOptions::default() };
    let e = run(&parse(src).unwrap(), &opts).await.err().unwrap().to_string();
    assert!(e.contains("1行目: FOREACH i in: 繰り返しの回数（9 回）が上限（8 回）を超えました"), "{e}");
}

/// 変数の並びの繰り返し（リファレンス 23.2）: 横に長いデータの NULL を 0 にし、合計と最大を求める。
/// v への代入は、その回の変数（売上1〜売上3）そのものを書き換える。
#[tokio::test]
async fn 変数の並びの繰り返し() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS id, CAST(column2 AS BIGINT) AS 売上1, CAST(column3 AS BIGINT) AS 売上2, CAST(column4 AS BIGINT) AS 売上3 FROM (VALUES
           (1, 10, NULL, 30), (2, NULL, NULL, 5))",
        &format!("{dir}/in.parquet"),
    )
    .await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  合計 = 0;
  最大 = 0;
  FOREACH v in (of 売上1-売上3);
    IF v is null THEN v = 0;
    合計 += v;
    IF v > 最大 THEN 最大 = v;
  END;
  OUTPUT t.out;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    let out = query_one(&ctx, "SELECT * FROM o ORDER BY id").await;
    let expected = "\
+----+-------+-------+-------+------+------+
| id | 売上1 | 売上2 | 売上3 | 合計 | 最大 |
+----+-------+-------+-------+------+------+
| 1  | 10    | 0     | 30    | 40   | 30   |
| 2  | 0     | 0     | 5     | 5    | 5    |
+----+-------+-------+-------+------+------+";
    assert_eq!(out, expected);
}

/// 仮想データセットの統計（spec §3A.4）と、1回の呼び出しで作る行数の上限
#[tokio::test]
async fn 仮想データセットの統計と行数の上限() {
    let src = "STREAM sys.for keep=(i -> 回数) rows=4;
  FOREACH sys.for keep=(i -> 番号) where=(i ^= 2) rows=回数;
  END;
  LOOKUP sys.for keep=(j -> 番号) where=(j ^= 1) row=回数;
  LOOKUP sys.for keep=(k -> k番目) row=回数;
RUN;";
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    let vstats: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.contains("（仮想データセット）")).collect();
    assert_eq!(
        vstats,
        [
            "STREAM sys.for（仮想データセット）: 呼び出し 1 回、増分 4 回で作った行 4 行 → where= に合って渡した行 4 行（1回あたり最大 4 行）／ where=: なし",
            // 内側: 回数 = 1..4 のとき、i = 2 を除いて 1, 3, 4, 5 回呼ぶ（回数 = 1 のときは 1 で rows= に届く）
            "FOREACH sys.for（仮想データセット）: 呼び出し 4 回、増分 13 回で作った行 13 行 → where= に合って渡した行 10 行（1回あたり最大 4 行）／ where=: i ^= 2",
            // where= があるので、row= の前の行も作って捨てる（0 + 1 + 2 + 3 = 6 行）
            "LOOKUP sys.for（仮想データセット）: 呼び出し 4 回、増分 14 回で作った行 14 行 → 飛ばした行 6 行、where= に合って渡した行 4 行（1回あたり最大 1 行）／ where=: j ^= 1",
            // where= が無いので直接飛ぶ（作るのは1回に1行）
            "LOOKUP sys.for（仮想データセット）: 呼び出し 4 回、増分 4 回で作った行 4 行 → 飛ばした行 6 行、where= に合って渡した行 4 行（1回あたり最大 1 行）／ where=: なし",
        ]
    );

    // 上限ちょうどは打ち切りなし。rows= に届く前に上限に届けば打ち切り、パンドラの箱に入れる（内側の FOREACH と where= のある LOOKUP は最大 5 回呼ぶ）
    let opts = |n| RunOptions { vds_row_limit: n, ..RunOptions::default() };
    assert!(run(&parse(src).unwrap(), &opts(5)).await.unwrap().pandora.is_empty());
    let result = run(&parse(src).unwrap(), &opts(4)).await.unwrap();
    let what = "の行数に届く前に、定義を呼んだ回数が上限（4 回）に達したため、そこまでで打ち切りました（where= に合う行がめったに無い、定義が OUTPUT; しない、などを確認してください。上限は起動引数 --vds-row-limit=回数 で変えられます）（1 回。最初: 引数なし）";
    assert_eq!(result.pandora.lines(), [format!("2行目 FOREACH sys.for: rows= {what}"), format!("4行目 LOOKUP sys.for: rows= {what}")]);
}

/// IF ... ELSE IF ... ELSE: 最初に真になった枝だけを実行する。偽なら ELSE 側へ進む。
/// ELSE do; ... END; の中の OUTPUT は、その枝に来た行だけが出る。
#[tokio::test]
async fn if_else_if_else() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS id, column2 AS n FROM (VALUES (1, 150), (2, 50), (3, 5), (4, CAST(NULL AS BIGINT)))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  IF n >= 100 then 区分 = '大';
  ELSE IF n >= 10 then 区分 = '中';
  ELSE do;
    区分 = '小';
    OUTPUT t.small;
  END;
  OUTPUT t.out;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    ctx.register_parquet("s", &format!("{dir}/small.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // id=4: n が NULL（どの値より小さい）なので n >= 100 も n >= 10 も偽 → ELSE
    let out = query_one(&ctx, "SELECT id, 区分 FROM o").await;
    let expected = "\
+----+------+
| id | 区分 |
+----+------+
| 1  | 大   |
| 2  | 中   |
| 3  | 小   |
| 4  | 小   |
+----+------+";
    assert_eq!(out, expected);
    let small = query_one(&ctx, "SELECT id FROM s").await;
    let expected = "\
+----+
| id |
+----+
| 3  |
| 4  |
+----+";
    assert_eq!(small, expected);
}

/// 内側 FOREACH: 該当するレコードを1つずつ繰り返し、中の OUTPUT はレコードごとに1行出る。
/// ミスヒットなら本体は実行されず in=0・keep= は NULL。ループ後の keep= は最後のレコードの値。
#[tokio::test]
async fn 内側の_foreach() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS k FROM (VALUES ('A'), ('B'), ('Z'))",
        &format!("{dir}/main.parquet"),
    )
    .await;
    write(
        &ctx,
        "SELECT column1 AS k, column2 AS n, column3 AS v FROM (VALUES
            ('A', 2, 'a2'), ('B', 1, 'b1'), ('A', CAST(NULL AS BIGINT), 'a-null'), ('A', 3, 'a3'), ('A', 1, 'a1'))",
        &format!("{dir}/hist.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.main;
  FOREACH t.hist keep=v in=b key=k;
    回数 ++;
    OUTPUT t.loop;
  END;
  最後 = v;
  OUTPUT t.after;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    let read = |name: &str| format!("{dir}/{name}.parquet");
    ctx.register_parquet("lp", &read("loop"), ParquetReadOptions::default()).await.unwrap();
    ctx.register_parquet("af", &read("after"), ParquetReadOptions::default()).await.unwrap();

    // ループ内の OUTPUT: A は 4 件（読み込み順）、B は 1 件、Z は 0 件。回数は外周の1行ごとに数え直す
    let lp = query_one(&ctx, "SELECT k, v, \"回数\" FROM lp").await;
    let expected_loop = "\
+---+--------+------+
| k | v      | 回数 |
+---+--------+------+
| A | a2     | 1    |
| A | a-null | 2    |
| A | a3     | 3    |
| A | a1     | 4    |
| B | b1     | 1    |
+---+--------+------+";
    assert_eq!(lp, expected_loop);

    // ループ後: v は最後のレコードの値（1行の中では値が残る）、Z はミスヒットで NULL。in= の b は出力されない
    let af = query_one(&ctx, "SELECT * FROM af").await;
    let expected_after = "\
+---+----+------+------+
| k | v  | 回数 | 最後 |
+---+----+------+------+
| A | a1 | 4    | a1   |
| B | b1 | 1    | b1   |
| Z |    |      |      |
+---+----+------+------+";
    assert_eq!(af, expected_after);
}

/// 複数バッチ・出力バッファの書き出し（8192行ごと）をまたいでも正しく処理できること
#[tokio::test]
async fn 大きめのデータで_lookup_と_output() {
    // テスト用の一時フォルダ（テスト終了時に削除される）
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    // 明細: id 1..20000、k = id % 3（文字列）
    write(
        &ctx,
        "SELECT value AS id, CAST(value % 3 AS VARCHAR) AS k FROM generate_series(1, 20000)",
        &format!("{dir}/big.parquet"),
    )
    .await;
    // マスタ: k = '0', '1' のみ（'2' はミスヒット）
    write(
        &ctx,
        "SELECT column1 AS k, column2 AS name FROM (VALUES ('0', 'zero'), ('1', 'one'))",
        &format!("{dir}/m.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';\nSTREAM t.big;\n  LOOKUP t.m keep=name in=f key=k;\n  OUTPUT t.out;\nRUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    let out = format!("{dir}/out.parquet");
    ctx.register_parquet("out", &out, ParquetReadOptions::default()).await.unwrap();

    // 全行出力され、in= の変数 f は出力に含まれない
    let cols: Vec<String> = ctx
        .table("out")
        .await
        .unwrap()
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(cols, ["id", "k", "name"]);

    let summary = query_one(
        &ctx,
        "SELECT count(*) AS n, count(name) AS hit, sum(CASE WHEN k = '2' AND name IS NULL THEN 1 ELSE 0 END) AS miss FROM out",
    )
    .await;
    // 20000 行、k='2'（2, 5, ..., 20000）は 6667 行でミスヒット（NULL）、それ以外の 13333 行はヒット
    assert!(summary.contains("| 20000 | 13333 | 6667 |"), "{summary}");

    // 値の対応も正しいこと
    let wrong = query_one(
        &ctx,
        "SELECT count(*) AS wrong FROM out WHERE (k = '0' AND name <> 'zero') OR (k = '1' AND name <> 'one')",
    )
    .await;
    assert!(wrong.contains("| 0     |"), "{wrong}");
}

/// GROUPBY（リファレンス 5章）: key= ごとの sum/min/max/count/mean。NULL は無視し、NULL キーは1グループ。
/// 出力は key= の昇順（NULL は最後）。同じ変数に複数の集計があるときだけ列名に集計名が付く。
/// IF の中の GROUPBY は実行されたときだけ加える。1パスで複数の集計を出力できる。
#[tokio::test]
async fn group_by_の集計() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();

    write(
        &ctx,
        "SELECT column1 AS k, column2 AS s, column3 AS n, column4 AS x FROM (VALUES
            ('b', 'q', 10, 1.5), ('a', 'z', CAST(NULL AS BIGINT), 2.0), ('b', 'p', 30, CAST(NULL AS DOUBLE)),
            (CAST(NULL AS VARCHAR), 'r', 5, 4.0), ('a', CAST(NULL AS VARCHAR), 7, 1.0), (CAST(NULL AS VARCHAR), 's', 6, 8.0))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  GROUPBY t.g1 key=k sum=(n x) min=s max=(n s) mean=x;
  IF n >= 10 THEN GROUPBY t.g2 key=(s k) sum=n;
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();

    ctx.register_parquet("g1", &format!("{dir}/g1.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    ctx.register_parquet("g2", &format!("{dir}/g2.parquet"), ParquetReadOptions::default())
        .await
        .unwrap();
    // 並べ替えずにそのまま読む（ファイルの中の並びが key= の昇順であることを確認する）
    // NULL キーは1グループで最後。a の s_min は NULL を無視して z
    let g1 = query_one(&ctx, "SELECT * FROM g1").await;
    let expected = "\
+---+-------+-------+-------+-------+-------+--------+
| k | n_sum | x_sum | s_min | n_max | s_max | x_mean |
+---+-------+-------+-------+-------+-------+--------+
| a | 7     | 3.0   | z     | 7     | z     | 1.5    |
| b | 40    | 1.5   | p     | 30    | q     | 1.5    |
|   | 11    | 12.0  | r     | 6     | s     | 6.0    |
+---+-------+-------+-------+-------+-------+--------+";
    assert_eq!(g1, expected);

    // IF の中: n >= 10 の行だけ。集計が1つの変数は列名がそのまま（n）
    let g2 = query_one(&ctx, "SELECT * FROM g2").await;
    let expected = "\
+---+---+----+
| s | k | n  |
+---+---+----+
| p | b | 30 |
| q | b | 10 |
+---+---+----+";
    assert_eq!(g2, expected);
}

/// ユーザ仮想データセット（.vds。リファレンス 18章）。
/// エンジンは増分 _STEP_ を 0, 1, 2, ... と数えて本体を実行し、OUTPUT; の行のうち where= に合う行を rows= 行渡す。
#[tokio::test]
async fn ユーザ仮想データセット() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    // 処理日から _STEP_ 日後の日付・曜日名・経過日数。日曜は返さない
    std::fs::write(
        tmp.path().join("期間.vds"),
        "DATASET key=(処理日 date) keep=(日付 曜日名 経過日数);
  日付 = 処理日 + _STEP_;
  曜日名 = substr('日月火水木金土', weekday(日付), 1);
  経過日数 = _STEP_;
  IF 曜日名 ^= '日' THEN OUTPUT;
END;",
    )
    .unwrap();
    write(
        &ctx,
        "SELECT column1 AS id, CAST(column2 AS DATE) AS 受付日 FROM (VALUES (1, '2026-12-18'), (2, NULL))",
        &format!("{dir}/in.parquet"),
    )
    .await;

    // 内側の FOREACH（受付日 を引数 処理日 に渡す。経過日数 ^= 3 で絞る）と LOOKUP（先頭の1行）
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.in;
  LOOKUP t.期間 keep=曜日名 key=(受付日 -> 処理日);
  受付曜日 = 曜日名;
  FOREACH t.期間 keep=(日付 曜日名 経過日数) key=(受付日 -> 処理日) where=(経過日数 ^= 3) rows=5;
    OUTPUT t.out;
  END;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
    let stat = result.stats.iter().find(|s| s.starts_with("FOREACH t.期間")).unwrap();
    // 受付日が NULL の行も1回と数える（0行）。12-18〜12-24 の 7 回呼び、日曜の 12-20 は返らない
    assert!(stat.contains("呼び出し 2 回、増分 7 回（キャッシュに当たった 0 回、0.0%）で作った行 6 行 → where= に合って渡した行 5 行"), "{stat}");
    assert!(stat.ends_with("where=: 経過日数 ^= 3"), "{stat}");
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    // 12-20 は日曜なので返らず、12-21 は経過日数 3 で除く。受付日が NULL の行は0行
    let out = query_one(&ctx, "SELECT id, 受付曜日, 日付, 曜日名, 経過日数 FROM o").await;
    let expected = "\
+----+----------+------------+--------+----------+
| id | 受付曜日 | 日付       | 曜日名 | 経過日数 |
+----+----------+------------+--------+----------+
| 1  | 金       | 2026-12-18 | 金     | 0        |
| 1  | 金       | 2026-12-19 | 土     | 1        |
| 1  | 金       | 2026-12-22 | 火     | 4        |
| 1  | 金       | 2026-12-23 | 水     | 5        |
| 1  | 金       | 2026-12-24 | 木     | 6        |
+----+----------+------------+--------+----------+";
    assert_eq!(out, expected);

    // STREAM（key= は定数）。rows= に届く前に上限に届いたので、打ち切ってパンドラの箱へ
    let src = format!(
        "LIB_W 暦 '{dir}';
STREAM 暦.期間 keep=(日付 経過日数) key=('2026-12-30'd -> 処理日) rows=10;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions { vds_row_limit: 4, ..RunOptions::default() }).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    let expected = "\
+------------+----------+
| 日付       | 経過日数 |
+------------+----------+
| 2026-12-30 | 0        |
| 2026-12-31 | 1        |
| 2027-01-01 | 2        |
| 2027-01-02 | 3        |
+------------+----------+";
    assert_eq!(shown, expected);
    assert_eq!(result.pandora.lines(), ["2行目 STREAM 暦.期間: rows= の行数に届く前に、定義を呼んだ回数が上限（4 回）に達したため、そこまでで打ち切りました（where= に合う行がめったに無い、定義が OUTPUT; しない、などを確認してください。上限は起動引数 --vds-row-limit=回数 で変えられます）（1 回。最初: 処理日 = 2026-12-30）"]);

    // 本体の実行時エラーは、定義ファイルの名前・行番号と、その時の引数・増分の値を付ける
    std::fs::write(
        tmp.path().join("誤り.vds"),
        "DATASET key=(処理日 date) keep=(大);\n  大 = 9223372036854775807 + _STEP_;\n  OUTPUT;\nEND;",
    )
    .unwrap();
    let src = format!("LIB_W 暦 '{dir}';\nSTREAM 暦.誤り keep=大 key=('2026-12-30'd -> 処理日) rows=3;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("誤り.vds: 2行目: "), "{e}");
    assert!(e.contains("（処理日 = 2026-12-30, _STEP_ = 1）"), "{e}");

    // 行を返さない定義も、上限の回数で打ち切ってパンドラの箱へ（終わらないループの歯止め）
    std::fs::write(
        tmp.path().join("誤り.vds"),
        "DATASET key=(処理日 date) keep=(大);\n  大 = 1;\n  IF _STEP_ < 0 THEN OUTPUT;\nEND;",
    )
    .unwrap();
    let result = run(&parse(&src).unwrap(), &RunOptions { vds_row_limit: 5, ..RunOptions::default() }).await.unwrap();
    assert!(probe(&result).iter().all(|b| b.num_rows() == 0));
    assert!(result.pandora.lines()[0].contains("定義を呼んだ回数が上限（5 回）に達したため"), "{:?}", result.pandora.lines());

    // 引数を渡さなければコンパイル時にエラー
    let src = format!("LIB_W 暦 '{dir}';\nSTREAM 暦.期間 keep=日付 rows=3;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("STREAM 暦.期間: key= で引数「処理日」を渡してください（STREAM の key= には定数を書きます。例: key=('2026-01-01'd -> 処理日)）"), "{e}");
    // STREAM の中（LOOKUP・FOREACH）では PDV の変数も渡せるので、変数の例を出す
    let src = format!("LIB_W 暦 '{dir}';\nSTREAM sys.for keep=i rows=1;\n  LOOKUP 暦.期間 keep=日付;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("LOOKUP 暦.期間: key= で引数「処理日」を渡してください（例: key=(変数 -> 処理日)）"), "{e}");

    // 構文の誤りはファイル名と行番号付き
    std::fs::write(tmp.path().join("期間.vds"), "DATASET range=(日付 date) keep=(年);\n  年 = 1;\n  OUTPUT;\nEND;").unwrap();
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("期間.vds: 1行目 9文字目: DATASET のオプション range= には対応していません"), "{e}");

    // 同じ名前の .vds があるデータセットには OUTPUT できない
    let src = format!("LIB_W 暦 '{dir}';\nSTREAM sys.for keep=(i -> 番号) rows=1;\n  OUTPUT 暦.期間;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("OUTPUT 暦.期間: 同じ名前の定義（.vds・.ysgio）があるので、書き出せません"), "{e}");
}

/// .vds は1つの増分で0行や複数行を返してもよい（リファレンス 18章）。行は増分の順・同じ増分の中は OUTPUT; の順で、
/// where= に合う行を数えて rows= に届いたら、それ以上は作らない。
#[tokio::test]
async fn ユーザ仮想データセットの複数行() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(
        tmp.path().join("組.vds"),
        "DATASET key=(開始 int) keep=(値 区分);
  値 = 開始 + _STEP_;
  IF mod(値, 3) = 0 THEN do;
    区分 = 'a';
    OUTPUT;
    区分 = 'b';
    OUTPUT;
  END;
  ELSE IF mod(値, 3) = 1 THEN do;
    区分 = 'x';
    OUTPUT;
  END;
END;",
    )
    .unwrap();
    // (where=, rows=, 結果, 増分の回数・作った行・渡した行)
    let cases = [
        ("", 4, "1x 3a 3b 4x", "増分 4 回（キャッシュに当たった 0 回、0.0%）で作った行 4 行 → where= に合って渡した行 4 行"),
        // 3 の増分で 2 行作るが、3b は where= で除く
        (" where=(区分 ^= 'b')", 3, "1x 3a 4x", "増分 4 回（キャッシュに当たった 0 回、0.0%）で作った行 4 行 → where= に合って渡した行 3 行"),
        // 同じ増分の途中で rows= に届いたら、残りの行は渡さない
        ("", 2, "1x 3a", "増分 3 回（キャッシュに当たった 0 回、0.0%）で作った行 3 行 → where= に合って渡した行 2 行"),
    ];
    for (filter, obs, expected, stat) in cases {
        let src = format!("LIB_W 暦 '{dir}';\nSTREAM 暦.組 keep=(値 区分) key=(1 -> 開始){filter} rows={obs};\n  組 = str(値) || 区分;\nRUN;");
        let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
        let got: Vec<String> = shown
            .lines()
            .skip(3)
            .filter(|l| l.starts_with("| "))
            .map(|l| l.split('|').nth(3).unwrap().trim().to_string())
            .collect();
        assert_eq!(got.join(" "), expected, "{filter} rows={obs}");
        let s = result.stats.iter().find(|s| s.contains("（仮想データセット）")).unwrap();
        assert!(s.contains(stat), "{filter} rows={obs}: {s}");
    }
}

/// 式の計算でエラーにせず NULL にしたもの（0 で割る・存在しない日付・範囲を超える日付）はパンドラの箱に入る（spec §7）。
/// .vds の本体の中の出来事には、定義ファイル名が付く
#[tokio::test]
async fn 計算で_null_にしたものはパンドラの箱() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(tmp.path().join("比.vds"), "DATASET keep=(比);\n  比 = 1 / 0;\n  OUTPUT;\nEND;").unwrap();
    let src = format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=(i -> 番号) rows=4;
   割合 = 10 / (番号 - 1);
   IF 1 / 0 > 1 THEN x = 1;
   日 = ymd(2026, 2, 27 + 番号);
   累計 += 1.5 / 0;
   遠い = '2026-01-01'd + 99999999999;
   FOREACH t.比 keep=比 rows=2;
   END;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    // 行番号の順（.vds の中の 2行目 が先）
    assert_eq!(
        result.pandora.lines(),
        [
            "2行目 比.vds 代入: 0 で割ったため NULL にしました（8 回。最初: 1 / 0）",
            "3行目 代入: 0 で割ったため NULL にしました（1 回。最初: 10 / 0）",
            "4行目 IF: 0 で割ったため NULL にしました（4 回。最初: 1 / 0）",
            "5行目 代入: 存在しない日付のため NULL にしました（3 回。最初: ymd(2026, 2, 29)）",
            "6行目 加算: 0 で割ったため NULL にしました（4 回。最初: 1.5 / 0）",
            "7行目 代入: 扱える範囲を超える日付になったため NULL にしました（4 回。最初: 2026-01-01 + 99999999999）",
        ]
    );
}

/// データセットの並び（spec §4.1・リファレンス 4章）: 1スレッドと4スレッドで、
/// GROUPBY の結果も OUTPUT の行（順番は保証しないので並べ替えて比べる）も同じになる。
/// LOOKUP・内側 FOREACH のディスクの索引（spec §6 の M-4）: メモリの予算を小さくしてディスクの索引にしても、
/// 結果・統計（読み込み行数・キーの数・同キー再出現・1キーあたり最大）・パンドラの箱（同じキーの行が複数あったキー・sortkey= で順番の決まらないキー）は同じ。
/// 1つのキーの行が塊（1024 行）をまたぐ場合、キーが複数列の場合、中間ファイルが 64 個より多い場合も確かめる
#[tokio::test]
async fn lookup_と内側_foreach_のディスクの索引() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT value AS id, value % 2500 AS k,
                CASE WHEN value % 3 = 0 THEN 'とても長い名前の取引先_a' ELSE 'b' END AS s,
                CASE WHEN value % 7 = 0 THEN NULL ELSE value % 2 END AS o,
                value * 10 AS v, value % 3 AS g
         FROM generate_series(1, 6000)",
        &format!("{dir}/m.parquet"),
    )
    .await;
    let mut outputs = Vec::new();
    for budget in [usize::MAX, 20_000] {
        let tag = if budget == usize::MAX { "mem" } else { "disk" };
        let src = format!(
            "LIB_W t '{dir}';
STREAM sys.for keep=i rows=600;
  k = mod(i * 7, 2600);
  名前 = 'b';
  IF mod(i, 3) = 0 THEN 名前 = 'とても長い名前の取引先_a';
  LOOKUP t.m keep=(v -> lv id -> lid) key=(k -> k);
  LOOKUP t.m keep=(v -> lv2) key=(k -> k 名前 -> s);
  gi = mod(i, 4);
  合計 = 0;
  FOREACH t.m keep=(v -> gv) key=(gi -> g) sortkey=(o s);
    n ++;
    合計 = 合計 + gv;
    IF n = 1 THEN 最初 = gv;
    最後 = gv;
  END;
  OUTPUT t.o{tag};
RUN;"
        );
        let opts = RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() };
        let result = run(&parse(&src).unwrap(), &opts).await.unwrap();
        let disk: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.contains("参照データを並べ替えてディスクに置き")).collect();
        assert_eq!(disk.len(), if budget == usize::MAX { 0 } else { 3 }, "{tag}: {:?}", result.stats);
        if budget != usize::MAX {
            // 中間ファイルが 64 個より多い（何段かに分けてマージする）
            let runs: usize = disk[0].split("中間ファイル ").nth(1).unwrap().split(' ').next().unwrap().parse().unwrap();
            assert!(runs > 64, "{disk:?}");
        }
        let table_stats: Vec<String> = result
            .stats
            .iter()
            .filter(|s| (s.starts_with("LOOKUP t.m") || s.starts_with("FOREACH t.m")) && !s.contains("ディスクに置き"))
            .map(|s| s.to_string())
            .collect();
        assert_eq!(table_stats.len(), 5, "{:?}", result.stats);
        ctx.register_parquet(format!("o{tag}"), &format!("{dir}/o{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        let shown = query_one(&ctx, &format!("SELECT * FROM o{tag}")).await;
        outputs.push((tag, shown, table_stats, result.pandora.lines()));
    }
    let (_, shown, stats, pandora) = &outputs[0];
    let (_, shown2, stats2, pandora2) = &outputs[1];
    assert_eq!(shown, shown2);
    assert_eq!(stats, stats2);
    assert_eq!(pandora, pandora2);
    assert!(pandora.iter().any(|l| l.contains("最初に読んだ1件を選びました")) && pandora.iter().any(|l| l.contains("その行どうしの順番は決まっていません")), "{pandora:?}");
    // g = 1, 2 は 2000 行ずつ（塊をまたぐ）。gi = 3 は無い
    assert!(stats.iter().any(|s| s.contains("1キーあたり最大 2000 件")), "{stats:?}");
    assert!(shown.contains("| 1   | 7    |"), "{shown}");
}

/// 内側 FOREACH の sortkey=: 小さい順（NULL は最後）に回る。列は keep= に無くてもよく、大文字小文字は区別しない。
/// 値まで同じ行があれば、パンドラの箱で知らせる（メモリの表でも、ディスクの索引でも同じ）
#[tokio::test]
async fn foreach_の_sort_の順に回る() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS k, column2 AS \"No\", column3 AS s, column4 AS v FROM (VALUES
            ('A', 3, 'x', 'a3'), ('B', 2, 'x', 'b2'), ('A', NULL, 'x', 'a-null'), ('A', 1, 'y', 'a1y'),
            ('B', 1, 'x', 'b1'), ('A', 1, 'x', 'a1x'), ('A', 3, 'x', 'a3-2'), (NULL, 1, 'x', 'n'), ('B', 1, NULL, 'b1-null'))",
        &format!("{dir}/m.parquet"),
    )
    .await;
    for budget in [usize::MAX, 1] {
        let go = |body: &str| {
            let src = format!("LIB_W t '{dir}';\nSTREAM sys.for keep=i rows=1;\n  k1 = 'A'; k2 = 'B'; 並び = '';\n{body}\n  OUTPUT t.o;\nRUN;");
            async move { run(&parse(&src).unwrap(), &RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() }).await }
        };
        for (body, want, tie) in [
            ("FOREACH t.m keep=v key=(k1 -> k) sortkey=(no s); 並び = 並び || v || ' '; END;", "a1x a1y a3 a3-2 a-null", Some("1 回。最初: k = 'A', No = 3, s = 'x'")),
            ("FOREACH t.m keep=v key=(k2 -> k) sortkey=(No s); 並び = 並び || v || ' '; END;", "b1 b1-null b2", Some("k = 'A'")),
            ("FOREACH t.m keep=(v s) key=(k2 -> k) sortkey=(s no); 並び = 並び || v || ' '; END;", "b1 b2 b1-null", Some("k = 'A'")),
            // key= を省くと、全部の行を並べて回る（値は全部違う）
            ("FOREACH t.m keep=v sortkey=v; 並び = 並び || v || ' '; END;", "a-null a1x a1y a3 a3-2 b1 b1-null b2 n", None),
        ] {
            let result = go(body).await.unwrap();
            ctx.deregister_table("o").unwrap();
            ctx.register_parquet("o", &format!("{dir}/o.parquet"), ParquetReadOptions::default()).await.unwrap();
            let shown = query_one(&ctx, "SELECT trim(\"並び\") AS x FROM o").await;
            assert!(shown.contains(&format!("| {want} |")), "{budget} {body}\n{shown}");
            let lines = result.pandora.lines().join("\n");
            match tie {
                Some(t) => assert!(lines.contains("sortkey= の値まで同じ行が複数あるため、その行どうしの順番は決まっていません") && lines.contains(t), "{budget} {body}\n{lines}"),
                None => assert!(!lines.contains("sortkey="), "{lines}"),
            }
        }
        let e = go("FOREACH t.m keep=v key=(k1 -> k) sortkey=無い; END;").await.err().unwrap().to_string();
        assert!(e.contains("参照データに列「無い」がありません"), "{e}");
    }
}

/// sortkey= の列に番号が文字列で入っていて、文字の順と数の順が食い違うときは、パンドラの箱で知らせる（メモリの表でも、ディスクの索引でも同じ）
#[tokio::test]
async fn foreach_の_sortkey_の番号が文字列なら知らせる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS k, column2 AS no, column3 AS pad, column4 AS code, CAST(column2 AS BIGINT) AS n, column5 AS g FROM (VALUES
            ('A', '1', '001', '1', 'x'), ('A', '2', '002', '2', 'x'), ('A', '10', '010', '10', 'x'), ('A', '20', '020', '20', 'y'), ('A', NULL, NULL, NULL, 'z'),
            ('B', '3', '003', 'A1', 'x'), ('B', '100', '100', '7', 'x'), ('B', '20', '020', '8', 'x'),
            ('C', '5', '005', '5', 'x'), ('C', '6', '006', '6', 'x'))",
        &format!("{dir}/m.parquet"),
    )
    .await;
    for budget in [usize::MAX, 1] {
        for (keys, want) in [
            // A は 1 10 2 20、B は 100 20 3、C は 5 6（食い違わない）。例は、読んだ順がいちばん早い行（A の 2）
            ("key=k sortkey=no", Some("（2 回。最初: k = 'A', no = '10' の次に '2'）")),
            // 左の列で順番が決まれば、右の列は見ない（A の x の中だけで食い違う）
            ("key=k sortkey=(g no)", Some("（2 回。最初: k = 'A', no = '10' の次に '2'）")),
            // key= を省いた形（全部の行を並べるので、2 の前は 100）
            ("sortkey=no", Some("（1 回。最初: no = '100' の次に '2'）")),
            // 桁がそろっている・数値の列・番号でない値が混ざる列は、知らせない
            ("key=k sortkey=pad", None),
            ("key=k sortkey=n", None),
            ("key=k sortkey=code", None),
        ] {
            let src = format!("LIB t '{dir}';\nSTREAM sys.for keep=i rows=1;\n  k = 'A';\n  FOREACH t.m keep=(no -> v) {keys};\n    OUTPUT work.o;\n  END;\nRUN;");
            let opts = RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() };
            let lines = run(&parse(&src).unwrap(), &opts).await.unwrap().pandora.lines().join("\n");
            match want {
                Some(w) => assert!(lines.contains("sortkey= の列「no」は文字列なので、文字の順で回します") && lines.contains(w), "{budget} {keys}\n{lines}"),
                None => assert!(!lines.contains("文字の順"), "{budget} {keys}\n{lines}"),
            }
        }
    }
}

/// GROUPBY のスピル（spec §6 の M-2）: メモリの予算を小さくして中間ファイルに逃がしても、結果と出力の順番は同じ。
/// 中間ファイルが多いとき（64 個より多い）は何段かに分けてマージする。並列のときも同じ
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_by_のスピル() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    for i in 1..=6 {
        let (a, b) = (i * 1000 - 999, i * 1000);
        write(&ctx, &format!("SELECT value AS id FROM generate_series({a}, {b})"), &format!("{dir}/p{i}.parquet")).await;
    }
    let mut outputs = Vec::new();
    for (threads, budget) in [(1, usize::MAX), (1, 20_000), (4, usize::MAX), (4, 20_000)] {
        let tag = format!("{threads}_{}", if budget == usize::MAX { "mem" } else { "spill" });
        let src = format!(
            "LIB_W t '{dir}';
STREAM t.p: parallel=file;
  k = mod(id, 1500);
  s = 'とても長い名前の取引先_' || str(mod(id, 3));
  IF mod(id, 11) = 0 THEN s = null;
  名前 = s;
  件 = 0;
  IF s is not null THEN 件 = 1;
  x = id * 0.5;
  d = '2026-01-01'd + mod(id, 100);
  GROUPBY t.g{tag} key=(k s) sum=(id 件) mean=x min=d;
  GROUPBY t.h{tag} key=s min=名前 max=k;
RUN;"
        );
        let opts = RunOptions { threads, memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() };
        let result = run(&parse(&src).unwrap(), &opts).await.unwrap();
        // g（2045 グループ）だけがスピルし、h（4 グループ）は予算に収まる
        let spilled = result.stats.iter().filter(|s| s.contains("メモリの予算を超えたため（メモリの予算 ") && s.contains("：指定した値）、途中の集計を中間ファイルに")).count();
        assert_eq!(spilled, if budget == usize::MAX { 0 } else { 1 }, "{tag}: {:?}", result.stats);
        // 中間ファイルは消してある
        let left: Vec<_> = std::fs::read_dir(tmp.path()).unwrap().filter_map(|e| e.ok()).filter(|e| e.file_name().to_string_lossy().contains("_spill_")).collect();
        assert!(left.is_empty(), "{tag}: {left:?}");
        ctx.register_parquet(format!("g{tag}"), &format!("{dir}/g{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        ctx.register_parquet(format!("h{tag}"), &format!("{dir}/h{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        // ORDER BY を付けずに読み、出力の順番（key= の昇順、NULL は最後）も比べる
        outputs.push((tag.clone(), query_one(&ctx, &format!("SELECT * FROM g{tag}")).await, query_one(&ctx, &format!("SELECT * FROM h{tag}")).await));
    }
    let (_, g, h) = &outputs[0];
    for (tag, g2, h2) in &outputs[1..] {
        assert_eq!(g, g2, "{tag}");
        assert_eq!(h, h2, "{tag}");
    }
    // k = 0 の行（id = 1500, 3000, 4500, 6000）。s は mod(id, 3) = 0、3000 は 11 で割り切れないので NULL にならない
    assert!(g.contains("| 0    | とても長い名前の取引先_0 | 15000 | 4  | 1875.0 | 2026-01-01 |"), "{g}");
    assert_eq!(g.lines().filter(|l| l.starts_with("| ")).count() - 1, 1500 + 545, "{g}");
    assert!(h.contains("| とても長い名前の取引先_2 | とても長い名前の取引先_2 | 1499 |"), "{h}");
}

/// データセットの並びを parallel=file・--threads=4 で並列にしても、GROUPBY と OUTPUT の結果は1スレッドの場合と同じ。
/// parallel=file では _PARALLEL_ID_ 列が付き、RECALL の key= に _PARALLEL_ID_ を含めればデータセットごとに数えられる（含めず conflict= も無ければエラー）。
/// parallel= が無ければ、--threads=4 でも1本で読む
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn データセットの並びを並列に処理しても結果は同じ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    for i in 1..=6 {
        let (a, b) = (i * 1000 - 999, i * 1000);
        write(&ctx, &format!("SELECT value AS id, value % 7 AS k FROM generate_series({a}, {b})"), &format!("{dir}/p{i}.parquet")).await;
    }
    write(&ctx, "SELECT value AS k, value * 10 AS w FROM generate_series(0, 5)", &format!("{dir}/m.parquet")).await;

    for threads in [1, 4] {
        let src = format!(
            "LIB_W t '{dir}';
STREAM t.p: parallel=file;
  LOOKUP t.m keep=w key=k;
  RECALL key=_PARALLEL_ID_ keep=件数;
  件数 ++;
  有 = 0;
  IF w is not null THEN 有 = 1;
  GROUPBY t.g{threads} key=k sum=(id 有);
  x = id * 0.5;
  GROUPBY t.f{threads} key=k sum=x;
  OUTPUT t.o{threads};
RUN;"
        );
        let opts = RunOptions { threads, ..RunOptions::default() };
        let result = run(&parse(&src).unwrap(), &opts).await.unwrap();
        assert!(result.stats.iter().any(|s| s.contains("データセット 6 個")), "{:?}", result.stats);
        let line = format!("parallel=file: データセット 6 個 → 並列の領域 6 個（_PARALLEL_ID_ 1〜6）を {threads} スレッドで処理");
        assert!(result.stats.iter().any(|s| s.contains(&line)), "{:?}", result.stats);
        // 実数の sum= は、並列にしたときだけ最後の桁が変わりうることを知らせる
        let noted = result.stats.iter().filter(|s| s.contains("最後の桁が実行ごとに変わることがあります")).count();
        assert_eq!(noted, if threads > 1 { 1 } else { 0 }, "{:?}", result.stats);
        ctx.register_parquet(format!("g{threads}"), &format!("{dir}/g{threads}.parquet"), ParquetReadOptions::default()).await.unwrap();
        ctx.register_parquet(format!("o{threads}"), &format!("{dir}/o{threads}.parquet"), ParquetReadOptions::default()).await.unwrap();
    }
    let g1 = query_one(&ctx, "SELECT * FROM g1 ORDER BY k").await;
    assert_eq!(g1, query_one(&ctx, "SELECT * FROM g4 ORDER BY k").await);
    assert!(g1.contains("| 6 | 2572714 | 0   |"), "{g1}"); // k=6 はマスタに無いので w は NULL
    let o1 = query_one(&ctx, "SELECT * FROM o1 ORDER BY id").await;
    assert_eq!(o1, query_one(&ctx, "SELECT * FROM o4 ORDER BY id").await);
    // _PARALLEL_ID_ 列（データセットの順に 1 から）と、RECALL でデータセットごとに数えた件数
    let firsts = query_one(&ctx, "SELECT \"_PARALLEL_ID_\" AS p, min(id) AS lo, min(\"件数\") AS mn, max(\"件数\") AS mx FROM o4 GROUP BY 1 ORDER BY 1").await;
    assert!(firsts.contains("| 1 | 1    | 1  | 1000 |"), "{firsts}");
    assert!(firsts.contains("| 6 | 5001 | 1  | 1000 |"), "{firsts}");
    // RECALL の key= に _PARALLEL_ID_ が無く conflict= も無ければエラー
    let src = format!("LIB_W t '{dir}';\nSTREAM t.p: parallel=file;\n  RECALL key=k keep=件数;\n  件数 ++;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("3行目: parallel= では、RECALL は並列の領域（parallel=file ならファイル、parallel=rowgroup なら Row Group）ごとに値を持ちます。"), "{e}");
    assert!(e.contains("例: RECALL key=(_PARALLEL_ID_ k) keep=件数;"), "{e}");
    assert!(e.contains("領域で分けずに数えるなら conflict=error か conflict=box を書きます"), "{e}");
    // conflict=: k はどのデータセットにも出てくるので、error は止まり、box は箱で知らせる
    let src = format!("LIB_W t '{dir}';
STREAM t.p: parallel=file;
  RECALL key=k keep=件数 conflict=error;
  件数 ++;
RUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.err().unwrap().to_string();
    assert!(e.contains("3行目: RECALL: conflict=error: 同じキーが2つの並列の領域に出てきました（k = 0（t.p1 と t.p2）。ほかに 6 個）"), "{e}");
    let result = run(&parse(&src.replace("conflict=error", "conflict=box")).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
    let boxed = result.pandora.lines().join("
");
    assert!(boxed.contains("同じキーが2つ以上の並列の領域に出てきました（値は領域ごとに数えたものです）") && boxed.contains("7 回") && boxed.contains("k = 0（t.p1 と t.p2）"), "{boxed}");
    assert!(result.stats.iter().any(|s| s.contains("RECALL（3行目）: キー 42 個（並列の領域 6 個ごとに値を持ちます）")), "{:?}", result.stats);
    // id はデータセットごとに分かれているので、ぶつからない（1本で読んだ場合と同じ）
    let src = src.replace("key=k", "key=id");
    let result = run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
    assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
    // key= に _PARALLEL_ID_ を含めたら conflict= は書けない
    let src = src.replace("key=id", "key=(_PARALLEL_ID_ id)");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("key= に _PARALLEL_ID_ を含めたときは conflict= を書けません"), "{e}");
    // parallel= が無ければ、--threads=4 でも1本で読む（RECALL はファイルをまたいで続く）
    let src = format!("LIB_W t '{dir}';\nSTREAM t.p:;\n  RECALL key=k keep=件数;\n  件数 ++;\nRUN;");
    let result = run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
    assert!(result.stats.iter().any(|s| s.contains("（スレッド 1。")), "{:?}", result.stats);
}

/// データセットの並びで、使う列が無い・型が違うデータセットがあればエラー（spec §4.1）
#[tokio::test]
async fn エラー_データセットの並びの列がそろっていない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT 1 AS id, 2 AS k", &format!("{dir}/a1.parquet")).await;
    write(&ctx, "SELECT 1 AS id", &format!("{dir}/a2.parquet")).await;
    write(&ctx, "SELECT 1 AS id, 'x' AS k", &format!("{dir}/b2.parquet")).await;
    let e = run(&parse(&format!("LIB_W t '{dir}';\nSTREAM t.a:; RUN;")).unwrap(), &RunOptions::default())
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("2行目: STREAM t.a1 t.a2: データセット「t.a2」に列「k」がありません（t.a1 にはあります）"), "{e}");
    // keep= で使う列だけなら、ほかの列が無くてもよい
    run(&parse(&format!("LIB_W t '{dir}';\nSTREAM t.a: keep=id; RUN;")).unwrap(), &RunOptions::default()).await.unwrap();
    let e = run(&parse(&format!("LIB_W t '{dir}';\nBIND ds 二つ = (a1 b2);\nSTREAM t.@二つ; RUN;")).unwrap(), &RunOptions::default())
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("列「k」の型がデータセットによって違います（t.a1: 整数、t.b2: 文字列）"), "{e}");
}

/// データセットの並びで、整数の幅が違う列（Int32 と Int64）は、書き出すときに広い方（Int64）にそろえる。
/// 1つ目の型（Int32）のまま書き出すと、2つ目のファイルの収まらない値がエラーになるため
#[tokio::test]
async fn データセットの並びで整数の幅が違う列は広い方で書き出す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT CAST(1 AS INT) AS n", &format!("{dir}/a1.parquet")).await;
    write(&ctx, "SELECT CAST(5000000000 AS BIGINT) AS n", &format!("{dir}/a2.parquet")).await;
    let src = format!("LIB_W t '{dir}';\nSTREAM t.a:;\n  OUTPUT t.out;\nRUN;");
    run(&parse(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }).await.unwrap();
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let out = query_one(&ctx, "SELECT n, arrow_typeof(n) AS t FROM o ORDER BY n").await;
    assert!(out.contains("| 5000000000 | Int64 |"), "{out}");
}

/// 元の列の型（Int32）に入らない値を書き出そうとするとエラー（黙って NULL にしない）。
/// 新しい変数は 64ビット整数なので入る
#[tokio::test]
async fn エラー_狭い整数の列に入らない値() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT CAST(3 AS INT) AS n", &format!("{dir}/a.parquet")).await;
    let src = format!("LIB_W t '{dir}';\nSTREAM t.a;\n  n = n * 5000000000;\n  OUTPUT t.out;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(
        e.contains("4行目: 列 n の値 15000000000 は、列の型 Int32（-2147483648〜2147483647）に入りません（桁あふれ）"),
        "{e}"
    );
    assert!(!e.contains("4行目: 4行目"), "{e}");
    let src = format!("LIB_W t '{dir}';\nSTREAM t.a;\n  m = n * 5000000000;\n  OUTPUT t.out;\nRUN;");
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let out = query_one(&ctx, "SELECT n, m FROM o").await;
    assert!(out.contains("| 3 | 15000000000 |"), "{out}");
}

/// 日時（spec §3.9）: 単位の違う列（ミリ秒・ナノ秒）もマイクロ秒にそろえて比較できる。書き出すときは元の型に戻す。
/// ナノ秒を読んで落ちた細かい部分、ミリ秒の列に書くときに落ちた細かい部分はパンドラの箱に入れる
#[tokio::test]
async fn 日時の単位をそろえる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS id,
                arrow_cast(CAST(column2 AS TIMESTAMP), 'Timestamp(Millisecond, None)') AS ミリ,
                arrow_cast(CAST(column3 AS TIMESTAMP), 'Timestamp(Nanosecond, None)') AS ナノ
         FROM (VALUES (1, '2026-01-01 10:00:00.123', '2026-01-01 10:00:00.123'),
                      (2, '2026-01-01 10:00:00', '2026-01-01 10:00:00.000001999'))",
        &format!("{dir}/a.parquet"),
    )
    .await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.a;
  同じ = (ミリ = ナノ);
  後 = (ナノ > ミリ);
  写し = ナノ;
  ミリ = ナノ;
  OUTPUT t.out;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert_eq!(
        result.pandora.lines(),
        [
            "2行目 STREAM t.a: ナノ秒の日時を読み、マイクロ秒より細かい部分を切り捨てました（1 回。最初: 2026-01-01 10:00:00.000001999（ナノ秒の値 1767261600000001999））",
            "7行目 OUTPUT: 日時を列の単位で書くため、それより細かい部分を切り捨てました（1 回。最初: ミリ = 2026-01-01 10:00:00.000001（列の単位 Millisecond））",
        ]
    );
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let out = query_one(
        &ctx,
        "SELECT id, 同じ, 後, CAST(ミリ AS VARCHAR) AS ミリ, arrow_typeof(ミリ) AS ミリの型,
                CAST(写し AS VARCHAR) AS 写し, arrow_typeof(写し) AS 写しの型 FROM o ORDER BY id",
    )
    .await;
    let expected = "\
+----+-------+-------+-------------------------+---------------+----------------------------+---------------+
| id | 同じ  | 後    | ミリ                    | ミリの型      | 写し                       | 写しの型      |
+----+-------+-------+-------------------------+---------------+----------------------------+---------------+
| 1  | true  | false | 2026-01-01T10:00:00.123 | Timestamp(ms) | 2026-01-01T10:00:00.123    | Timestamp(µs) |
| 2  | false | true  | 2026-01-01T10:00:00     | Timestamp(ms) | 2026-01-01T10:00:00.000001 | Timestamp(µs) |
+----+-------+-------+-------------------------+---------------+----------------------------+---------------+";
    assert_eq!(out, expected);
}

/// 日時の定数・計算・関数（spec §3.9）。where= で日時の定数と比べる条件は DataFusion に渡しても、
/// ミリ秒の列とマイクロ秒の定数の比較・タイムゾーン付きの列の比較で、エンジンと同じ結果になる
#[tokio::test]
async fn 日時の定数と計算() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        "SELECT column1 AS id,
                arrow_cast(CAST(column2 AS TIMESTAMP), 'Timestamp(Millisecond, None)') AS 受付,
                arrow_cast(CAST(column2 AS TIMESTAMP), 'Timestamp(Microsecond, Some(\"UTC\"))') AS 受付utc
         FROM (VALUES (1, '2026-01-01 10:00:00'), (2, '2026-01-01 10:00:00.001'), (3, '2026-01-02 23:30:00'))",
        &format!("{dir}/a.parquet"),
    )
    .await;
    for cond in ["受付 > '2026-01-01 10:00:00.0005'dt", "受付utc > '2026-01-01 10:00:00.0005'dt"] {
        let src = format!(
            "LIB_W t '{dir}';
STREAM t.a keep=(id 受付) where=({cond});
  一時間後 = 受付 + 3600;
  経過 = '2026-01-03 00:00:00'dt - 受付;
  時 = hour(受付);
  日 = datepart(受付);
  文字 = str(受付);
  組み立て = dhms(日, 時, 0, 0.5);
RUN;"
        );
        let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
        let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
        let expected = "\
+----+-------------------------+-------------------------+------------+----+------------+-------------------------+-------------------------+
| id | 受付                    | 一時間後                | 経過       | 時 | 日         | 文字                    | 組み立て                |
+----+-------------------------+-------------------------+------------+----+------------+-------------------------+-------------------------+
| 2  | 2026-01-01T10:00:00.001 | 2026-01-01T11:00:00.001 | 136799.999 | 10 | 2026-01-01 | 2026-01-01 10:00:00.001 | 2026-01-01T10:00:00.500 |
| 3  | 2026-01-02T23:30:00     | 2026-01-03T00:30:00     | 1800.0     | 23 | 2026-01-02 | 2026-01-02 23:30:00     | 2026-01-02T23:00:00.500 |
+----+-------------------------+-------------------------+------------+----+------------+-------------------------+-------------------------+";
        assert_eq!(shown, expected, "{cond}");
    }
}

/// 実行して画面の表示を返す（OUTPUT も GROUPBY も無いスクリプト用）
async fn shown(src: &str) -> String {
    let result = run(&parse(src).unwrap(), &RunOptions::default()).await.unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string()
}

/// RECALL の細かい決まり（spec §3.8）:
/// 計算で作ったキー、NULL のキーも1つのキー、思い出した後でキーを変えても思い出したときのキーに覚え直す
#[tokio::test]
async fn recall_のキー() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=6;
  IF 番号 <= 3 THEN k = 'a';
  IF 番号 = 4 THEN k = 'b';
  RECALL key=k keep=合計 in=あり_;
  あり = あり_;
  合計 += 番号;
  IF 番号 = 2 THEN k = 'z';
RUN;";
    let expected = "\
+------+---+------+------+
| 番号 | k | 合計 | あり |
+------+---+------+------+
| 1    | a | 1    | 0    |
| 2    | z | 3    | 1    |
| 3    | a | 6    | 1    |
| 4    | b | 4    | 0    |
| 5    |   | 5    | 0    |
| 6    |   | 11   | 1    |
+------+---+------+------+";
    assert_eq!(shown(src).await, expected);
}

/// IF で RECALL を通らなかった行は、思い出していないので覚え直さない（NULL で上書きしない）。
/// RECALL の変数は、覚え直す代入より前の行で使える（型は後の代入で決まる）
#[tokio::test]
async fn recall_を通らなかった行と_型の決まり方() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=4;
  g = 1;
  IF 番号 ^= 2 THEN do;
    RECALL key=g keep=c;
    c ++;
  END;
RUN;";
    let expected = "\
+------+---+---+
| 番号 | g | c |
+------+---+---+
| 1    | 1 | 1 |
| 2    | 1 |   |
| 3    | 1 | 2 |
| 4    | 1 | 3 |
+------+---+---+";
    assert_eq!(shown(src).await, expected);

    let src = "STREAM sys.for keep=(i -> 番号) rows=3;
  g = 1;
  RECALL key=g keep=前;
  差 = 番号 * 10 - 前;
  前 = 番号 * 10;
RUN;";
    let expected = "\
+------+---+----+----+
| 番号 | g | 前 | 差 |
+------+---+----+----+
| 1    | 1 | 10 |    |
| 2    | 1 | 20 | 10 |
| 3    | 1 | 30 | 10 |
+------+---+----+----+";
    assert_eq!(shown(src).await, expected);
}

#[tokio::test]
async fn エラー_recall() {
    let head = "STREAM sys.for keep=(i -> 番号) rows=2;\n  g = 1;\n";
    let cases = [
        ("  RECALL key=g;\n", "RECALL には keep= か in= が必要です"),
        ("  RECALL key=店 keep=x;\n  x = 1;\n", "3行目: RECALL: key= の変数「店」がありません"),
        ("  RECALL key=g keep=番号;\n", "3行目: RECALL: keep= の「番号」は入力の列です"),
        ("  RECALL key=g keep=x;\n", "3行目: RECALL: keep= の「x」に代入がありません（型が決まりません）"),
        ("  RECALL key=g keep=x;\n  RECALL key=g keep=x;\n  x = 1;\n", "4行目: RECALL: keep= の「x」は、ほかの RECALL（3行目）にも書かれています"),
        ("  RECALL key=g keep=(x x);\n  x = 1;\n", "RECALL: keep= に「x」が2回書かれています"),
        ("  RECALL key=g keep=g;\n", "RECALL: 「g」が key= と keep= の両方に書かれています"),
        ("  RECALL key=g keep=x in=g;\n  x = 1;\n", "RECALL: in=g は、既にある変数と同じ名前です"),
        (
            "  FOREACH i in (1 .. 2);\n    RECALL key=g keep=x;\n    x = 1;\n  END;\n",
            "4行目: RECALL は STREAM の中に書きます（FOREACH の繰り返しの中には書けません）",
        ),
    ];
    for (body, expected) in cases {
        let src = format!("{head}{body}RUN;");
        let e = match parse(&src) {
            Err(e) => e.to_string(),
            Ok(p) => run(&p, &RunOptions::default()).await.err().unwrap().to_string(),
        };
        assert!(e.contains(expected), "{src}\n→ {e}");
    }
    let e = etl_engine::parser::parse_vds("DATASET key=(日 date) keep=(x);\n  RECALL key=日 keep=x;\n  x = 1;\n  OUTPUT;\nEND;")
        .unwrap_err()
        .to_string();
    assert!(e.contains("DATASET の本体に RECALL は書けません"), "{e}");
}

#[tokio::test]
async fn エラー_parallel() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT 1 AS \"_PARALLEL_ID_\", 2 AS n", &format!("{dir}/a.parquet")).await;
    let cases = [
        ("STREAM t.a parallel=x; RUN;", "parallel= には file か rowgroup を書きます（例: parallel=file）"),
        ("STREAM t.a parallel=file; RUN;", "parallel= で付ける列「_PARALLEL_ID_」は、入力の列と同じ名前です（入力の列の名前を変えてください）"),
        ("STREAM t.a parallel=rowgroup; RUN;", "parallel= で付ける列「_PARALLEL_ID_」は、入力の列と同じ名前です"),
        ("STREAM sys.for keep=(i -> 番号) rows=2 parallel=file; RUN;", "parallel=file は Parquet のデータセットにだけ書けます"),
    ];
    for (body, expected) in cases {
        let src = format!("LIB_W t '{dir}';\n{body}");
        let e = match parse(&src) {
            Err(e) => e.to_string(),
            Ok(p) => run(&p, &RunOptions::default()).await.err().unwrap().to_string(),
        };
        assert!(e.contains(expected), "{src}\n→ {e}");
    }
    // 並列でなければ、入力の _PARALLEL_ID_ 列をそのまま使う
    let src = format!("LIB_W t '{dir}';\nSTREAM t.a filename=元;\nRUN;");
    let shown = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&shown)).unwrap().to_string();
    assert!(shown.contains("| 1             | 2 | t.a |"), "{shown}");
}

/// key= の無い RECALL は、全体で1つの値を思い出す（行番号・条件に合った行の通し番号・最初の行の判定）
#[tokio::test]
async fn キー無しの_recall() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=5;
  RECALL keep=行番号 in=二行目以降_;
  二行目以降 = 二行目以降_;
  行番号 ++;
  IF 番号 >= 3 THEN do;
    RECALL keep=三以上;
    三以上 ++;
  END;
RUN;";
    let expected = "\
+------+--------+------------+--------+
| 番号 | 行番号 | 二行目以降 | 三以上 |
+------+--------+------------+--------+
| 1    | 1      | 0          |        |
| 2    | 2      | 1          |        |
| 3    | 3      | 1          | 1      |
| 4    | 4      | 1          | 2      |
| 5    | 5      | 1          | 3      |
+------+--------+------------+--------+";
    assert_eq!(shown(src).await, expected);

    // parallel=file では key=_PARALLEL_ID_ が必要（領域（ファイル）の中の行番号になる）
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT value AS id FROM generate_series(1, 3)", &format!("{dir}/a1.parquet")).await;
    write(&ctx, "SELECT value AS id FROM generate_series(4, 5)", &format!("{dir}/a2.parquet")).await;
    let src = format!("LIB_W t '{dir}';\nSTREAM t.a: parallel=file;\n  RECALL keep=行番号;\n  行番号 ++;\nRUN;");
    let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("例: RECALL key=_PARALLEL_ID_ keep=行番号;）。領域ごとの値（行番号なら領域の中の番号）になります"), "{e}");
    // キーの無い RECALL に conflict= は書けない
    let e = run(&parse(&src.replace("RECALL keep=", "RECALL conflict=box keep=")).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("キーの無い RECALL には conflict= を書けません"), "{e}");
    let src = src.replace("RECALL keep=", "RECALL key=_PARALLEL_ID_ keep=");
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    assert!(shown.contains("| 3  | 1             | 3      |") && shown.contains("| 5  | 2             | 2      |"), "{shown}");
    // 並列でなくても key=_PARALLEL_ID_ と書ける（常に 1 で、出力しない）
    let result = run(&parse(&src.replace(" parallel=file", "")).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    assert!(shown.contains("| id | 行番号 |") && shown.contains("| 5  | 5      |"), "{shown}");
}

/// 使わない列は読まない（結果・エラーは、全部の列を読むときと同じ）
#[tokio::test]
async fn 使わない列は読まない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    let values = "(VALUES ('x', 1, 10, 'p', 1.5), ('y', 2, 20, 'q', 2.5), ('x', 3, 30, 'r', 3.5))";
    let columns = "column1 AS k, column2 AS id, column3 AS v, column4 AS s, column5 AS f";
    write(&ctx, &format!("SELECT {columns} FROM {values}"), &format!("{dir}/m1.parquet")).await;
    write(&ctx, "SELECT 1 AS id, 100 AS v, 'm' AS 名", &format!("{dir}/master.parquet")).await;
    let run_it = async |options: &str, body: &str| {
        let src = format!("LIB_W t '{dir}';\nSTREAM t.m1 {options};\n{body}\nRUN;");
        run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap()
    };
    let read = |r: &etl_engine::exec::RunResult| r.stats.iter().flat_map(|s| &s.metrics).find(|m| m.name == "読込列数").map(|m| (m.amount.show(), m.share.unwrap().of.show())).unwrap().0;
    for (options, body, expected) in [
        ("", "", "5 列"),
        ("", "OUTPUT t.o;", "5 列"),
        ("", "OUTPUT _NULL_; OUTPUT t.o keep=id;", "5 列"),
        ("", "OUTPUT t.o drop=(s f);", "3 列"),
        ("", "x = V * 2; OUTPUT t.o keep=(ID x);", "2 列"),
        // 同じ出力先なら、keep= は全部の OUTPUT に効く
        ("", "OUTPUT t.o; IF v > 10 THEN OUTPUT t.o keep=id;", "2 列"),
        ("", "GROUPBY t.o key=k sum=v;", "2 列"),
        ("", "GROUPBY t.o key=k sum=v; OUTPUT t.p;", "5 列"),
        ("keep=(k v s)", "GROUPBY t.o key=k sum=v;", "2 列"),
        // where= で使う列（読むときの条件・エンジン内の条件）
        ("where=(id > 1)", "GROUPBY t.o key=k sum=v;", "3 列"),
        ("where=(length(s) = 1 and f + 1 > 3)", "OUTPUT t.o keep=v;", "3 列"),
        // 行の数を数えるだけでも、1列は読む
        ("", "件 = 1; GROUPBY t.o key=件 sum=(件 -> 数);", "1 列"),
        // LOOKUP・RECALL・繰り返し
        ("", "LOOKUP t.master key=id keep=v; OUTPUT t.o keep=k;", "3 列"),
        ("", "RECALL key=s in=既; OUTPUT t.o keep=既2; 既2 = 既;", "1 列"),
        ("", "FOREACH a in (of id v); a = a + 1; END; OUTPUT t.o keep=k;", "3 列"),
        ("", "FOREACH j in (1 .. id); n ++; END; OUTPUT t.o keep=n;", "1 列"),
    ] {
        let r = run_it(options, body).await;
        assert_eq!(read(&r), expected, "{options} {body}");
        // 全部の列を書き出す OUTPUT を足して読ませた結果と同じ
        if !body.is_empty() {
            let mut shown = Vec::new();
            for extra in ["", "OUTPUT t.all;"] {
                run_it(options, &format!("{body} {extra}")).await;
                if body.contains("t.o") {
                    let c = SessionContext::new();
                    c.register_parquet("o", &format!("{dir}/o.parquet"), ParquetReadOptions::default()).await.unwrap();
                    shown.push(query_one(&c, "SELECT * FROM o").await);
                }
            }
            assert!(shown.windows(2).all(|w| w[0] == w[1]), "{options} {body}: {shown:?}");
        }
    }

    // 使わない列でも、名前の打ち間違い・データセットごとの違いは今までどおりエラー
    write(&ctx, "SELECT 'x' AS k, 1 AS id, 10 AS v, 'p' AS s", &format!("{dir}/m2.parquet")).await;
    for (src, msg) in [
        ("STREAM t.m1 keep=(k v 無い); GROUPBY t.o key=k sum=v; RUN;", "keep= の列「無い」が入力データにありません"),
        ("STREAM t.m:; GROUPBY t.o key=k sum=v; RUN;", "データセット「t.m2」に列「f」がありません"),
    ] {
        let e = run(&parse(&format!("LIB_W t '{dir}';\n{src}")).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
        assert!(e.contains(msg), "{e}");
    }
    // Row Group ごと・データセットごとの並列でも同じ
    for parallel in ["rowgroup", "file"] {
        let r = run_it(&format!("parallel={parallel}"), "GROUPBY t.o key=k sum=v;").await;
        assert_eq!(read(&r), "2 列");
    }
}

/// STREAM の drop=（外した列も where= には使える）と、OUTPUT の keep=(変数 -> 列名)
#[tokio::test]
async fn stream_の_drop_と_output_の列名() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT column1 AS id, column2 AS 数量, column3 AS \"Code\" FROM (VALUES (1, 10, 'a'), (2, 20, 'b'))", &format!("{dir}/m1.parquet")).await;
    let src = format!("LIB_W t '{dir}';\nSTREAM t.m1 drop=(CODE 数量) where=(数量 > 10);\n  x = id * 2;\n  OUTPUT t.o keep=(X -> 倍 ID);\n  OUTPUT t.画面 keep=(x -> 画面);\nRUN;");
    let r = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("o", &format!("{dir}/o.parquet"), ParquetReadOptions::default()).await.unwrap();
    // 付け替えない列は、変数の書き方のまま
    assert_eq!(query_one(&ctx, "SELECT * FROM o").await, "+----+----+\n| 倍 | id |\n+----+----+\n| 4  | 2  |\n+----+----+");
    ctx.register_parquet("画面", &format!("{dir}/画面.parquet"), ParquetReadOptions::default()).await.unwrap();
    assert_eq!(query_one(&ctx, "SELECT * FROM 画面").await, "+------+\n| 画面 |\n+------+\n| 4    |\n+------+");
    assert!(r.stats.iter().any(|s| s.starts_with("OUTPUT t.o（keep=(X -> 倍 ID)）: 1 行")) && r.stats.iter().any(|s| s.starts_with("OUTPUT t.画面（keep=(x -> 画面)）")), "{:?}", r.stats);

    // 仮想データセットでも使える
    let r = run(&parse("STREAM sys.disk drop=(name total) rows=1; RUN;").unwrap(), &RunOptions::default()).await.unwrap();
    let schema = probe(&r)[0].schema();
    assert!(schema.field_with_name("mount").is_ok() && schema.field_with_name("name").is_err() && schema.field_with_name("total").is_err(), "{schema:?}");

    for (options, body, msg) in [
        ("drop=無い", "", "2行目: STREAM t.m1: drop= の列「無い」が入力データにありません（使える列: id, 数量, Code）"),
        ("drop=(id ID)", "", "2行目: STREAM t.m1: drop= に「ID」が2回書かれています"),
        ("drop=(id 数量 code)", "", "2行目: STREAM t.m1: drop= で全部の列を外しています"),
        ("drop=id keep=数量", "", "STREAM には keep= と drop= のどちらか一方だけを書きます"),
        ("drop=数量", "x = 数量;", "変数「数量」がありません"),
        ("", "OUTPUT t.p keep=(id 数量 -> ID);", "2行目: OUTPUT t.p の keep=: 列名「ID」が2回使われています"),
        ("", "OUTPUT t.p keep=(id -> a); OUTPUT t.p keep=(id -> b);", "列の指定（keep=(id -> b)）が 2行目の指定（keep=(id -> a)）と違います"),
    ] {
        let src = format!("LIB_W t '{dir}';\nSTREAM t.m1 {options}; {body} RUN;");
        let e = match parse(&src) {
            Err(e) => Some(e.to_string()),
            Ok(p) => run(&p, &RunOptions::default()).await.err().map(|e| e.to_string()),
        };
        assert!(e.as_deref().is_some_and(|e| e.contains(msg)), "{options} {body}: {e:?}");
    }
}

/// OUTPUT の keep= / drop=: 出力ごとに列を選ぶ（keep= は書いた順）。filename= の列も外せる
#[tokio::test]
async fn output_の_keep_と_drop() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT 1 AS id, 10 AS 数量", &format!("{dir}/売上202401.parquet")).await;
    write(&ctx, "SELECT 2 AS id, 20 AS 数量", &format!("{dir}/売上202402.parquet")).await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.売上20240: filename=元;
  年月 = substr(元, length(元) - 5);
  月初 = date(年月 || '01');
  作業 = 数量 * 2;
  OUTPUT t.明細 drop=(元 作業);
  OUTPUT t.並べ替え keep=(年月 id);
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    for name in ["明細", "並べ替え"] {
        ctx.register_parquet(name, &format!("{dir}/{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
    }
    let expected = "\
+----+------+--------+------------+
| id | 数量 | 年月   | 月初       |
+----+------+--------+------------+
| 1  | 10   | 202401 | 2024-01-01 |
| 2  | 20   | 202402 | 2024-02-01 |
+----+------+--------+------------+";
    assert_eq!(query_one(&ctx, "SELECT * FROM 明細 ORDER BY id").await, expected);
    let expected = "\
+--------+----+
| 年月   | id |
+--------+----+
| 202401 | 1  |
| 202402 | 2  |
+--------+----+";
    assert_eq!(query_one(&ctx, "SELECT * FROM 並べ替え ORDER BY id").await, expected);

    // parallel=file の _PARALLEL_ID_ も外せる
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.売上20240: parallel=file filename=元;
  年月 = substr(元, length(元) - 5);
  OUTPUT t.並列 drop=(元 _PARALLEL_ID_);
RUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("並列", &format!("{dir}/並列.parquet"), ParquetReadOptions::default()).await.unwrap();
    let out = query_one(&ctx, "SELECT * FROM 並列 ORDER BY id").await;
    assert!(out.starts_with("+----+------+--------+\n| id | 数量 | 年月   |"), "{out}");
}

/// 統計は、文ごとに数値でも取り出せる（ログの文章と同じ値）。読込サイズは、選んだ列の分だけになる
#[tokio::test]
async fn 統計を文ごとの数値で取り出す() {
    use etl_engine::report::{nodes, Amount, Node};
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT value AS id, value % 7 AS k, cast(value * 1.5 AS VARCHAR) || 'xxxxxxxxxxxxxxxxxxxx' AS 長い FROM generate_series(1, 50000)", &format!("{dir}/m.parquet")).await;
    write(&ctx, "SELECT value AS k, value * 10 AS 値 FROM generate_series(1, 5)", &format!("{dir}/r.parquet")).await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.m keep=(id k);
  LOOKUP t.r keep=値 key=k;
  RECALL key=k keep=前;
  前 = id;
  FOREACH t.r keep=(値 -> 値2) key=k;
    OUTPUT t.o;
  END;
  IF id <= 3 THEN OUTPUT _NULL_ keep=id;
  GROUPBY t.g key=k sum=id;
RUN;"
    );
    let program = parse(&src).unwrap();
    let r = run(&program, &RunOptions::default()).await.unwrap();
    let tree = nodes(&program.stream, &r.stats);
    let shown: Vec<(Option<usize>, &str, usize)> = tree.iter().map(|n| (n.line, n.title.as_str(), n.depth)).collect();
    assert_eq!(
        shown,
        [
            (Some(2), "STREAM t.m", 0),
            (Some(3), "LOOKUP t.r", 1),
            (Some(4), "RECALL", 1),
            (Some(6), "FOREACH t.r", 1),
            (Some(7), "OUTPUT t.o", 2),
            (Some(9), "OUTPUT _NULL_", 1),
            (Some(10), "GROUPBY t.g", 1),
            (None, "", 0),
        ]
    );
    let get = |n: &Node, name: &str| match n.metrics.iter().find(|m| m.name == name).unwrap_or_else(|| panic!("{} に {name} がない: {:?}", n.title, n.metrics)).amount {
        Amount::Count(v, _) | Amount::Bytes(v) => v,
        Amount::Time(d) => d.as_nanos() as u64,
        Amount::Text(text) => panic!("{name} は数ではない: {text}"),
    };
    assert_eq!(get(&tree[0], "処理行数"), 50000);
    assert!(get(&tree[0], "応答時間（初回）") > 0 && get(&tree[0], "応答時間（初回）") <= get(&tree[0], "処理時間"));
    // ファイル全体の大きさは、読込サイズの割合の分母として出る（下で確かめる）
    let read = get(&tree[0], "読込サイズ");
    assert!(read > 0);
    assert!(!tree[0].metrics.iter().any(|m| m.name == "読込行数" || m.name == "ファイル全体"));
    // k = 0 と 6 はマスタに無い
    assert_eq!((get(&tree[1], "引いた"), get(&tree[1], "見つからなかった")), (50000, 7142 + 7143));
    assert_eq!(get(&tree[1], "参照データの行"), 5);
    assert_eq!(get(&tree[2], "キー"), 7);
    assert_eq!(get(&tree[4], "書いた行"), 50000 - 7142 - 7143);
    assert_eq!(get(&tree[5], "捨てた行"), 3);
    assert_eq!((get(&tree[6], "集計した行"), get(&tree[6], "グループ")), (50000, 7));
    assert!(get(&tree[4], "ファイルの大きさ") > 0 && get(&tree[6], "ファイルの大きさ") > 0);
    let memory: Vec<u64> = [1, 2, 3, 6].map(|i| get(&tree[i], "メモリ（見積もり）")).to_vec();
    assert!(memory.iter().all(|&m| m > 0), "{memory:?}");
    assert_eq!(get(&tree[7], "メモリ（見積もり）"), memory.iter().sum::<u64>());
    assert!(get(&tree[7], "合計時間") > 0);
    // 割合: 読込サイズはファイル全体に対して、メモリは分け合った予算に対して
    use etl_engine::report::{Level, MEMORY};
    let share = |n: &Node, name: &str| n.metrics.iter().find(|m| m.name == name).unwrap().share.unwrap();
    let s = share(&tree[0], "読込サイズ");
    let Amount::Bytes(whole) = s.of else { panic!("{:?}", s.of) };
    assert!(read < whole && s.level == Level::Plain && (s.ratio - read as f64 / whole as f64).abs() < 1e-9);
    assert!([1, 2, 3, 6, 7].iter().all(|&i| share(&tree[i], MEMORY).level == Level::Safe), "{tree:?}");
    // 予算が小さければ、ディスクに書き出したことが分かる
    let small = RunOptions { memory_budget: etl_engine::memory::Budget::fixed(200), ..RunOptions::default() };
    let program = parse(&src.replace("STREAM t.m keep=(id k);", "STREAM t.m keep=(id k) where=(id <= 100);")).unwrap();
    let r = run(&program, &small).await.unwrap();
    let tree = nodes(&program.stream, &r.stats);
    for i in [1, 2, 3, 6, 7] {
        let s = share(&tree[i], MEMORY);
        assert!(s.level == Level::Over && s.ratio > 0.5, "{} {s:?}", tree[i].title);
    }
}

/// keep= を書かない LOOKUP（いるかどうかだけを調べる。SQL の EXISTS）
#[tokio::test]
async fn in_だけの_lookup() {
    // 相手 m は k = 0, 2, 4, … の偶数が 3 行ずつと、k が NULL の行。調べる行は 1..2000 で、5 の倍数の k は NULL
    let head = "STREAM sys.for keep=i rows=3000; k = int((i - 1) / 3) * 2; IF i = 3000 THEN k = null; OUTPUT work.m; RUN;\nSTREAM sys.for keep=(i -> k) rows=2000; 元 = k; IF mod(k, 5) = 0 THEN k = null; OUTPUT work.t; RUN;\n";
    let ctx = SessionContext::new();
    for (tag, budget) in [("mem", usize::MAX), ("disk", 200)] {
        let tmp = WorkDir::create(None).unwrap();
        let out = tmp.path().to_string_lossy().replace('\\', "/");
        let src = format!("LIB_W o '{out}';\n{head}STREAM work.t; LOOKUP work.m key=k in=いる; 答 = いる; OUTPUT o.r; RUN;\nSTREAM work.t; LOOKUP work.m key=k where=(k <= 100) in=いる; IF いる = 0 THEN OUTPUT o.無い; RUN;");
        let opts = RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() };
        let mut notes = String::new();
        run_script(&parse_script(&src).unwrap(), &opts, &mut |e| {
            if let StepEvent::Done(_, result) = e {
                notes += &format!("{:?} {:?}", result.pandora, result.stats);
            }
        })
        .await
        .unwrap_or_else(|e| panic!("{tag}: {e}"));
        // どの1件でも同じなので、同じキーが何行もあることは知らせない
        assert!(notes.contains("見つからなかったのは") && !notes.contains("同じキーの行が複数"), "{tag}: {notes}");
        assert_eq!(notes.contains("参照データを並べ替えてディスクに置き"), tag == "disk", "{tag}: {notes}");
        for name in ["r", "無い"] {
            ctx.register_parquet(format!("{tag}_{name}"), format!("{out}/{name}.parquet"), Default::default()).await.unwrap();
        }
        // EXISTS・NOT EXISTS と同じ答え（NULL は、いない）
        let want = query_one(&ctx, &format!("SELECT count(*), sum(CASE WHEN \"元\" % 2 = 0 AND \"元\" % 5 <> 0 AND \"元\" <= 1998 THEN 1 ELSE 0 END) AS n FROM {tag}_r")).await;
        let got = query_one(&ctx, &format!("SELECT count(*), sum(\"答\") AS n FROM {tag}_r")).await;
        assert_eq!(got, want, "{tag}");
        let left = query_one(&ctx, &format!("SELECT count(*) FROM \"{tag}_無い\"")).await;
        let want = query_one(&ctx, &format!("SELECT count(*) FROM {tag}_r WHERE NOT (\"元\" % 2 = 0 AND \"元\" % 5 <> 0 AND \"元\" <= 100)")).await;
        assert_eq!(left, want, "{tag}");
    }
    let err = parse("STREAM t; LOOKUP m key=k; OUTPUT o; RUN;").unwrap_err().to_string();
    assert!(err.contains("LOOKUP には、keep=（受け取る列）か in=（見つかったかどうか）が必要です"), "{err}");
    let err = parse("STREAM t; FOREACH m key=k in=いる; OUTPUT o; END; RUN;").unwrap_err().to_string();
    assert!(err.contains("FOREACH には keep= が必要です"), "{err}");
}

#[tokio::test]
async fn エラー_keep_と_drop() {
    let cases = [
        ("OUTPUT _NULL_ keep=(番号 金額);", "2行目: OUTPUT _NULL_ の keep=: 変数「金額」がありません（使える変数: 番号, 倍）"),
        ("OUTPUT o keep=番号 drop=番号;", "2行目 1文字目: OUTPUT には keep= と drop= のどちらか一方だけを書きます"),
        ("OUTPUT o keep=(番号 金額);", "2行目: OUTPUT o の keep=: 変数「金額」がありません（使える変数: 番号, 倍）"),
        ("OUTPUT o drop=(番号 番号);", "2行目: OUTPUT o の drop=: 変数「番号」が2回書かれています"),
        ("OUTPUT o drop=(番号 倍);", "2行目: OUTPUT o の drop=: 出力する変数がなくなります"),
        ("RECALL keep=倍 in=あり; OUTPUT o keep=あり;", "2行目: OUTPUT o の keep=: 変数「あり」がありません（in= の変数は、もともと出力しません）"),
    ];
    for (stmt, msg) in cases {
        let src = format!("STREAM sys.for keep=(i -> 番号) rows=2;\n{stmt}\n  倍 = 番号 * 2;\nRUN;");
        let e = match parse(&src) {
            Err(e) => Some(e.to_string()),
            Ok(p) => run(&p, &RunOptions::default()).await.err().map(|e| e.to_string()),
        };
        assert!(e.as_deref().is_some_and(|e| e.contains(msg)), "{stmt}: {e:?}");
    }
}

/// 入力と同じデータセットに書き出せる（spec §9）。すべての出力を一時ファイルに書き終え、入力を読み終えてから置き換える。
/// 途中でエラーになったら、どのファイルも置き換えず、一時ファイルも残さない
#[tokio::test]
async fn 入力と同じデータセットに書き出す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT column1 AS id, column2 AS 数量 FROM (VALUES ('a', 1), ('b', 2), ('a', 3))", &format!("{dir}/売上.parquet")).await;
    write(&ctx, "SELECT column1 AS id, column2 AS 名前 FROM (VALUES ('a', 'あ'), ('b', 'い'))", &format!("{dir}/顧客.parquet")).await;

    // STREAM の入力と LOOKUP の参照データに、それぞれ書き戻す（GROUPBY も）
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.売上;
  LOOKUP t.顧客 keep=名前 key=id;
  数量 = 数量 * 10;
  OUTPUT t.売上 drop=名前;
  GROUPBY t.顧客 key=(id 名前);
RUN;"
    );
    let program = parse(&src).unwrap();
    let result = run(&program, &RunOptions::default()).await.unwrap();
    let replaced: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.ends_with("（入力を置き換えました）")).collect();
    assert_eq!(replaced.len(), 2, "{:?}", result.stats);
    let read = |name: &'static str| {
        let (ctx, dir) = (SessionContext::new(), dir.clone());
        async move {
            ctx.register_parquet("x", &format!("{dir}/{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
            query_one(&ctx, "SELECT * FROM x").await
        }
    };
    let expected = "\
+----+------+
| id | 数量 |
+----+------+
| a  | 10   |
| b  | 20   |
| a  | 30   |
+----+------+";
    assert_eq!(read("売上").await, expected);
    // もう一度実行すると、置き換えた後のデータを読む
    run(&program, &RunOptions::default()).await.unwrap();
    assert!(read("売上").await.contains("| a  | 100  |"));
    assert!(read("顧客").await.contains("| b  | い   |"));

    // 並列（データセットの並び）でも、並びの中のデータセットに書き戻せる
    write(&ctx, "SELECT 1 AS n", &format!("{dir}/p1.parquet")).await;
    write(&ctx, "SELECT 2 AS n", &format!("{dir}/p2.parquet")).await;
    let src = format!("LIB_W t '{dir}';\nSTREAM t.p: parallel=file;\n  n = n + 100;\n  OUTPUT t.p1 drop=_PARALLEL_ID_;\nRUN;");
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert!(read("p1").await.contains("| 101 |") && read("p1").await.contains("| 102 |"), "{}", read("p1").await);

    // 途中でエラーになったら置き換えず、一時ファイルも残さない
    let before = read("売上").await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.売上;
  OUTPUT t.売上;
  FOREACH i in (1 .. 数量);
  END;
RUN;"
    );
    let opts = RunOptions { vds_row_limit: 50, ..RunOptions::default() };
    let e = run(&parse(&src).unwrap(), &opts).await.err().unwrap().to_string();
    assert!(e.contains("上限"), "{e}");
    assert_eq!(read("売上").await, before);
    let left: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// 同じ出力先の OUTPUT を複数の分岐に書ける。keep= / drop= はどれか1つに書けば全部に効く
#[tokio::test]
async fn 同じ出力先の_output_を複数書く() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    let src = format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=(i -> 番号) rows=4;
  作業 = mod(番号, 2);
  IF 作業 = 1 THEN OUTPUT t.x;
  IF 作業 = 0 THEN do;
    値 = 10;
    OUTPUT t.X drop=作業;
  END;
  IF 番号 = 4 THEN OUTPUT t.x;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("x", &format!("{dir}/x.parquet"), ParquetReadOptions::default()).await.unwrap();
    let expected = "\
+------+----+
| 番号 | 値 |
+------+----+
| 1    |    |
| 2    | 10 |
| 3    |    |
| 4    | 10 |
| 4    | 10 |
+------+----+";
    assert_eq!(query_one(&ctx, "SELECT * FROM x ORDER BY 番号").await, expected);
    let outs: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.starts_with("OUTPUT ")).collect();
    assert_eq!(outs.len(), 1, "{outs:?}");
    assert!(outs[0].starts_with("OUTPUT t.x（drop=作業）: 5 行書き込み（Row Group 1 個、最大 1 個を同時にエンコード） → "), "{outs:?}");

    // 違う指定はエラー、GROUPBY と同じ出力先はエラー
    for (body, msg) in [
        (
            "OUTPUT t.y keep=番号; OUTPUT t.y keep=(作業 番号);",
            "3行目: OUTPUT t.y: 列の指定（keep=(作業 番号)）が 3行目の指定（keep=番号）と違います。同じ出力先の列は1通りです",
        ),
        ("OUTPUT t.y; GROUPBY t.y key=作業;", "3行目: GROUPBY t.y: 同じ出力先が2回指定されています（同じ出力先に書けるのは、GROUPBY の無い OUTPUT どうしだけです）"),
    ] {
        let src = format!(
            "LIB_W t '{dir}';\nSTREAM sys.for keep=(i -> 番号) rows=4;\n  作業 = 1; {body}\nRUN;"
        );
        let e = run(&parse(&src).unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
        assert!(e.contains(msg), "{e}");
    }
}

/// keep=(列 -> 変数) で名前を付け替えて受け取る（外周・LOOKUP・内側 FOREACH・仮想データセット）。
/// where= / key= の列はデータの側の名前で書く
#[tokio::test]
async fn var_の名前の付け替え() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT * FROM (VALUES (1, 'A', 100), (2, 'B', 200), (3, 'Z', 300)) AS t(id, 商品, 単価)", &format!("{dir}/売上.parquet")).await;
    write(&ctx, "SELECT * FROM (VALUES ('A', 90, 'りんご', 1), ('B', 180, 'みかん', 2), ('B', 170, 'みかん', 1)) AS t(商品, 単価, 名前, 版)", &format!("{dir}/商品.parquet")).await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.売上 keep=(id -> 明細 商品 単価) where=(id <= 3);
  LOOKUP t.商品 keep=(単価 -> 標準単価 名前) key=商品 where=(単価 ^= 170);
  件数 = 0;
  FOREACH t.商品 keep=(版 -> 版番号) key=商品;
    件数 ++;
  END;
  LOOKUP sys.for keep=(i -> 番号2) row=明細;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    let expected = "\
+------+------+------+----------+--------+------+--------+-------+
| 明細 | 商品 | 単価 | 標準単価 | 名前   | 件数 | 版番号 | 番号2 |
+------+------+------+----------+--------+------+--------+-------+
| 1    | A    | 100  | 90       | りんご | 1    | 1      | 1     |
| 2    | B    | 200  | 180      | みかん | 2    | 1      | 2     |
| 3    | Z    | 300  |          |        | 0    |        | 3     |
+------+------+------+----------+--------+------+--------+-------+";
    assert_eq!(shown, expected);
    // 上書きしていないので、統計にも箱にも出ない
    assert!(!result.stats.iter().any(|s| s.contains("上書き")), "{:?}", result.stats);
    assert!(result.pandora.is_empty());
}

/// LOOKUP で見つからなかった回数。並列でも、ワーカーの分を足して同じになる
#[tokio::test]
async fn 見つからなかった回数の統計() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    for (name, rows) in [("d1", "(1, 'A'), (2, 'Z'), (3, NULL)"), ("d2", "(4, 'B'), (5, NULL)")] {
        write(&ctx, &format!("SELECT * FROM (VALUES {rows}) AS t(id, k)"), &format!("{dir}/{name}.parquet")).await;
    }
    write(&ctx, "SELECT * FROM (VALUES ('A', 1), ('B', 2)) AS t(k, v)", &format!("{dir}/m.parquet")).await;
    for parallel in ["", " parallel=file"] {
        let src = format!("LIB_W t '{dir}';\nSTREAM t.d:{parallel};\n  LOOKUP t.m key=k keep=v;\n  LOOKUP t.m key=k keep=(v -> w) where=(v = 1);\nRUN;");
        let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
        let shown: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.contains("見つからなかった")).collect();
        assert_eq!(
            shown,
            ["LOOKUP t.m（3行目）: 5 回引いて、見つからなかったのは 3 回（うち key= が NULL 2 回）", "LOOKUP t.m（4行目）: 5 回引いて、見つからなかったのは 4 回（うち key= が NULL 2 回）"],
            "{:?}",
            result.stats
        );
    }
}

/// LOOKUP の keep= が外周の入力の列と同じ名前なら上書きする。見つかった回数は統計、
/// 見つからずに入力の値を NULL にしたことはパンドラの箱（実行した行だけ数える）
#[tokio::test]
async fn 入力の列の上書きは統計と箱で知らせる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT * FROM (VALUES (1, 2, 10), (2, 2, 20), (3, 1, 30), (4, 2, CAST(NULL AS BIGINT))) AS t(id, version, value)", &format!("{dir}/明細.parquet")).await;
    write(&ctx, "SELECT * FROM (VALUES (1, 100), (3, 300)) AS t(id, value)", &format!("{dir}/新マスタ.parquet")).await;
    let src = format!(
        "LIB_W t '{dir}';
STREAM t.明細;
  IF version = 2 THEN do;
    LOOKUP t.新マスタ key=id keep=value;
  END;
RUN;"
    );
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    // id=1: 上書き / id=2: 見つからず NULL（箱）/ id=3: version=1 なので実行しない / id=4: 見つからないが元も NULL（箱に入れない）
    assert!(shown.contains("| 1  | 2       | 100   |") && shown.contains("| 2  | 2       |       |") && shown.contains("| 3  | 1       | 30    |"), "{shown}");
    assert!(
        result.stats.iter().any(|s| s == "LOOKUP t.新マスタ（4行目）: 入力の列 value を参照データの値で上書き 1 回"),
        "{:?}",
        result.stats
    );
    // IF の中なので、実行した 3 行だけ数える
    assert!(result.stats.iter().any(|s| s == "LOOKUP t.新マスタ（4行目）: 3 回引いて、見つからなかったのは 2 回"), "{:?}", result.stats);
    assert_eq!(
        result.pandora.lines(),
        ["4行目 LOOKUP t.新マスタ: 見つからなかったため、入力の列「value」を NULL にしました。別の名前で受け取るには keep=(value -> 新value) と書きます（1 回。最初: id = 2）"]
    );
}

#[tokio::test]
async fn エラー_var_の付け替え() {
    for (src, msg) in [
        ("STREAM sys.for keep=(i -> 番号) rows=2;\n  LOOKUP sys.dfor key=('2026-01-01'd -> start_date) keep=(year_start -> x month_start -> x);\nRUN;", "LOOKUP の keep= で、変数「x」に2つの列を入れようとしています"),
        ("STREAM sys.for keep=(i -> 番号) rows=2;\n  RECALL keep=(a -> b);\nRUN;", "RECALL の keep= には -> を書けません"),
        ("STREAM sys.for keep=(i -> 番号) rows=2;\n  LOOKUP sys.for keep=(i ->);\nRUN;", "keep= の「i ->」の後に、受け取る変数の名前が必要です"),
        ("STREAM sys.for keep=(i -> 番号) rows=2;\n  LOOKUP sys.for keep=(;\nRUN;", "keep=( に対応する ) がありません"),
    ] {
        let e = parse(src).unwrap_err().to_string();
        assert!(e.contains(msg), "{src}: {e}");
    }
}

/// 日付の関数 add_months / add_dates / intck / today（today は実行を始めたときの日付で固定。--today で変えられる）
#[tokio::test]
async fn 日付を単位で進める_数える() {
    let src = "STREAM sys.for keep=(i -> 番号) rows=2;
  d = ADD_MONTHS('2026-10-31'd, 番号);
  翌日 = ADD_DATES(d, 1);
  同日 = add_months('2026-01-31'd, 番号);
  満年齢 = intck('年', '2000-12-20'd, today(), '満');
  月数 = intck('qtr', d, today());
RUN;";
    let opts = RunOptions { today: etl_engine::date::parse_ymd("2026-12-19"), ..RunOptions::default() };
    let result = run(&parse(src).unwrap(), &opts).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&result)).unwrap().to_string();
    let expected = "\
+------+------------+------------+------------+--------+------+
| 番号 | d          | 翌日       | 同日       | 満年齢 | 月数 |
+------+------------+------------+------------+--------+------+
| 1    | 2026-11-30 | 2026-12-01 | 2026-02-28 | 25     | 0    |
| 2    | 2026-12-31 | 2027-01-01 | 2026-03-31 | 25     | 0    |
+------+------------+------------+------------+--------+------+";
    assert_eq!(shown, expected);
    assert!(result.stats.iter().any(|s| s == "today() = 2026-12-19"), "{:?}", result.stats);

    // today() を使わなければ統計に出さない
    let result = run(&parse("STREAM sys.for keep=(i -> 番号) rows=1; RUN;").unwrap(), &opts).await.unwrap();
    assert!(!result.stats.iter().any(|s| s.starts_with("today()")));

    for (expr, msg) in [
        ("intck(単位, '2026-01-01'd, today())", "関数 intck の単位は、'月' のように文字列の定数で書きます"),
        ("intck('げつ', '2026-01-01'd, today())", "関数 intck の単位「げつ」はありません（日 / 週 / 月 / 四半期 / 年"),
        ("intck('月', '2026-01-01', today())", "関数 intck の 2 番目の引数は日付です（文字列が渡されています"),
        ("add_months('2026-01-01', 1)", "関数 add_months"),
        ("intck('月', '2026-01-01'd, '2026-02-01'd, 'x')", "関数 intck の数え方「x」はありません"),
        ("add_months('2026-01-01'd, 1.5)", "関数 add_months の 2 番目の引数は整数"),
        ("intck('月', '2026-01-01'd)", "関数 intck の引数の数が違います（3〜4 個必要です"),
        ("today(1)", "today() には引数を書きません"),
    ] {
        let src = format!("STREAM sys.for keep=(i -> 番号) rows=1;\n  単位 = '月';\n  x = {expr};\nRUN;");
        let e = run(&parse(&src).unwrap(), &opts).await.err().unwrap().to_string();
        assert!(e.contains(msg), "{expr}: {e}");
    }
}

/// parallel=rowgroup: Row Group ごとに並列に処理する（spec §4）。GROUPBY は1本で読んだ場合と同じ。
/// _PARALLEL_ID_ はファイルの順・Row Group の順に 1 から。RECALL key=_PARALLEL_ID_ は Row Group ごとに数え直す。
/// where= に合わない Row Group は読み飛ばす。conflict= の知らせには Row Group が出る
#[tokio::test]
async fn row_group_ごとに並列に処理する() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // 1000 行ごとの Row Group で書く（1ファイル 5 個）
    let config = SessionConfig::new().set_usize("datafusion.execution.parquet.max_row_group_size", 1000);
    let ctx = SessionContext::new_with_config(config);
    write(&ctx, "SELECT value AS id, value % 7 AS k FROM generate_series(1, 5000)", &format!("{dir}/r1.parquet")).await;
    write(&ctx, "SELECT value AS id, value % 7 AS k FROM generate_series(5001, 10000)", &format!("{dir}/r2.parquet")).await;

    // 同じスクリプトを、並列でも並列でなくても動かせる（並列でなければ _PARALLEL_ID_ は常に 1）
    for (name, parallel) in [("s", ""), ("p", " parallel=rowgroup")] {
        let src = format!(
            "LIB_W t '{dir}';\nSTREAM t.r:{parallel} filename=元;\n  RECALL key=_PARALLEL_ID_ keep=n;\n  n ++;\n  件 = 1;\n  GROUPBY t.g{name} key=k sum=(id 件);\n  OUTPUT t.o{name} drop=件;\nRUN;"
        );
        let result = run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
        assert!(result.stats.iter().any(|s| s.contains("データセット 2 個（t.r1: 5000 行、t.r2: 5000 行）")), "{:?}", result.stats);
        if !parallel.is_empty() {
            let line = "parallel=rowgroup: データセット 2 個・Row Group 10 個 → 並列の領域 10 個（_PARALLEL_ID_ 1〜10）を 4 スレッドで処理（Row Group の統計と where= で 0 個を読み飛ばし。";
            assert!(result.stats.iter().any(|s| s.contains(line)), "{:?}", result.stats);
        }
        ctx.register_parquet(format!("g{name}"), &format!("{dir}/g{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
        ctx.register_parquet(format!("o{name}"), &format!("{dir}/o{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
    }
    assert_eq!(query_one(&ctx, "SELECT * FROM gs ORDER BY k").await, query_one(&ctx, "SELECT * FROM gp ORDER BY k").await);
    // 並列でなければ _PARALLEL_ID_ は出力せず、n は全体の通し番号
    let os = query_one(&ctx, "SELECT max(n) AS mx, count(*) AS c FROM os").await;
    assert!(os.contains("| 10000 | 10000 |"), "{os}");
    assert!(!query_one(&ctx, "SELECT * FROM os LIMIT 1").await.contains("_PARALLEL_ID_"));
    // 並列では Row Group ごとに数え直す
    let per_rg = query_one(&ctx, "SELECT \"元\", \"_PARALLEL_ID_\" AS p, min(id) AS lo, min(n) AS mn, max(n) AS mx FROM op GROUP BY 1, 2 ORDER BY 2").await;
    assert!(per_rg.contains("| t.r1 | 1  | 1    | 1  | 1000 |"), "{per_rg}");
    assert!(per_rg.contains("| t.r1 | 5  | 4001 | 1  | 1000 |"), "{per_rg}");
    assert!(per_rg.contains("| t.r2 | 6  | 5001 | 1  | 1000 |"), "{per_rg}");
    assert_eq!(per_rg.lines().count(), 10 + 4, "{per_rg}");

    // where= に合わない Row Group は読み飛ばす（t.r1 の 5 個目と t.r2 の 1 個目だけを読む）
    let src = format!("LIB_W t '{dir}';\nSTREAM t.r: where=(id > 4500 and id <= 5500) parallel=rowgroup;\n  OUTPUT t.w;\nRUN;");
    let result = run(&parse(&src).unwrap(), &RunOptions { threads: 3, ..RunOptions::default() }).await.unwrap();
    assert!(result.stats.iter().any(|s| s.contains("Row Group 10 個 → 並列の領域 10 個（_PARALLEL_ID_ 1〜10）を 3 スレッドで処理（Row Group の統計と where= で 8 個を読み飛ばし")), "{:?}", result.stats);
    ctx.register_parquet("w", &format!("{dir}/w.parquet"), ParquetReadOptions::default()).await.unwrap();
    let w = query_one(&ctx, "SELECT \"_PARALLEL_ID_\" AS p, count(*) AS n FROM w GROUP BY 1 ORDER BY 1").await;
    assert!(w.contains("| 5 | 500 |") && w.contains("| 6 | 500 |"), "{w}");

    // conflict=box: 知らせには Row Group が出る
    let src = format!("LIB_W t '{dir}';\nSTREAM t.r1 parallel=rowgroup;\n  RECALL key=k keep=n conflict=box;\n  n ++;\nRUN;");
    let result = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let boxed = result.pandora.lines().join("\n");
    assert!(boxed.contains("k = 0（t.r1 の Row Group 1 と t.r1 の Row Group 2）"), "{boxed}");

    // Row Group が 1 個のファイルは分けずに読み、1つの領域にする（統計で知らせる）
    write(&SessionContext::new(), "SELECT value AS id, value % 7 AS k FROM generate_series(10001, 12000)", &format!("{dir}/r3.parquet")).await;
    let src = format!("LIB_W t '{dir}';
BIND ds 二つ = (r1 r3);
STREAM t.@二つ parallel=rowgroup;
  OUTPUT t.one;
RUN;");
    let result = run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
    assert!(result.stats.iter().any(|s| s.contains("データセット 2 個・Row Group 6 個 → 並列の領域 6 個（_PARALLEL_ID_ 1〜6）を 4 スレッドで処理")), "{:?}", result.stats);
    assert!(result.stats.iter().any(|s| s.contains("Row Group が 1 個のデータセット（t.r3）は分けられないため、データセット1つを1つの領域として読みました")), "{:?}", result.stats);
    ctx.register_parquet("one", &format!("{dir}/one.parquet"), ParquetReadOptions::default()).await.unwrap();
    let one = query_one(&ctx, "SELECT \"_PARALLEL_ID_\" AS p, count(*) AS n FROM one WHERE \"_PARALLEL_ID_\" >= 5 GROUP BY 1 ORDER BY 1").await;
    assert!(one.contains("| 5 | 1000 |") && one.contains("| 6 | 2000 |"), "{one}");

    // filename= の変数・_PARALLEL_ID_ を文で書き換えても、次の行では元の値に戻る
    let src = format!("LIB_W t '{dir}';\nSTREAM t.r1 parallel=rowgroup filename=元;\n  IF id = 1 THEN DO; 元 = 'x'; _PARALLEL_ID_ = 99; END;\n  OUTPUT t.re;\nRUN;");
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("re", &format!("{dir}/re.parquet"), ParquetReadOptions::default()).await.unwrap();
    let re = query_one(&ctx, "SELECT \"元\" AS f, max(\"_PARALLEL_ID_\") AS p, count(*) AS n FROM re GROUP BY 1 ORDER BY 1").await;
    assert!(re.contains("| t.r1 | 5  | 4999 |") && re.contains("| x    | 99 | 1    |"), "{re}");
}

/// 並列の GROUPBY は、ワーカーごとの集計をキーのハッシュで分けて合わせ、分ごとに並べてから順に書く（spec §4.2）。
/// 出力のファイルは、行の順番（key= の昇順、NULL は最後）まで1本で読んだ場合と同じ
#[tokio::test]
async fn 並列の_group_by_は行の順番まで同じ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    for i in 1..=6 {
        let (a, b) = (i * 5000 - 4999, i * 5000);
        // 店は NULL を含む文字列、k は 7,000 通り（どのファイルにも同じキーが出てくる）
        write(&ctx, &format!("SELECT value AS id, CASE WHEN value % 11 = 0 THEN NULL ELSE concat('S', CAST(value % 13 AS VARCHAR)) END AS \"店\", value % 7000 AS k, CAST(value % 5 AS DOUBLE) AS x FROM generate_series({a}, {b})"), &format!("{dir}/q{i}.parquet")).await;
    }
    for (name, p) in [("s", ""), ("p", " parallel=file")] {
        let src = format!("LIB_W t '{dir}';\nSTREAM t.q:{p};\n  件 = 1;\n  GROUPBY t.g{name} key=(店 k) sum=(id x 件) min=x;\nRUN;");
        run(&parse(&src).unwrap(), &RunOptions { threads: 4, ..RunOptions::default() }).await.unwrap();
        ctx.register_parquet(format!("g{name}"), &format!("{dir}/g{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
    }
    // ORDER BY を付けずに、ファイルの順のまま比べる
    let cols = "\"店\", k, id, \"件\", x_min";
    let s = query_one(&ctx, &format!("SELECT {cols} FROM gs")).await;
    assert_eq!(s, query_one(&ctx, &format!("SELECT {cols} FROM gp")).await);
    // グループの数は、元のデータの (店, k) の種類の数
    let expected = query_one(&ctx, "SELECT count(*) AS n FROM (SELECT DISTINCT CASE WHEN value % 11 = 0 THEN NULL ELSE value % 13 END AS s, value % 7000 AS k FROM generate_series(1, 30000))").await;
    assert_eq!(expected, query_one(&ctx, "SELECT count(*) AS n FROM gp").await);
    // 実数の sum= も同じ値（足す順番で最後の桁が変わりうるので、丸めて比べる）
    assert_eq!(
        query_one(&ctx, "SELECT round(x_sum, 6) AS x FROM gs").await,
        query_one(&ctx, "SELECT round(x_sum, 6) AS x FROM gp").await
    );
    // NULL のキーは最後にまとまっている（最初の NULL の行の番号 ＝ NULL でない行の数 ＋ 1）
    let nulls = query_one(&ctx, "SELECT min(rn) - 1 AS first_null_before, (SELECT count(\"店\") FROM gp) AS non_null FROM (SELECT row_number() OVER () AS rn, \"店\" FROM gp) WHERE \"店\" IS NULL").await;
    let row = nulls.lines().nth(3).unwrap().to_string();
    let v: Vec<&str> = row.split('|').map(str::trim).filter(|s| !s.is_empty()).collect();
    assert_eq!(v[0], v[1], "{nulls}");
}

/// 大きいファイル（DataFusion がバイトの範囲で分けて同時に読む 10MB 超）でも、1本読みの行の順番はファイルの順のまま。
/// OUTPUT の行の順番と、RECALL（前の行の値）と、LOOKUP の「最初に読んだ1件」で確かめる
#[tokio::test(flavor = "multi_thread")]
async fn 大きいファイルでも行の順番どおりに読む() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1).with_repartition_file_scans(false));
    // x はばらばらの値（圧縮されにくくして、ファイルを 10MB より大きくする）。k は 1,000 通り
    let n = 2_500_000;
    write(&ctx, &format!("SELECT value AS id, (value * 2654435761) % 4294967291 AS x, value % 1000 AS k FROM generate_series(1, {n})"), &format!("{dir}/big.parquet")).await;
    let size = std::fs::metadata(format!("{dir}/big.parquet")).unwrap().len();
    assert!(size > 10 * 1024 * 1024, "ファイルが小さすぎて、範囲で分けて読まれません: {size}");
    let src = format!(
        "LIB_W t '{dir}';\nSTREAM t.big keep=(id k);\n  RECALL keep=直前;\n  前 = 直前;\n  直前 = id;\n  LOOKUP t.big keep=(id -> 最初) key=k;\n  OUTPUT t.o;\nRUN;"
    );
    run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    ctx.register_parquet("o", &format!("{dir}/o.parquet"), ParquetReadOptions::default()).await.unwrap();
    // OUTPUT はファイルの順（id が 1 ずつ増える）、RECALL の値は前の行の id、LOOKUP はキーごとの最初の行（id = k、k = 0 は 1000）
    let check = "SELECT count(*) AS n, \
        sum(CASE WHEN id = row_number THEN 0 ELSE 1 END) AS bad_order, \
        sum(CASE WHEN id = 1 OR \"前\" = id - 1 THEN 0 ELSE 1 END) AS bad_recall, \
        sum(CASE WHEN \"最初\" = CASE WHEN k = 0 THEN 1000 ELSE k END THEN 0 ELSE 1 END) AS bad_lookup \
        FROM (SELECT *, row_number() OVER () AS row_number FROM o)";
    let got = query_one(&ctx, check).await;
    let row = got.lines().nth(3).unwrap().to_string();
    let v: Vec<&str> = row.split('|').map(str::trim).filter(|s| !s.is_empty()).collect();
    assert_eq!(v, vec![n.to_string().as_str(), "0", "0", "0"], "{got}");
}

/// RECALL のディスクへの書き出し（spec §6 の M-7）: メモリの予算を小さくして表を何度もディスクに書き出しても
/// （まとめも起きる）、出力・キーの数・in= は同じ。並列の conflict= の知らせも同じ
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recall_のディスクへの書き出し() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    for p in 1..=3 {
        write(&ctx, &format!("SELECT value AS id, value % 997 AS k FROM generate_series({}, {})", p * 3000 - 2999, p * 3000), &format!("{dir}/q{p}.parquet")).await;
    }
    let mut outputs = Vec::new();
    for budget in [usize::MAX, 3_000] {
        let tag = if budget == usize::MAX { "mem" } else { "disk" };
        let src = format!(
            "LIB_W t '{dir}';
STREAM sys.for keep=i rows=20000;
  k = mod(i * 37, 3001);
  名前 = 'とても長い名前の取引先_' || str(mod(i, 5));
  RECALL key=k keep=(件数 前の名前) in=あり;
  IF あり = 0 THEN 初回 ++;
  件数 ++;
  IF 前の名前 is null THEN 変化 = 0; ELSE IF 前の名前 = 名前 THEN 変化 = 0; ELSE 変化 = 1;
  前の名前 = 名前;
  RECALL keep=(行 一つ前);
  行 ++;
  前の値 = 一つ前;
  一つ前 = k;
  OUTPUT t.r{tag} keep=(i k 件数 変化 行 前の値);
RUN;"
        );
        let opts = RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() };
        let result = run(&parse(&src).unwrap(), &opts).await.unwrap();
        let spilled: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.contains("表をディスクに書き出しながら続けました")).collect();
        let keys: Vec<String> = result.stats.iter().filter(|s| s.starts_with("RECALL") && s.contains("キー")).map(|s| s.to_string()).collect();
        assert_eq!(keys, ["RECALL（5行目）: キー 3001 個", "RECALL（10行目）: キー 1 個"], "{:?}", result.stats);
        if budget == usize::MAX {
            assert!(spilled.is_empty(), "{spilled:?}");
        } else {
            // 何度も書き出す（8 個でまとめるので、まとめも起きる）
            assert_eq!(spilled.len(), 1, "{:?}", result.stats);
            let n: usize = spilled[0].split("続けました（").nth(1).unwrap().split(' ').next().unwrap().parse().unwrap();
            assert!(n > 8, "{spilled:?}");
        }
        ctx.register_parquet(format!("r{tag}"), &format!("{dir}/r{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        let shown = query_one(&ctx, &format!("SELECT count(*) AS n, sum(件数) AS a, max(件数) AS b, sum(変化) AS c, max(行) AS d, sum(前の値) AS e FROM r{tag}")).await;
        let detail = query_one(&ctx, &format!("SELECT * FROM r{tag} WHERE i IN (1, 2, 3002, 19999, 20000) ORDER BY i")).await;
        // 並列（データセットごと）で、k が領域をまたぐのを箱で知らせる
        let par = format!(
            "LIB_W t '{dir}';
STREAM t.q: parallel=file;
  RECALL key=k keep=件数 conflict=box;
  件数 ++;
RUN;"
        );
        let presult = run(&parse(&par).unwrap(), &RunOptions { threads: 4, memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() }).await.unwrap();
        let pkeys: Vec<String> = presult.stats.iter().filter(|s| s.contains("キー") && !s.contains("中間ファイル")).map(|s| s.to_string()).collect();
        // conflict= の確かめも、予算を小さくすると中間ファイルに置く（64 個より多いので、何段かに分けてまとめる）
        let sorted = presult.stats.iter().any(|s| s.contains("conflict= の確かめで、キーがメモリの予算を超えたため"));
        assert_eq!(sorted, budget != usize::MAX, "{:?}", presult.stats);
        outputs.push((shown, detail, presult.pandora.lines(), pkeys));
    }
    assert_eq!(outputs[0], outputs[1]);
    let (shown, detail, boxed, pkeys) = &outputs[0];
    // 件数の合計 = 各キーの 1+2+…（20000 行を 3001 キーに分ける）
    assert!(shown.contains("| 20000 |"), "{shown}");
    assert!(detail.contains("| 3002  |"), "{detail}");
    assert!(boxed.join("\n").contains("同じキーが2つ以上の並列の領域に出てきました"), "{boxed:?}");
    assert!(pkeys.iter().any(|s| s.contains("RECALL（3行目）: キー 2991 個")), "{pkeys:?}");
}

/// RECALL の変数に、自分を使う代入（`累計 = coalesce(累計, 0) + 数量;`）しか無くても型が決まる（spec §3.8）
#[tokio::test]
async fn recall_の自分を使う代入で型が決まる() {
    let src = "STREAM sys.for keep=i rows=3;
  RECALL keep=(合計 実数 前回 名前);
  合計 = coalesce(合計, 0) + i;
  実数 = coalesce(実数, 0) + i / 2;
  前回 = coalesce(前回, '2026-01-01'd) + 1;
  名前 = coalesce(名前, '') || 'a';
RUN;";
    assert_eq!(
        shown(src).await,
        "+---+------+------+------------+------+
| i | 合計 | 実数 | 前回       | 名前 |
+---+------+------+------------+------+
| 1 | 1    | 0.5  | 2026-01-02 | a    |
| 2 | 3    | 1.5  | 2026-01-03 | aa   |
| 3 | 6    | 3.0  | 2026-01-04 | aaa  |
+---+------+------+------------+------+"
    );
}

/// 種類の数: RECALL key=(グループ キー) in=既出; で、初めてのキーだけ 1 を足す。メモリの予算を超えても同じ。
/// 名前が count の変数も、普通の変数として使える
#[tokio::test]
async fn 種類の数は_recall_で数える() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    for (tag, budget) in [("mem", usize::MAX), ("disk", 20_000)] {
        let src = format!(
            "LIB_W t '{dir}';
STREAM sys.for keep=i rows=9000;
  組 = mod(i, 3);
  客 = mod(i * 7, 2000 + 組 * 3);
  RECALL key=(組 客) in=既出;
  count = 1;
  客数 = 0;
  IF 既出 = 0 THEN 客数 = 1;
  OUTPUT t.明細{tag} keep=(組 客);
  GROUPBY t.集計{tag} key=組 sum=(count 客数);
RUN;"
        );
        let r = run(&parse(&src).unwrap(), &RunOptions { memory_budget: etl_engine::memory::Budget::fixed(budget), ..RunOptions::default() }).await.unwrap();
        assert_eq!(r.stats.iter().any(|s| s.starts_with("RECALL") && s.contains("メモリの予算を超えたため")), budget != usize::MAX, "{:?}", r.stats);
        for t in ["明細", "集計"] {
            ctx.register_parquet(format!("{t}{tag}"), &format!("{dir}/{t}{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        }
        let expected = query_one(&ctx, &format!("SELECT \"組\", count(*) AS count, count(DISTINCT \"客\") AS \"客数\" FROM \"明細{tag}\" GROUP BY 1 ORDER BY 1")).await;
        assert_eq!(query_one(&ctx, &format!("SELECT * FROM \"集計{tag}\"")).await, expected);
    }
    let e = parse("STREAM a.b; GROUPBY work.c key=k count=x; RUN;").unwrap_err();
    assert!(e.message.contains("1 を入れた変数を sum= で足します"), "{}", e.message);
}

/// キー・行の数が 42 億件（u32 の番号）を超えたら、エラーにせずディスクに置く（spec §6）。
/// テストでは上限を小さくして、上限が無いときと出力・統計が同じことを確かめる
#[tokio::test]
async fn キーが多すぎるときはディスクに置く() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT value AS id, value % 300 AS k, value * 10 AS v FROM generate_series(1, 1000)", &format!("{dir}/m.parquet")).await;
    let mut outputs = Vec::new();
    for limit in [None, Some(100)] {
        let tag = if limit.is_none() { "mem" } else { "count" };
        let src = format!(
            "LIB_W t '{dir}';
STREAM sys.for keep=i rows=2000;
  k = mod(i * 7, 320);
  LOOKUP t.m keep=(v -> lv id -> lid) key=(k -> k);
  合計 = 0;
  FOREACH t.m keep=(v -> gv) key=(k -> k);
    合計 = 合計 + gv;
  END;
  RECALL key=k keep=件数;
  件数 ++;
  OUTPUT t.o{tag};
  GROUPBY t.g{tag} key=k sum=(i lv);
RUN;"
        );
        let mut opts = RunOptions::default();
        if let Some(n) = limit {
            opts.table_key_limit = n;
        }
        let result = run(&parse(&src).unwrap(), &opts).await.unwrap();
        let why: Vec<&etl_engine::report::Stat> = result.stats.iter().filter(|s| s.contains("42 億件を超えたため")).collect();
        assert_eq!(why.len(), if limit.is_none() { 0 } else { 4 }, "{tag}: {:?}", result.stats);
        assert!(!result.stats.iter().any(|s| s.contains("メモリの予算を超えたため")), "{:?}", result.stats);
        let stats: Vec<String> = result.stats.iter().filter(|s| (s.starts_with("LOOKUP") || s.starts_with("FOREACH t.m") || s.starts_with("RECALL")) && !s.contains("ため")).map(|s| s.to_string()).collect();
        assert_eq!(stats.len(), 4, "{:?}", result.stats);
        ctx.register_parquet(format!("o{tag}"), &format!("{dir}/o{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        let shown = query_one(&ctx, &format!("SELECT count(*) AS n, sum(lv) AS a, sum(lid) AS b, sum(合計) AS c, sum(件数) AS d, max(件数) AS e FROM o{tag}")).await;
        ctx.register_parquet(format!("g{tag}"), &format!("{dir}/g{tag}.parquet"), ParquetReadOptions::default()).await.unwrap();
        let groups = query_one(&ctx, &format!("SELECT * FROM g{tag}")).await;
        outputs.push((shown, groups, stats));
    }
    assert_eq!(outputs[0], outputs[1]);
}

/// LIVE; の途中経過を集める知らせ先と、止める合図（spec §3.10）
fn live_opts() -> (RunOptions, std::sync::Arc<std::sync::Mutex<Vec<String>>>, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sink = log.clone();
    let opts = RunOptions {
        stop: Some(stop.clone()),
        live_log: Some(std::sync::Arc::new(move |m: &str| sink.lock().unwrap().push(m.to_string()))),
        ..RunOptions::default()
    };
    (opts, log, stop)
}

/// 途中経過に text を含む行が count 行出るまで待つ（20 秒で諦める）
async fn wait_log(log: &std::sync::Mutex<Vec<String>>, text: &str, count: usize) {
    for _ in 0..200 {
        if log.lock().unwrap().iter().filter(|l| l.contains(text)).count() >= count {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("「{text}」が出ませんでした: {:#?}", log.lock().unwrap());
}

/// LIVE; のスクリプトを動かした結果（最後のステップ = 読むステップの分）
struct LiveResult {
    stats: Vec<String>,
    pandora: etl_engine::pandora::Pandora,
    written: Vec<etl_engine::exec::Written>,
}

/// スクリプト（BIND・選ぶステップ・読むステップ）を動かして、最後のステップの結果を返す
async fn run_live(src: &str, opts: &RunOptions) -> Result<LiveResult, String> {
    let script = etl_engine::parser::parse_script(src).map_err(|e| e.to_string())?;
    let mut last = None;
    etl_engine::exec::run_script(&script, opts, &mut |e| {
        if let etl_engine::exec::StepEvent::Done(_, r) = e {
            last = Some(LiveResult { stats: r.stats.iter().map(|s| s.to_string()).collect(), pandora: r.pandora.clone(), written: r.written.clone() });
        }
    })
    .await
    .map_err(|e| e.message().into_owned())?;
    Ok(last.expect("ステップが 1 つは終わるはず"))
}


/// 別の名前で書いてから、置き場に名前を変えて置く（書きかけを読まれないように）
async fn put(ctx: &SessionContext, dir: &str, name: &str, sql: &str) {
    let tmp = format!("{dir}/_書きかけ_{name}.parquet");
    write(ctx, sql, &tmp).await;
    std::fs::rename(&tmp, format!("{dir}/置き場/{name}.parquet")).unwrap();
}

/// LIVE;: 選ぶステップがバインド変数に足した名前のデータセットを読む。最初に全部読み、その後は新しく置かれたデータセットだけを読んで、集計に足して書き直す。
/// RECALL は来た順に引き継ぐ。読み終えたデータセットや参照データが変わったら、読み直さずにパンドラの箱で知らせる。
/// 止める合図で、統計を出して終わる
#[tokio::test(flavor = "multi_thread")]
async fn live_新しいデータセットを読み続ける() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let ctx = SessionContext::new();
    let rows = |values: &str| format!("SELECT column1 AS 顧客, column2 AS 数量 FROM (VALUES {values})");
    put(&ctx, &dir, "明細_1", &rows("('a', 1), ('b', 2)")).await;
    put(&ctx, &dir, "明細_2", &rows("('a', 3)")).await;
    write(&ctx, "SELECT column1 AS 顧客, column2 AS 地域 FROM (VALUES ('a', '東'), ('b', '西'))", &format!("{dir}/顧客.parquet")).await;
    let src = format!(
        "LIB_W 置 '{dir}/置き場';
LIB_W t '{dir}';
STREAM 置.明細: keep=(顧客 数量);
  LOOKUP t.顧客 keep=地域 key=顧客;
  RECALL keep=通し番号 in=あり;
  IF あり = 0 THEN 通し番号 = 0;
  通し番号 = 通し番号 + 1;
  GROUPBY t.地域別 key=地域 sum=数量 max=通し番号;
LIVE interval=1;"
    );
    let (opts, log, stop) = live_opts();
    let out = |dir: String| async move {
        let ctx = SessionContext::new();
        ctx.register_parquet("x", &format!("{dir}/地域別.parquet"), ParquetReadOptions::default()).await.unwrap();
        query_one(&ctx, "SELECT * FROM x").await
    };

    let driver = async {
    wait_log(&log, "最初にデータセット 2 個（置.明細_1、置.明細_2）: 3 行を処理 → GROUPBY t.地域別: 2 グループ", 1).await;
    assert_eq!(
        out(dir.clone()).await,
        "+------+------+----------+
| 地域 | 数量 | 通し番号 |
+------+------+----------+
| 東   | 4    | 3        |
| 西   | 2    | 2        |
+------+------+----------+"
    );

    // 新しいデータセットだけを読む（通し番号は前の続きから）
    put(&ctx, &dir, "明細_3", &rows("('b', 10)")).await;
    wait_log(&log, "新しいデータセット 1 個（置.明細_3）: 1 行を処理", 1).await;
    assert_eq!(
        out(dir.clone()).await,
        "+------+------+----------+
| 地域 | 数量 | 通し番号 |
+------+------+----------+
| 東   | 4    | 3        |
| 西   | 12   | 4        |
+------+------+----------+"
    );

    // 読み終えたデータセット・参照データが変わっても読み直さない（知らせるだけ）
    put(&ctx, &dir, "明細_1", &rows("('a', 100)")).await;
    wait_log(&log, "読み終えたデータセット 置.明細_1 が書き換わりました", 1).await;
    write(&ctx, "SELECT column1 AS 顧客, column2 AS 地域 FROM (VALUES ('a', '北'))", &format!("{dir}/_新しい顧客.parquet")).await;
    std::fs::rename(format!("{dir}/_新しい顧客.parquet"), format!("{dir}/顧客.parquet")).unwrap();
    wait_log(&log, "LOOKUP t.顧客 の参照データが変わりました", 1).await;
    std::fs::remove_file(format!("{dir}/置き場/明細_2.parquet")).unwrap();
    wait_log(&log, "読み終えたデータセット 置.明細_2 が消えました", 1).await;

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    };
    let (result, ()) = tokio::join!(run_live(&src, &opts), driver);
    let result = result.unwrap();
    assert!(
        result.stats.iter().any(|s| s == "LIVE: 1 秒ごとに STREAM 置.明細: を見て、2 回読み込みました（最初の読み込みを含む。データセット 3 個、4 行を処理）"),
        "{:#?}",
        result.stats
    );
    assert!(result.stats.iter().any(|s| s.starts_with("GROUPBY t.地域別: 4 行を集計し 2 グループ書き込み")), "{:#?}", result.stats);
    assert_eq!(
        result.pandora.lines(),
        [
            "3行目 STREAM 置.明細:（LIVE）: 読み終えたデータセットが書き換わりました。読み直していません（読み直すには起動し直します）（1 回。最初: 置.明細_1）",
            "3行目 STREAM 置.明細:（LIVE）: 読み終えたデータセットが消えました。集計には残しています（1 回。最初: 置.明細_2）",
            "4行目 LOOKUP t.顧客: 参照データが変わりました。起動したときの内容のまま使っています（新しい内容にするには起動し直します）（1 回。最初: t.顧客）",
        ]
    );
    // 一時ファイルは残らない
    let leftovers: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().filter(|e| e.file_name().to_string_lossy().ends_with(".tmp")).collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

/// LIVE;: 名前の合うデータセットが、まだ 1 つも無ければ、置かれるのを待つ。止める合図で終わる
#[tokio::test(flavor = "multi_thread")]
async fn live_置かれるのを待つ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let src = format!("LIB_W 置 '{dir}/置き場';\nLIB_W t '{dir}';\nSTREAM 置.明細:;\n  GROUPBY t.合計 key=顧客 sum=数量;\nLIVE interval=1;");

    // 置かれないまま止める
    let (opts, log, stop) = live_opts();
    let driver = async {
        wait_log(&log, "STREAM 置.明細: のデータセットが、まだ 1 つも在りません。置かれるのを待っています", 1).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    };
    let (result, ()) = tokio::join!(run_live(&src, &opts), driver);
    let result = result.unwrap();
    assert!(result.stats.iter().any(|s| s == "LIVE: STREAM 置.明細: のデータセットが置かれないまま終わりました"), "{:#?}", result.stats);

    // 置かれたら読む
    let (opts, log, stop) = live_opts();
    let driver = async {
        wait_log(&log, "置かれるのを待っています", 1).await;
        let ctx = SessionContext::new();
        put(&ctx, &dir, "明細_2", "SELECT 'a' AS 顧客, 5 AS 数量").await;
        wait_log(&log, "最初にデータセット 1 個（置.明細_2）: 1 行を処理 → GROUPBY t.合計: 1 グループ", 1).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
    };
    let (result, ()) = tokio::join!(run_live(&src, &opts), driver);
    result.unwrap();
}

/// LIVE; のエラー: 出力先が、読むデータセットに入っている（書き出した結果を、また読んでしまう）
#[tokio::test]
async fn エラー_live() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(&ctx, "SELECT 'a' AS 顧客, 1 AS 数量", &format!("{dir}/明細_1.parquet")).await;
    write(&ctx, "SELECT 'a' AS 顧客, 1 AS 数量", &format!("{dir}/明細の合計.parquet")).await;
    let src = format!("LIB_W 置 '{dir}';\nSTREAM 置.明細:;\n  GROUPBY 置.明細の合計 key=顧客 sum=数量;\nLIVE;");
    let (opts, _, _) = live_opts();
    let Err(e) = run_live(&src, &opts).await else { panic!("エラーになるはず") };
    assert!(
        e.contains("OUTPUT 置.明細の合計: 出力先が、STREAM 置.明細: で読むデータセットに入っています（LIVE; では、書き出した結果を新しいデータセットとして読んでしまうため、出力先は、読む名前に当たらない名前か、別のライブラリにします）"),
        "{e}"
    );
}

/// LIVE;: 読む名前が決まっていれば（バインド変数だけ。前方一致が無い）、置かれたものから読み、すべて読み終えたら自分で終わる（まだ無い名前はパンドラの箱に入れない）
#[tokio::test(flavor = "multi_thread")]
async fn live_名前が決まっていればそろったら終わる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let ctx = SessionContext::new();
    put(&ctx, &dir, "明細_1", "SELECT 'a' AS 顧客, 1 AS 数量").await;
    put(&ctx, &dir, "明細_3", "SELECT 'a' AS 顧客, 3 AS 数量").await;
    let src = format!("LIB_W 置 '{dir}/置き場';\nLIB_W t '{dir}';\nBIND ds 対象 = (明細_1 明細_2 明細_3);\nSTREAM 置.@対象;\n  GROUPBY t.合計 key=顧客 sum=数量;\nLIVE interval=1;");
    let (opts, log, _stop) = live_opts();
    let driver = async {
        wait_log(&log, "最初にデータセット 2 個（置.明細_1、置.明細_3）: 2 行を処理 → GROUPBY t.合計: 1 グループ（", 1).await;
        wait_log(&log, "3 個のうち 2 個を読みました）", 1).await;
        wait_log(&log, "STREAM 置.@対象 を 1 秒ごとに見に行きます（3 個すべてを読むか、Ctrl+C で終わります）", 1).await;
        put(&ctx, &dir, "明細_2", "SELECT 'a' AS 顧客, 2 AS 数量").await;
    };
    // 止める合図を出さなくても、3 個そろえば終わる
    let (result, ()) = tokio::join!(run_live(&src, &opts), driver);
    let result = result.unwrap();
    let log = log.lock().unwrap().clone();
    assert!(log.iter().any(|l| l.contains("新しいデータセット 1 個（置.明細_2）: 1 行を処理") && l.ends_with("3 個のうち 3 個を読みました）")), "{log:#?}");
    assert_eq!(log.last().unwrap(), "STREAM 置.@対象 のデータセット 3 個をすべて読み終えたので、終わります");
    assert!(result.stats.iter().any(|s| s == "LIVE: STREAM 置.@対象 のデータセットをすべて読み終えて、終わりました"), "{:#?}", result.stats);
    assert!(result.pandora.is_empty(), "{:?}", result.pandora.lines());
    let ctx = SessionContext::new();
    ctx.register_parquet("x", &format!("{dir}/合計.parquet"), ParquetReadOptions::default()).await.unwrap();
    assert_eq!(query_one(&ctx, "SELECT * FROM x").await, "+------+------+\n| 顧客 | 数量 |\n+------+------+\n| a    | 6    |\n+------+------+");
}

/// LIVE; の行ごとの OUTPUT: 最初の読み込みでファイルを作り直し、その後の読み込みの行は、同じファイルの後ろに足す（src/append.rs）。
/// 起動し直すと、最初の読み込みで作り直すので、行は重ならない。行の無い読み込みでは足さない
#[tokio::test(flavor = "multi_thread")]
async fn live_行ごとの_output_は同じファイルに足す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let ctx = SessionContext::new();
    put(&ctx, &dir, "明細_1", "SELECT 'a' AS 顧客, 1 AS 数量").await;
    put(&ctx, &dir, "明細_2", "SELECT column1 AS 顧客, column2 AS 数量 FROM (VALUES ('a', 2), ('b', 3))").await;
    let src = format!(
        "LIB_W 置 '{dir}/置き場';\nLIB_W t '{dir}';\nBIND ds 対象 = (明細_1 明細_2 明細_3 明細_4);\nSTREAM 置.@対象;\n  IF 数量 > 1 THEN OUTPUT t.写し;\n  GROUPBY t.合計 key=顧客 sum=数量;\nLIVE interval=1;"
    );
    // 前の実行の残り（足している途中の印）があっても、最初の読み込みで作り直すので関係ない
    std::fs::write(format!("{dir}/写し.parquet.rollback"), "123").unwrap();
    let meta = |dir: &str| {
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        let meta = SerializedFileReader::new(std::fs::File::open(format!("{dir}/写し.parquet")).unwrap()).unwrap().metadata().clone();
        (meta.num_row_groups(), etl_engine::append::prev_len(&meta).is_some())
    };
    for round in 0..2 {
        // 2回目は並列で、全部を最初の読み込みで読む
        let src = if round == 0 { src.clone() } else { src.replace("STREAM 置.@対象;", "STREAM 置.@対象 parallel=file;") };
        let (opts, log, _stop) = live_opts();
        let driver = async {
            if round == 0 {
                wait_log(&log, "最初にデータセット 2 個（置.明細_1、置.明細_2）: 3 行を処理 → OUTPUT t.写し: 2 行を書きました、GROUPBY t.合計: 2 グループ", 1).await;
                // 行の無い読み込み（数量 > 1 の行が無い）では足さない
                put(&ctx, &dir, "明細_3", "SELECT 'a' AS 顧客, 1 AS 数量").await;
                wait_log(&log, "新しいデータセット 1 個（置.明細_3）: 1 行を処理 → OUTPUT t.写し: 0 行を足しました", 1).await;
                assert_eq!(meta(&dir), (1, false));
                put(&ctx, &dir, "明細_4", "SELECT 'b' AS 顧客, 4 AS 数量").await;
                wait_log(&log, "新しいデータセット 1 個（置.明細_4）: 1 行を処理 → OUTPUT t.写し: 1 行を足しました", 1).await;
            }
        };
        let (result, ()) = tokio::join!(run_live(&src, &opts), driver);
        let result = result.unwrap();
        assert!(
            result.stats.iter().any(|s| s.starts_with("OUTPUT t.写し: 3 行書き込み（読み込みのたびに、同じファイルの後ろに足しました） → ")),
            "{round}: {:#?}",
            result.stats
        );
        let expected = if round == 0 { 3 } else { 1 };
        assert!(result.stats.iter().any(|s| s.contains(&format!("{expected} 回読み込みました"))), "{round}: {:#?}", result.stats);
        // 書いたデータセットの一覧にも出る
        assert!(result.written.iter().any(|w| w.name.as_deref() == Some("t.写し") && w.rows == 3), "{round}");
        // 1回目は、最初の読み込みの Row Group と、足した Row Group。2回目は作り直したので1つだけ
        assert_eq!(meta(&dir), if round == 0 { (2, true) } else { (1, false) }, "{round}");
        let ctx = SessionContext::new();
        ctx.register_parquet("x", &format!("{dir}/写し.parquet"), ParquetReadOptions::default()).await.unwrap();
        let out = query_one(&ctx, "SELECT 顧客, 数量 FROM x ORDER BY 数量").await;
        assert_eq!(out, "+------+------+\n| 顧客 | 数量 |\n+------+------+\n| a    | 2    |\n| b    | 3    |\n| b    | 4    |\n+------+------+", "{round}");
    }
    // 書いた名前のファイルだけができる（入力ごとのファイルも、途中の印も残らない）
    let mut files: Vec<String> = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).filter(|n| n.starts_with("写し")).collect();
    files.sort();
    assert_eq!(files, ["写し.parquet"]);

    // 行ごとの OUTPUT の出力先が、読むデータセットに入っているとエラー
    let src = format!("LIB_W 置 '{dir}/置き場';\nBIND ds 対象 = (明細_1 明細_2);\nSTREAM 置.@対象;\n  OUTPUT 置.明細_2;\nLIVE;");
    let (opts, _log, _stop) = live_opts();
    let e = run_live(&src, &opts).await.err().unwrap();
    assert!(e.contains("OUTPUT 置.明細_2: 出力先が、STREAM 置.@対象 で読むデータセットに入っています"), "{e}");
}

/// 足している途中の印（.rollback）が残っているファイルは、足す前の部分だけを読み、パンドラの箱で知らせる（src/append.rs）。
/// ほかの実行が足している最中（後ろが排他になっている）でも、途中で止まって後ろにゴミが残っていても、同じ
#[tokio::test(flavor = "multi_thread")]
async fn 足している途中のファイルは_足す前の部分を読む() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use etl_engine::output::OutputWriter;
    use std::sync::Arc;
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    let path = std::path::PathBuf::from(format!("{dir}/明細.parquet"));
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("名", DataType::Utf8, true)]));
    let batch = |from: i64, to: i64| {
        let names: Vec<String> = (from..to).map(|i| format!("n{}", i % 3)).collect();
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from..to)), Arc::new(StringArray::from(names))]).unwrap()
    };
    let mut w = OutputWriter::create(path.clone(), schema.clone()).unwrap();
    w.write(&batch(0, 100)).unwrap();
    w.finish().unwrap();
    write(&ctx, "SELECT column1 AS id, column2 AS 点 FROM (VALUES (5, 50), (150, 1500))", &format!("{dir}/キー.parquet")).await;

    // STREAM（1本・where=・Row Group ごとの並列）と LOOKUP で読むスクリプト。n は実行ごとに変える出力の名前
    let script = |n: usize| {
        format!(
            "LIB_W t '{dir}';
STREAM t.明細 where=(id >= 0);
  件 = 1; k = 1;
  GROUPBY t.a{n} key=k sum=(id 件);
RUN;
STREAM t.明細 parallel=rowgroup;
  件 = 1; k = 1;
  GROUPBY t.b{n} key=k sum=(id 件);
RUN;
STREAM t.キー;
  LOOKUP t.明細 keep=名 key=id in=有;
  OUTPUT t.c{n};
RUN;"
        )
    };
    // 3つのステップの結果: (STREAM の件数と id の合計, 並列の件数と id の合計, LOOKUP で見つかったキーの数)。パンドラの箱の行も返す
    let run_it = |n: usize| {
        let (dir, src) = (dir.clone(), script(n));
        async move {
            let mut boxes = Vec::new();
            run_script(&parse_script(&src).unwrap(), &RunOptions { threads: 2, ..RunOptions::default() }, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    boxes.extend(r.pandora.lines());
                }
            })
            .await
            .unwrap();
            let ctx = SessionContext::new();
            let mut out = Vec::new();
            for (t, sql) in [("a", "SELECT 件, id FROM x"), ("b", "SELECT 件, id FROM x"), ("c", "SELECT count(名) AS 有 FROM x")] {
                ctx.register_parquet("x", &format!("{dir}/{t}{n}.parquet"), ParquetReadOptions::default()).await.unwrap();
                out.push(query_one(&ctx, sql).await.lines().nth(3).unwrap().to_string());
                ctx.deregister_table("x").unwrap();
            }
            (out, boxes)
        }
    };
    let old = ["| 100 | 4950 |".to_string(), "| 100 | 4950 |".to_string(), "| 1  |".to_string()];
    let note = "足している途中の印（.rollback）があるファイルなので、足す前の部分だけを読みました";

    // 印が無ければ、ふつうに読む
    let (out, boxes) = run_it(0).await;
    assert_eq!((out.as_slice(), boxes.len()), (&old[..], 0), "{boxes:?}");

    // ほかの実行が足している最中（後ろが排他）: 足す前の 100 行を読み、3つのステップがそれぞれ知らせる
    let mut w = OutputWriter::append(path.clone(), schema.clone()).unwrap();
    w.write(&batch(100, 250)).unwrap();
    let (_, finished) = w.finish_pending().unwrap();
    let (out, boxes) = run_it(1).await;
    assert_eq!(out, old);
    assert_eq!(boxes.len(), 3, "{boxes:?}");
    assert!(boxes[0].starts_with(&format!("2行目 STREAM t.明細: {note}")) && boxes[0].contains("（1 回。最初: t.明細: 先頭から "), "{boxes:?}");
    assert!(boxes[2].starts_with(&format!("11行目 LOOKUP t.明細: {note}")), "{boxes:?}");
    // 直接読む口（エディタの一覧・表の表示が使う）も、足す前の部分を読む
    let readable = etl_engine::append::Readable::open(&path).unwrap();
    assert!(readable.pending);
    let rows: usize = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(readable).unwrap().build().unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows, 100);

    // 足し終えたら、足した分も読める（知らせない）
    finished.unwrap().commit().unwrap();
    let (out, boxes) = run_it(2).await;
    assert_eq!((out.as_slice(), boxes.len()), (&["| 250 | 31125 |".to_string(), "| 250 | 31125 |".to_string(), "| 2  |".to_string()][..], 0), "{boxes:?}");

    // 途中で止まったまま（後ろにゴミ、印が残っている）: 足す前の 250 行を読む
    let len = std::fs::metadata(&path).unwrap().len();
    {
        use std::io::Write;
        std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(&[7u8; 4000]).unwrap();
    }
    std::fs::write(format!("{dir}/明細.parquet.rollback"), len.to_string()).unwrap();
    let (out, boxes) = run_it(3).await;
    assert_eq!(out, ["| 250 | 31125 |", "| 250 | 31125 |", "| 2  |"]);
    assert_eq!(boxes.len(), 3, "{boxes:?}");
    assert!(boxes[0].contains(&format!("先頭から {len} バイトまで（ファイルは {} バイト）", len + 4000)), "{boxes:?}");

    // 印の中身がファイルと合わなければ（別のファイルの印など）、印は無いものとして読む。このファイルは後ろがゴミなので、読めない
    std::fs::write(format!("{dir}/明細.parquet.rollback"), "123").unwrap();
    assert!(run(&parse(&format!("LIB_W t '{dir}';\nSTREAM t.明細;\n  OUTPUT t.z;\nRUN;")).unwrap(), &RunOptions::default()).await.is_err());
}

/// 列名の大文字小文字は区別しない（spec §3.2）。
/// 大文字小文字だけ違う列は、keep=(列 -> 変数) で付け替えて読み、パンドラの箱で知らせる
#[tokio::test]
async fn 列名の大文字小文字は区別しない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let ctx = SessionContext::new();
    write(
        &ctx,
        r#"SELECT column1 AS "ID", column2 AS "LowCase", column3 AS "LOWCASE", column4 AS "金額" FROM (VALUES (1, 'a', 'A', 10), (2, 'b', 'x', 20))"#,
        &format!("{dir}/in.parquet"),
    )
    .await;
    write(&ctx, r#"SELECT column1 AS "Id", column2 AS "Name" FROM (VALUES (1, '一'), (2, '二'))"#, &format!("{dir}/m.parquet")).await;
    let run_src = |body: &str| {
        let src = format!("LIB_W t '{dir}';\n{body}");
        async move { run(&parse(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }).await }
    };

    // 書いたとおりの名前で列を選び、付け替えて読む。id / name / ID は大文字小文字を区別せずに見つかる
    let r = run_src(
        "STREAM t.in keep=(id LowCase -> 小 LOWCASE -> 大 金額) where=(LOWCASE ^= 'x' and id > 0);
  LOOKUP t.m keep=name key=ID;
  OUTPUT t.out;
RUN;",
    )
    .await
    .unwrap();
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let expected = "\
+----+----+----+------+------+
| ID | 小 | 大 | 金額 | Name |
+----+----+----+------+------+
| 1  | a  | A  | 10   | 一   |
+----+----+----+------+------+";
    assert_eq!(query_one(&ctx, "SELECT * FROM o").await, expected);
    assert_eq!(
        r.pandora.lines(),
        ["2行目 STREAM t.in: 大文字小文字だけ違う列があります（取り込み先などでは同じ列とみなされることがあります）（1 回。最初: LowCase → 小、LOWCASE → 大）"]
    );

    // 読まなかったときも知らせる
    let r = run_src("STREAM t.in keep=id;\n  OUTPUT t.out2;\nRUN;").await.unwrap();
    assert!(r.pandora.lines()[0].ends_with("（1 回。最初: LowCase（読まなかった）、LOWCASE（読まなかった））"), "{:?}", r.pandora.lines());

    for (body, msg) in [
        ("STREAM t.in; RUN;", "2行目: STREAM t.in: 大文字小文字だけ違う列「LowCase」「LOWCASE」があります。keep= で読む列を書き、keep=(LowCase -> 名前1 LOWCASE -> 名前2) のように別の名前に付け替えてください"),
        ("STREAM t.in keep=LowCase; RUN;", "2行目: STREAM t.in: 列「LowCase」には、大文字小文字だけ違う列「LOWCASE」があります。keep=(LowCase -> 別の名前) のように付け替えて読んでください"),
        ("STREAM t.in keep=(lowcase -> x); RUN;", "STREAM t.in: keep= の「lowcase」は、大文字小文字だけ違う列「LowCase」「LOWCASE」のどちらか決まりません"),
        ("STREAM t.in keep=id where=(lowcase = 'a'); RUN;", "where= の「lowcase」は、大文字小文字だけ違う列「LowCase」「LOWCASE」のどちらか決まりません"),
    ] {
        let e = run_src(body).await.err().unwrap().to_string();
        assert!(e.contains(msg), "{body}: {e}");
    }

    // データセットの並び: 2つ目のファイルの列名の書き方が違っても、1つ目の書き方にそろえて読む
    write(&ctx, r#"SELECT 1 AS "ID", 'p' AS "名""#, &format!("{dir}/a1.parquet")).await;
    write(&ctx, r#"SELECT 2 AS "id", 'q' AS "名""#, &format!("{dir}/a2.parquet")).await;
    run_src("STREAM t.a: where=(Id > 0);\n  OUTPUT t.out3;\nRUN;").await.unwrap();
    ctx.register_parquet("o3", &format!("{dir}/out3.parquet"), ParquetReadOptions::default()).await.unwrap();
    let expected = "\
+----+----+
| ID | 名 |
+----+----+
| 1  | p  |
| 2  | q  |
+----+----+";
    assert_eq!(query_one(&ctx, "SELECT * FROM o3 ORDER BY 1").await, expected);
}

/// LIVE;: 後から来たデータセットの列名の書き方が違っても、1つ目の書き方にそろえて読む。
/// 大文字小文字だけ違う列のあるデータセットは、パンドラの箱で知らせる（spec §3.2）
#[tokio::test(flavor = "multi_thread")]
async fn live_列名の大文字小文字は区別しない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let ctx = SessionContext::new();
    put(&ctx, &dir, "明細_01", r#"SELECT 'a' AS "顧客ID", 1 AS "数量""#).await;
    put(&ctx, &dir, "明細_02", r#"SELECT 'b' AS "顧客id", 2 AS "数量""#).await;
    let src = format!(
        "LIB_W 置 '{dir}/置き場';\nLIB_W t '{dir}';\nBIND ds 対象 = (明細_01 明細_02 明細_03);\nSTREAM 置.@対象 where=(顧客Id ^= 'z');\n  OUTPUT t.明細;\n  GROUPBY t.合計 key=顧客id sum=数量;\nLIVE interval=1;"
    );
    let program = parse(&src).unwrap();
    let (opts, log, _stop) = live_opts();
    let driver = async {
        wait_log(&log, "最初にデータセット 2 個（置.明細_01、置.明細_02）: 2 行を処理", 1).await;
        put(&ctx, &dir, "明細_03", r#"SELECT 'a' AS "顧客Id", 3 AS "数量", 'm' AS "Memo", 'M' AS "MEMO""#).await;
    };
    let (result, ()) = tokio::join!(run(&program, &opts), driver);
    let result = result.unwrap();
    assert_eq!(
        result.pandora.lines(),
        ["4行目 STREAM 置.明細_01 置.明細_02 置.明細_03: 大文字小文字だけ違う列があります（取り込み先などでは同じ列とみなされることがあります）（1 回。最初: 置.明細_03: Memo、MEMO）"]
    );
    let ctx = SessionContext::new();
    ctx.register_parquet("g", &format!("{dir}/合計.parquet"), ParquetReadOptions::default()).await.unwrap();
    assert_eq!(
        query_one(&ctx, "SELECT * FROM g").await,
        "+--------+------+\n| 顧客ID | 数量 |\n+--------+------+\n| a      | 4    |\n| b      | 2    |\n+--------+------+"
    );
    // 行ごとの OUTPUT も、列名は1つ目の書き方（顧客ID）。後から足した行も同じファイルに入る
    ctx.register_parquet("m", &format!("{dir}/明細.parquet"), ParquetReadOptions::default()).await.unwrap();
    assert_eq!(
        query_one(&ctx, "SELECT * FROM m").await,
        "+--------+------+\n| 顧客ID | 数量 |\n+--------+------+\n| a      | 1    |\n| b      | 2    |\n| a      | 3    |\n+--------+------+"
    );
}

/// CSV を読むライブラリ（CSV。リファレンス 14章）: フォルダの CSV を、データセットとして読む。全部の列を文字列として読む。
/// STREAM・LOOKUP・データセットの並びで、Parquet と同じように使える。型は、ステップの中で変換する
#[tokio::test]
async fn libcsv_で読む() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir_all(format!("{dir}/月次")).unwrap();
    std::fs::create_dir_all(format!("{dir}/マスタ")).unwrap();
    // 引用符のある欄と無い欄、欄の中のカンマ、BOM
    std::fs::write(format!("{dir}/月次/売上表2401.csv"), "\u{feff}伝票番号,売上日,顧客コード,数量\n001,2024/01/05,C1,2\n002,2024/01/31,C2,\"a,b\"\n").unwrap();
    std::fs::write(format!("{dir}/月次/売上表2402.csv"), "伝票番号,売上日,顧客コード,数量\n003,2024/02/01,C1,\"5\"\n").unwrap();
    // 同じフォルダの Parquet は、CSV のライブラリのデータセットにならない
    let ctx = SessionContext::new();
    write(&ctx, "SELECT 1 AS x", &format!("{dir}/月次/別.parquet")).await;
    // 顧客: 区切りはタブ、- は NULL
    std::fs::write(format!("{dir}/マスタ/顧客.csv"), "顧客コード\t顧客名\tランク\nC1\t山田\t1\nC2\t佐藤\t-\n").unwrap();
    let run_src = |body: &str| {
        let src = format!("CSV csv '{dir}/月次' parser=text;\nCSV m '{dir}/マスタ' parser=text delimiter=tab null='-';\nLIB_W t '{dir}';\n{body}");
        async move { run(&parse(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }).await }
    };

    let r = run_src(
        "BIND ds 月 = (売上表2401 売上表2402); STREAM csv.@月 filename=元 keep=(伝票番号 売上日 -> 日付文字 顧客コード 数量 -> 数量文字);
  LOOKUP m.顧客 keep=(顧客名 ランク) key=顧客コード;
  売上日 = date(日付文字);
  数量 = int(数量文字);
  OUTPUT t.out;
RUN;",
    )
    .await
    .unwrap();
    ctx.register_parquet("o", &format!("{dir}/out.parquet"), ParquetReadOptions::default()).await.unwrap();
    let expected = "\
+----------+----------+--------+--------+------------+------+----------------+
| 伝票番号 | 数量文字 | 顧客名 | ランク | 売上日     | 数量 | 元             |
+----------+----------+--------+--------+------------+------+----------------+
| 001      | 2        | 山田   | 1      | 2024-01-05 | 2    | csv.売上表2401 |
| 002      | a,b      | 佐藤   |        | 2024-01-31 |      | csv.売上表2401 |
| 003      | 5        | 山田   | 1      | 2024-02-01 | 5    | csv.売上表2402 |
+----------+----------+--------+--------+------------+------+----------------+";
    assert_eq!(query_one(&ctx, "SELECT \"伝票番号\", \"数量文字\", \"顧客名\", \"ランク\", \"売上日\", \"数量\", \"元\" FROM o").await, expected);
    assert_eq!(r.pandora.lines(), ["7行目 代入: 数値・日付として読めない文字列のため NULL にしました（1 回。最初: int('a,b')）"]);
    // 応答時間（初回）は、入力の種類によらず測る（CSV でも出る）
    assert!(r.stats.iter().flat_map(|s| &s.metrics).any(|m| m.name == "応答時間（初回）"), "CSV の入力でも測る");

    // sys.ds には、CSV だけが出る
    let r = run_src("STREAM sys.ds where=(library = 'csv') keep=name;\nRUN;").await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&r)).unwrap().to_string();
    assert!(shown.contains("売上表2401") && shown.contains("売上表2402") && !shown.contains("別"), "{shown}");

    // 無い CSV・書き出し
    let e = run_src("STREAM csv.別;\nRUN;").await.err().unwrap().to_string();
    assert!(e.contains("データセット「csv.別」が見つかりません") && e.contains("「別.csv」を読みます"), "{e}");
    let e = run_src("STREAM csv.売上表2401;\n  OUTPUT csv.写し;\nRUN;").await.err().unwrap().to_string();
    assert!(e.contains("ライブラリ「csv」は読むだけのライブラリです。書き出すには、CSV_W csv 'フォルダ'; と書きます"), "{e}");

    // オプションの誤り
    for (src, want) in [
        ("CSV a 's3://b/x';", "S3 の CSV は読めません"),
        ("CSV a 'x' sep=',';", "CSV の文に「sep=」は書けません（書けるのは、parser=text / auto / self・delimiter=区切り・header=no・start=行番号・quote=引用符・null=NULL とみなす文字・filter='名前の形.拡張子'）"),
        ("CSV a 'x' anonymous;", "CSV の文に「anonymous」は書けません"),
        ("CSV a 'x' delimiter='::';", "delimiter= には半角の 1 文字を書きます"),
        ("CSV a 'x' header=false;", "header= には yes / no を書きます"),
        ("CSV a 'x' start=0;", "start= には 1 以上の行番号を書きます"),
        ("CSV a 'x' start=2 start=3;", "start= が 2 つあります"),
        ("CSV a 'x' parser=csv;", "parser= には text（どの列も文字列。省略時）/ auto（型を推測する）/ self（1行を丸ごと 1 つの文字列）を書きます"),
    ] {
        let e = parse(&format!("{src}\nSTREAM a.t; RUN;")).unwrap_err();
        assert!(e.message.contains(want), "{src}: {e}");
    }
}

/// 列の決め方（parser=）: text（省略時）はどの列も文字列、auto は先頭の行から型を推測、self は 1行を丸ごと 1 つの文字列（line）
#[tokio::test]
async fn libcsv_の_parser() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(format!("{dir}/p.csv"), "コード,売上日,金額,単価,登録\n001,2026/1/5,1200,1.5,2026-01-05 09:00:00\n002,2026/1/6,-,2,2026-01-06 10:30:00\n").unwrap();
    let src = format!(
        "CSV a '{dir}' null='-' parser=auto;\nCSV t '{dir}';\nCSV s '{dir}' parser=SELF start=2;\nSTREAM a.p;\nRUN;\nSTREAM t.p;\nRUN;\nSTREAM s.p;\n  欄 = split(line, ',', 3);\nRUN;"
    );
    let (steps, error) = run_steps(&src).await;
    assert!(error.is_none(), "{error:?}");
    let expected = "\
+--------+------------+------+------+---------------------+
| コード | 売上日     | 金額 | 単価 | 登録                |
+--------+------------+------+------+---------------------+
| 001    | 2026-01-05 | 1200 | 1.5  | 2026-01-05T09:00:00 |
| 002    | 2026-01-06 |      | 2.0  | 2026-01-06T10:30:00 |
+--------+------------+------+------+---------------------+";
    assert_eq!(steps[0].0.as_deref(), Some(expected));
    let expected = "\
+--------+----------+------+------+---------------------+
| コード | 売上日   | 金額 | 単価 | 登録                |
+--------+----------+------+------+---------------------+
| 001    | 2026/1/5 | 1200 | 1.5  | 2026-01-05 09:00:00 |
| 002    | 2026/1/6 | -    | 2    | 2026-01-06 10:30:00 |
+--------+----------+------+------+---------------------+";
    assert_eq!(steps[1].0.as_deref(), Some(expected));
    let expected = "\
+-------------------------------------------+------+
| line                                      | 欄   |
+-------------------------------------------+------+
| 001,2026/1/5,1200,1.5,2026-01-05 09:00:00 | 1200 |
| 002,2026/1/6,-,2,2026-01-06 10:30:00      | -    |
+-------------------------------------------+------+";
    assert_eq!(steps[2].0.as_deref(), Some(expected));

    // parser=auto: 推測に使った行より後ろの、型に合わない値は NULL にして箱で知らせる
    let mut text = "数\n".to_string();
    (0..1000).for_each(|i| text += &format!("{i}\n"));
    std::fs::write(format!("{dir}/q.csv"), text + "abc\n").unwrap();
    let src = format!("CSV a '{dir}' parser=auto;\nSTREAM a.q where=(数 is null);\nRUN;");
    let r = run(&parse(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }).await.unwrap();
    assert_eq!(r.pandora.lines(), ["2行目 STREAM a.q: 列「数」の値を整数として読めないため、NULL にしました（1 回。最初: 'abc'（a.q））"]);
}

/// Shift_JIS の CSV（UTF-8 として読めなければ Shift_JIS）と、表の上に題名の行がある CSV（start=）、見出しの無い CSV（header=no）を読む
#[tokio::test]
async fn libcsv_shift_jis_と開始行() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir_all(format!("{dir}/売上")).unwrap();
    std::fs::create_dir_all(format!("{dir}/顧客")).unwrap();
    let sjis = |s: &str| encoding_rs::SHIFT_JIS.encode(s).0.into_owned();
    // 題名と空の行の後に見出し（3行目から）。値の中の改行（引用符の中）も読む。見出しに書けない文字は _ に直す
    std::fs::write(format!("{dir}/売上/売上2401.csv"), sjis("2024年1月 売上一覧\r\n\r\n顧客 コード,品名,数量\r\n001,\"りんご\n大\",3\r\n002,ﾐｶﾝ,5\r\n")).unwrap();
    std::fs::write(format!("{dir}/顧客/顧客.csv"), "001,山田商店\r\n002,髙橋①\r\n").unwrap();
    let src = format!("CSV csv '{dir}/売上' parser=text start=3;\nCSV m '{dir}/顧客' parser=text header=no;\nSTREAM csv.売上2401;\nRUN;\nSTREAM m.顧客;\nRUN;");
    let (steps, error) = run_steps(&src).await;
    assert!(error.is_none(), "{error:?}");
    let expected = "\
+-------------+--------+------+
| 顧客_コード | 品名   | 数量 |
+-------------+--------+------+
| 001         | りんご | 3    |
|             | 大     |      |
| 002         | ﾐｶﾝ    | 5    |
+-------------+--------+------+";
    assert_eq!(steps[0].0.as_deref(), Some(expected));
    assert!(steps[0].1.iter().any(|s| s == "CSV csv.売上2401: UTF-8 として読めないので、Shift_JIS として読みました"), "{:#?}", steps[0].1);
    let expected = "\
+-----+----------+
| 列1 | 列2      |
+-----+----------+
| 001 | 山田商店 |
| 002 | 髙橋①    |
+-----+----------+";
    assert_eq!(steps[1].0.as_deref(), Some(expected));
    assert!(!steps[1].1.iter().any(|s| s.starts_with("CSV m.顧客")), "{:#?}", steps[1].1);
}

/// Shift_JIS として読めないバイトは「�」にして、列ごとにパンドラの箱で知らせる
#[tokio::test]
async fn libcsv_shift_jis_の文字化けを知らせる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let mut bytes = encoding_rs::SHIFT_JIS.encode("コード,品名,備考\r\n1,りんご,").0.into_owned();
    bytes.extend_from_slice(b"\x82 x\r\n2,"); // 0x82 の後に2バイト目が続かない
    bytes.extend_from_slice(&encoding_rs::SHIFT_JIS.encode("み").0);
    bytes.extend_from_slice(b"\xA0,\x82\r\n3,"); // 0xA0 は Shift_JIS に無いバイト
    bytes.extend_from_slice(&encoding_rs::SHIFT_JIS.encode("ぶどう,良品\r\n").0);
    std::fs::write(format!("{dir}/品目.csv"), bytes).unwrap();
    let src = format!("CSV csv '{dir}' parser=text;\nSTREAM csv.品目;\nRUN;");
    let r = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    let shown = datafusion::arrow::util::pretty::pretty_format_batches(&probe(&r)).unwrap().to_string();
    assert!(shown.contains("| 1      | りんご | � x  |") && shown.contains("| 2      | み�    | �    |") && shown.contains("| 3      | ぶどう | 良品 |"), "{shown}");
    assert_eq!(
        r.pandora.lines(),
        [
            "2行目 STREAM csv.品目: 列「品名」に Shift_JIS として読めない文字があり、「�」にしました（文字化け。UTF-8 でも Shift_JIS でもない文字コードの CSV かもしれません）（1 回。最初: 'み�'（csv.品目））",
            "2行目 STREAM csv.品目: 列「備考」に Shift_JIS として読めない文字があり、「�」にしました（文字化け。UTF-8 でも Shift_JIS でもない文字コードの CSV かもしれません）（2 回。最初: '� x'（csv.品目））",
        ]
    );
}

/// スクリプトを実行し、終わったステップの (結果の表, 統計) と、エラーのメッセージを返す
async fn run_steps(src: &str) -> (Vec<(Option<String>, Vec<String>)>, Option<String>) {
    let mut done = Vec::new();
    let r = run_script(&parse_script(src).unwrap(), &RunOptions::default(), &mut |e| {
        if let StepEvent::Done(_, r) = e {
            let probed = r.written.iter().any(|w| w.name.as_deref() == Some(PROBE));
            let table = probed.then(|| datafusion::arrow::util::pretty::pretty_format_batches(&probe(&r)).unwrap().to_string());
            done.push((table, r.stats.iter().map(|s| s.to_string()).collect()));
        }
    })
    .await;
    (done, r.err().map(|e| e.message().into_owned()))
}

/// 複数のステップ: work を通して受け渡し、work は全部のステップで共有して最後に消す（spec §3.1）
#[tokio::test]
async fn 複数のステップを順に実行する() {
    let (done, err) = run_steps(
        "STREAM sys.for keep=(i -> a) rows=4;
   g = mod(a, 2);
   GROUPBY work.t key=g sum=a;
RUN;
STREAM work.t keep=(a -> n);
   OUTPUT work.t;
RUN;
STREAM work.t;
   m = n * 10;
RUN;",
    )
    .await;
    assert_eq!(err, None);
    assert_eq!(done.len(), 3);
    assert!(done[0].0.is_none() && done[1].0.is_none());
    let table = done[2].0.as_ref().unwrap();
    assert!(table.contains("| 40 |") && table.contains("| 60 |"), "{table}");
    // WORK の行は最初のステップだけ。フォルダは最後に消える
    let work: Vec<&String> = done.iter().flat_map(|(_, s)| s).filter(|s| s.starts_with("WORK: ")).collect();
    assert_eq!(work.len(), 1);
    let path = work[0].trim_start_matches("WORK: ").split('（').next().unwrap();
    assert!(!std::path::Path::new(path).exists(), "{path}");
}

/// 途中のステップがエラーなら、そこで止める。終わったステップの OUTPUT は残る
#[tokio::test]
async fn 途中のステップのエラーで止まる() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let (done, err) = run_steps(&format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=i rows=2; OUTPUT t.a; RUN;
STREAM t.a; x = 無い列; OUTPUT t.b; RUN;
STREAM t.a; OUTPUT t.c; RUN;"
    ))
    .await;
    assert_eq!(done.len(), 1);
    let err = err.unwrap();
    assert!(err.starts_with("ステップ 2: 3行目: "), "{err}");
    let exists = |n: &str| tmp.path().join(format!("{n}.parquet")).exists();
    assert!(exists("a") && !exists("b") && !exists("c"));

    // 後のステップの LIB のフォルダが無ければ、最初のステップも始めない
    let (done, err) = run_steps(&format!(
        "LIB_W t '{dir}';
STREAM sys.for keep=i rows=2; OUTPUT t.d; RUN;
LIB u '{dir}/no_such';
STREAM u.x; RUN;"
    ))
    .await;
    assert!(done.is_empty() && err.unwrap().contains("フォルダが存在しません") && !exists("d"));
}

/// 外に何も残さないステップ（OUTPUT が無い・出力先がすべて _NULL_）は実行せず、統計で知らせる。
/// 書き方の確かめは済ませる。_NULL_ とほかの出力先が一緒なら実行して、_NULL_ に来た行は数えるだけ
#[tokio::test]
async fn 出力先の無いステップは実行しない() {
    // 確認用の OUTPUT を足さない、元の構文解析を使う
    use etl_engine::parser::parse;
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // 実行すれば 0 で割ってパンドラの箱に入るが、実行しないので何も入らない
    for (body, why) in [("x = 1 / 0;", "OUTPUT がありません"), ("x = 1 / 0; OUTPUT _NULL_; IF i > 1 THEN OUTPUT _null_ keep=i;", "出力先がすべて _NULL_ です")] {
        let r = run(&parse(&format!("STREAM sys.for keep=i rows=3; {body} RUN;")).unwrap(), &RunOptions::default()).await.unwrap();
        let stats: Vec<String> = r.stats.iter().map(|s| s.to_string()).filter(|s| !s.starts_with("WORK:")).collect();
        assert_eq!(stats, [format!("STREAM sys.for: このステップは、外に残すものが無いので実行しませんでした（{why}）")], "{body}");
        assert!(r.pandora.is_empty() && r.written.is_empty());
    }
    // 実行しなくても、書き方の間違いはエラーになる
    let e = run(&parse("STREAM sys.for keep=i rows=3; x = 無い + 1; RUN;").unwrap(), &RunOptions::default()).await.err().unwrap().to_string();
    assert!(e.contains("変数「無い」がありません"), "{e}");
    // ほかの出力先があれば実行する
    let src = format!("LIB_W t '{dir}'; STREAM sys.for keep=i rows=3; OUTPUT t.o; IF i > 1 THEN OUTPUT _NULL_; RUN;");
    let r = run(&parse(&src).unwrap(), &RunOptions::default()).await.unwrap();
    assert!(r.stats.iter().any(|s| s.to_string() == "OUTPUT _NULL_: 2 行（書き出しません）"), "{:?}", r.stats);
    assert_eq!(r.written.iter().map(|w| (w.name.as_deref(), w.rows)).collect::<Vec<_>>(), [(Some("t.o"), 3)]);
    assert!(!tmp.path().join("_NULL_.parquet").exists());
}

/// 出力先がコアの数より多いステップも、止まらずに書き終える
/// （エンコードの枠をほかの出力先が空けるのを待っていて、互いに待ったまま止まっていた）
#[tokio::test(flavor = "multi_thread")]
async fn 出力先がコアの数より多いステップ() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let n = 3 * std::thread::available_parallelism().map_or(8, |n| n.get());
    let outputs: String = (0..n).map(|k| format!("   OUTPUT t.o{k};\n")).collect();
    let src = format!("LIB_W t '{dir}';\nSTREAM sys.for keep=i rows=100;\n{outputs}RUN;");
    let program = etl_engine::parser::parse(&src).unwrap();
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), run(&program, &RunOptions::default()))
        .await
        .expect("60 秒たっても終わりません")
        .unwrap();
    assert_eq!(result.written.len(), n);
    assert!(result.written.iter().all(|w| w.rows == 100));
}

/// 進み具合（エディタのフローの図）: 参照データの表を作った行数と大きさの見積もり、処理した入力の行数を数える
/// sys.env: 環境変数を1つ1行で返す（rows= は要らない）
#[tokio::test(flavor = "multi_thread")]
async fn sys_env_は環境変数を返す() {
    // テストの中で環境変数を変えると、ほかのテストに響くので、どの PC にもある PATH を見る（Windows では Path とも書く）
    let all = std::env::vars_os().count();
    let src = "STREAM sys.env;\n   OUTPUT work.全部;\n   IF UPPER(name) = 'PATH' and length(value) > 0 THEN OUTPUT work.path;\nRUN;\n";
    let script = etl_engine::parser::parse_script(src).unwrap();
    let mut written = Vec::new();
    etl_engine::exec::run_script(&script, &RunOptions::default(), &mut |event| {
        if let etl_engine::exec::StepEvent::Done(_, result) = event {
            written = result.written.iter().map(|w| w.rows).collect();
        }
    })
    .await
    .unwrap();
    assert_eq!(written, [all, 1]);
}

/// sys.file: テキストのファイルを 1行 = 1行で返す。sys.process・sys.disk: この PC のプロセスとディスク（どれも rows= は要らない）
#[tokio::test(flavor = "multi_thread")]
async fn sys_file_と_sys_process_と_sys_disk() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(tmp.path().join("a.log"), "INFO 開始\nERROR 読めません\nINFO 終了\n").unwrap();
    std::fs::write(tmp.path().join("b.log"), "ERROR 1\r\nERROR 2\r\n").unwrap();
    let src = format!(
        "/* keep= は書かない（全部の列） */
STREAM sys.file key=('{dir}/a.log' -> file) where=(index(line, 'ERROR') > 0);
   IF file = '{dir}/a.log' and line_no = 2 and line = 'ERROR 読めません' THEN OUTPUT work.エラー;
RUN;
/* フォルダの中のファイルごとに、行を数える（無いファイルは 0 行） */
STREAM sys.dir key=('{dir}' -> dir) where=(not is_dir);
   行数 = 0;
   FOREACH sys.file key=(path -> file) keep=(line);
      行数 = 行数 + 1;
   END;
   IF (name = 'a.log' and 行数 = 3) or (name = 'b.log' and 行数 = 2) THEN OUTPUT work.行数 keep=(name 行数);
RUN;
STREAM sys.file key=('{dir}/無い.log' -> file);
   OUTPUT work.無い;
RUN;
STREAM sys.process;
   OUTPUT work.プロセス;
RUN;
STREAM sys.disk;
   IF free <= total THEN OUTPUT work.ディスク;
RUN;
"
    );
    let script = etl_engine::parser::parse_script(&src).unwrap();
    let mut written: Vec<Vec<usize>> = Vec::new();
    etl_engine::exec::run_script(&script, &RunOptions::default(), &mut |event| {
        if let etl_engine::exec::StepEvent::Done(_, result) = event {
            written.push(result.written.iter().map(|w| w.rows).collect());
        }
    })
    .await
    .unwrap();
    assert_eq!(written[0], [1]);
    assert_eq!(written[1], [2]);
    assert_eq!(written[2], [0]);
    assert!(written[3][0] > 0 && written[4][0] > 0, "{written:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn 進み具合を数える() {
    use etl_engine::progress::{Progress, Work};
    let src = "STREAM sys.for keep=i rows=300;\n   OUTPUT work.m;\nRUN;\nSTREAM sys.for keep=i rows=1000;\n   OUTPUT work.a;\nRUN;\nSTREAM work.a;\n   LOOKUP work.m key=i keep=(i -> j);\n   OUTPUT work.b;\nRUN;\n";
    let script = etl_engine::parser::parse_script(src).unwrap();
    let progress = std::sync::Arc::new(Progress::default());
    let opts = RunOptions { progress: Some(progress.clone()), ..RunOptions::default() };
    let mut seen = Vec::new();
    let watch = progress.clone();
    etl_engine::exec::run_script(&script, &opts, &mut |event| {
        if let etl_engine::exec::StepEvent::Done(n, _) = event {
            seen.push((n, watch.snapshot()));
        }
    })
    .await
    .unwrap();
    // ステップごとに数え直す。3つ目のステップは、表（300 行）を作ってから、入力の 1000 行を処理する
    assert_eq!(seen[0].1.tables.len(), 0);
    let last = &seen[2].1;
    assert_eq!((last.work.clone(), last.input_rows, last.input_total), (Work::Rows, 1000, Some(1000)));
    // 仮想データセットの入力は、全体の行数が分からない
    assert_eq!((seen[1].1.input_total, seen[1].1.input_rows), (None, 1000));
    // 書いた行数は、OUTPUT ごとに数える
    assert_eq!(seen[0].1.outputs, [("work.m".to_string(), 300)]);
    assert_eq!(last.outputs, [("work.b".to_string(), 1000)]);
    let [table] = last.tables.as_slice() else { panic!("{:?}", last.tables) };
    assert_eq!((table.line, table.dataset.as_str(), table.rows, table.spilled), (8, "work.m", 300, false));
    assert!(table.bytes > 300 * 8 && table.budget > table.bytes, "{table:?}");

    // GROUPBY は、集計の途中のグループの数とメモリを数える（書いた行数には入れない）
    let src = "STREAM sys.for keep=i rows=1000;\n   k = mod(i, 10);\n   n = 1;\n   GROUPBY work.g key=k sum=n;\nRUN;\n";
    let script = etl_engine::parser::parse_script(src).unwrap();
    etl_engine::exec::run_script(&script, &opts, &mut |_| {}).await.unwrap();
    let s = progress.snapshot();
    assert!(s.outputs.is_empty(), "{:?}", s.outputs);
    let [g] = s.groups.as_slice() else { panic!("{:?}", s.groups) };
    assert_eq!((g.dataset.as_str(), g.groups, g.spilled), ("work.g", 10, false));
    assert!(g.bytes > 0 && g.budget > g.bytes, "{g:?}");
    assert_eq!(s.recall, None);

    // RECALL の表は、メモリにあるキーの数とメモリを数える
    let src = "STREAM sys.for keep=i rows=1000;\n   k = mod(i, 7);\n   RECALL key=k keep=n;\n   n = coalesce(n, 0) + 1;\n   OUTPUT work.r;\nRUN;\n";
    let script = etl_engine::parser::parse_script(src).unwrap();
    etl_engine::exec::run_script(&script, &opts, &mut |_| {}).await.unwrap();
    let r = progress.snapshot().recall.expect("RECALL がある");
    assert_eq!((r.groups, r.spilled), (7, false));
    assert!(r.bytes > 0 && r.budget > r.bytes, "{r:?}");

    // データセット型のバインド変数: 数は実際の名前で数え、@名前 との対応を別に知らせる
    let src = "BIND ds 出力 = o;\nSTREAM sys.for keep=i rows=5;\n   OUTPUT @出力;\nRUN;\n";
    let script = etl_engine::parser::parse_script(src).unwrap();
    etl_engine::exec::run_script(&script, &opts, &mut |_| {}).await.unwrap();
    let s = progress.snapshot();
    assert_eq!(s.outputs, [("o".to_string(), 5)]);
    assert_eq!(s.aliases, [("@出力".to_string(), vec!["o".to_string()])]);
}

/// CSV_W のライブラリ: 定義ファイル無しで、フォルダの CSV に書く（リファレンス 14章）
#[tokio::test]
async fn csv_w_で書く() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let opts = RunOptions { threads: 1, ..RunOptions::default() };
    // (統計, パンドラの箱)
    let run_src = |src: String| {
        let opts = opts.clone();
        async move {
            let (mut stats, mut boxed) = (Vec::new(), Vec::new());
            run_script(&parse_script(&src).unwrap(), &opts, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                    boxed.extend(r.pandora.lines());
                }
            })
            .await
            .map(|_| (stats, boxed))
        }
    };
    let read = |name: &str| std::fs::read_to_string(format!("{dir}/{name}")).unwrap();
    let rows = "STREAM sys.dfor keep=(date -> 日付) key=('2026-12-24'd -> start_date) rows=2;\n   金額 = day(日付) * 100;\n   率 = 金額 / 8;\n   名前 = '東京,\"本店\"';\n   済 = (金額 > 2400);\n   時 = dhms(日付, 9, 5, 0);\n   メモ = 'あり';\n   IF 済 THEN メモ = null;\n";

    // 書く列と並びは keep= で決まる（名前も変えられる）。文字列でない列は、決まった形で文字にして、箱で知らせる
    let (stats, boxed) = run_src(format!("CSV_W 帳票 '{dir}';\n{rows}   OUTPUT 帳票.月次 keep=(名前 日付 -> 売上日 金額 率 済 時 メモ);\nRUN;")).await.unwrap();
    assert_eq!(
        read("月次.csv"),
        "名前,売上日,金額,率,済,時,メモ\r\n\"東京,\"\"本店\"\"\",2026-12-24,2400,300,false,2026-12-24 09:05:00,あり\r\n\"東京,\"\"本店\"\"\",2026-12-25,2500,312.5,true,2026-12-25 09:05:00,\r\n"
    );
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT 帳票.月次") && s.contains("2 行書き込み（CSV）")), "{stats:?}");
    assert_eq!(
        boxed,
        [
            "10行目 OUTPUT 帳票.月次: 列「売上日」（日付）を、文字にして書きました（YYYY-MM-DD の形）（2 回。最初: 2026-12-24）",
            "10行目 OUTPUT 帳票.月次: 列「金額」（整数）を、文字にして書きました（数字の並び）（2 回。最初: 2400）",
            "10行目 OUTPUT 帳票.月次: 列「率」（実数）を、文字にして書きました（有効数字 15 桁までの数）（2 回。最初: 300）",
            "10行目 OUTPUT 帳票.月次: 列「済」（真偽値）を、文字にして書きました（true / false）（2 回。最初: false）",
            "10行目 OUTPUT 帳票.月次: 列「時」（日時）を、文字にして書きました（YYYY-MM-DD HH:MM:SS の形）（2 回。最初: 2026-12-24 09:05:00）",
        ]
    );
    // 文字列だけを書けば、箱には何も入らない（事前に文字にしておく）
    let (_, boxed) = run_src(format!("CSV_W 帳票 '{dir}';\n{rows}   日 = str(日付);\n   OUTPUT 帳票.文字 keep=(名前 日);\nRUN;")).await.unwrap();
    assert_eq!(read("文字.csv"), "名前,日\r\n\"東京,\"\"本店\"\"\",2026-12-24\r\n\"東京,\"\"本店\"\"\",2026-12-25\r\n");
    assert!(boxed.is_empty(), "{boxed:?}");

    // 読むときは、どの列も文字列（空の欄は NULL）。読んだものを、そのまま後ろに足せる
    let (stats, boxed) = run_src(format!(
        "CSV_W 帳票 '{dir}';\nSTREAM 帳票.月次;\n   OUTPUT work.写し;\nRUN;\nAPPEND 帳票.月次;\n   FOREACH work.写し keep=(名前 売上日 金額 率 済 時 メモ);\n      IF メモ is null THEN メモ = '無し';\n      INSERT;\n   END;\nRUN;\nSTREAM work.写し;\n   長さ = length(金額);\n   IF メモ is null THEN メモ = '無し';\n   OUTPUT 帳票.長さ keep=(長さ メモ);\nRUN;"
    ))
    .await
    .unwrap();
    assert!(read("月次.csv").ends_with("true,2026-12-25 09:05:00,\r\n\"東京,\"\"本店\"\"\",2026-12-24,2400,300,false,2026-12-24 09:05:00,あり\r\n\"東京,\"\"本店\"\"\",2026-12-25,2500,312.5,true,2026-12-25 09:05:00,無し\r\n"), "{}", read("月次.csv"));
    assert_eq!(read("長さ.csv"), "長さ,メモ\r\n4,あり\r\n4,無し\r\n");
    assert!(stats.iter().any(|s| s.starts_with("INSERT 帳票.月次: 2 行を足しました（CSV。今あるファイルの後ろに足しました）")), "{stats:?}");
    assert_eq!(boxed, ["14行目 OUTPUT 帳票.長さ: 列「長さ」（整数）を、文字にして書きました（数字の並び）（2 回。最初: 4）"]);

    // 書き方のオプション（区切り・見出し無し・NULL のときの文字・文字コード）。読むときも、同じ書き方で読む
    run_src(format!("CSV_W 帳票 '{dir}' delimiter=tab header=no null='-' encoding=utf8_bom;\n{rows}   OUTPUT 帳票.タブ keep=(金額 メモ);\nRUN;")).await.unwrap();
    assert_eq!(read("タブ.csv"), "\u{feff}2400\tあり\r\n2500\t-\r\n");
    run_src(format!("CSV_W 帳票 '{dir}' delimiter=tab header=no null='-';\nSTREAM 帳票.タブ;\n   OUTPUT 帳票.戻し;\nRUN;")).await.unwrap();
    assert_eq!(read("戻し.csv"), "2400\tあり\r\n2500\t-\r\n");
    run_src(format!("CSV_W 帳票 '{dir}' encoding=sjis;\n{rows}   OUTPUT 帳票.sjis keep=(メモ);\nRUN;")).await.unwrap();
    assert_eq!(std::fs::read(format!("{dir}/sjis.csv")).unwrap(), b"\x83\x81\x83\x82\r\n\x82\xa0\x82\xe8\r\n\r\n");

    // 今あるファイルに、行を足す（初めは、CSV_W の OUTPUT で作る）。GROUPBY も書ける
    run_src(format!("CSV_W 帳票 '{dir}';\n{rows}   OUTPUT 帳票.ログ keep=(メモ);\nRUN;")).await.unwrap();
    let (stats, _) = run_src(format!("CSV_W 帳票 '{dir}';\nAPPEND 帳票.ログ;\n   メモ = '足した';\n   INSERT;\nRUN;")).await.unwrap();
    assert_eq!(read("ログ.csv"), "メモ\r\nあり\r\n\r\n足した\r\n");
    assert!(stats.iter().any(|s| s.contains("CSV。今あるファイルの後ろに足しました")), "{stats:?}");
    let (_, boxed) = run_src(format!("CSV_W 帳票 '{dir}';\n{rows}   GROUPBY 帳票.集計 key=名前 sum=金額;\nRUN;")).await.unwrap();
    assert_eq!(read("集計.csv"), "名前,金額\r\n\"東京,\"\"本店\"\"\",4900\r\n");
    assert_eq!(boxed, ["10行目 GROUPBY 帳票.集計: 列「金額」（整数）を、文字にして書きました（数字の並び）（1 回。最初: 4900）"]);

    // 書けない書き方
    for (src, want) in [
        (format!("CSV 帳票 '{dir}';\n{rows}   OUTPUT 帳票.x;\nRUN;"), "ライブラリ「帳票」は読むだけのライブラリです。書き出すには、CSV_W 帳票 'フォルダ'; と書きます"),
        (format!("CSV 帳票 '{dir}';\nAPPEND 帳票.月次;\n   名前 = 'x';\n   INSERT;\nRUN;"), "行を足すには、CSV_W 帳票 'フォルダ'; と書きます"),
        (format!("CSV_W 帳票 '{dir}';\nAPPEND 帳票.月次;\n   FOREACH 帳票.月次 keep=名前;\n      INSERT;\n   END;\nRUN;"), "このステップが読んでいるデータセットには、行を足せません"),
        (format!("CSV_W 帳票 '{dir}' encoding=sjis;\n{rows}   名前 = '😀';\n   OUTPUT 帳票.x keep=(名前);\nRUN;"), "Shift_JIS（encoding=sjis）では書けない文字「😀」があります（encoding=utf8_bom にすると"),
        (format!("CSV_W 帳票 '{dir}/無い';\n{rows}   OUTPUT 帳票.x;\nRUN;"), "CSV_W 帳票: フォルダが存在しません"),
    ] {
        let err = run_src(src.clone()).await.unwrap_err().to_string();
        assert!(err.contains(want), "{src}\n{err}");
    }
    assert!(!std::path::Path::new(&format!("{dir}/x.csv")).exists());
    for (src, want) in [
        ("CSV_W 帳票 'd' parser=auto;", "CSV_W の文に parser= は書けません"),
        ("CSV_W 帳票 'd' start=2;", "CSV_W の文に start= は書けません"),
        ("CSV 帳票 'd' encoding=sjis;", "CSV の文に encoding= は書けません"),
        ("CSV_W 帳票 'd' encoding=euc;", "encoding= には utf8 / utf8_bom（Excel で開ける UTF-8）/ sjis（Shift_JIS）を書きます（「euc」があります）"),
        ("CSV_W 帳票 'd' split=3;", "CSV_W の文に「split=」は書けません（書けるのは、encoding=utf8 / utf8_bom / sjis・"),
        ("CSV_W 帳票 's3://b/x';", "CSV の場所には、フォルダを書きます"),
    ] {
        let err = parse_script(src).unwrap_err().to_string();
        assert!(err.contains(want), "{src}\n{err}");
    }
}

/// 行を足すステップ（APPEND データセット; … INSERT; … RUN;）で、今ある Parquet の後ろに足す（リファレンス 4.5・6章）。中身は、CSV のライブラリ（CSV_W）に書いて確かめる
#[tokio::test]
async fn 後ろに足す() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let opts = RunOptions { threads: 1, ..RunOptions::default() };
    let run_src = |body: &str| {
        let src = format!("LIB_W 帳票 '{dir}'; CSV_W 字 '{dir}' encoding=sjis;\n{body}");
        let opts = opts.clone();
        async move {
            let mut stats = Vec::new();
            run_script(&parse_script(&src).unwrap(), &opts, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                }
            })
            .await
            .map(|_| stats)
        }
    };
    let read = |name: &str| std::fs::read_to_string(format!("{dir}/{name}")).unwrap();
    let step = |rows: usize, stmt: &str| format!("STREAM sys.for keep=i rows={rows};\n   {stmt}\nRUN;");

    // 書けない書き方: APPEND は、ステップの頭に書く文（ステップの中には書けない）。オプションは無い
    for (src, want) in [
        ("STREAM sys.for keep=i rows=1;\n   APPEND 帳票.ログ;\nRUN;", "APPEND データセット; は、ステップの頭に書きます（ステップの中には書けません）"),
        ("STREAM sys.for keep=i rows=1;\n   IF i > 0 THEN APPEND 帳票.ログ keep=i;\nRUN;", "APPEND データセット; は、ステップの頭に書きます"),
        ("APPEND _NULL_;\n   INSERT;\nRUN;", "APPEND の足す先を _NULL_ にはできません"),
        ("APPEND 帳票.ログ keep=i;\n   INSERT;\nRUN;", "オプションは、ありません"),
    ] {
        let err = parse_script(src).unwrap_err().to_string();
        assert!(err.contains(want), "{src}\n{err}");
    }
    // 中身を、CSV に書いて確かめる
    let rows_of = |dataset: &str| {
        let src = format!("STREAM {dataset};\n   OUTPUT 字.確認;\nRUN;");
        let dir = dir.clone();
        async move {
            run_src(&src).await.unwrap();
            std::fs::read_to_string(format!("{dir}/確認.csv")).unwrap().replace("\r\n", " ")
        }
    };
    let add = |rows: usize, stmt: &str| format!("APPEND 帳票.蓄積;\n   FOREACH sys.for keep=i rows={rows};\n      {stmt}\n   END;\nRUN;");
    // 足せるのは、今あるデータセットだけ（列の形を、足す先から決める）。初めは OUTPUT で作る
    let err = run_src(&add(2, "INSERT;")).await.unwrap_err().to_string();
    assert!(err.contains("2行目: APPEND 帳票.蓄積: データセットが、まだありません") && err.contains("初めは OUTPUT"), "{err}");
    assert!(!std::path::Path::new(&format!("{dir}/蓄積.parquet")).exists());
    run_src(&step(2, "OUTPUT 帳票.蓄積;")).await.unwrap();
    let stats = run_src(&add(3, "INSERT;")).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 帳票.蓄積: 3 行を足しました")), "{stats:?}");
    assert_eq!(rows_of("帳票.蓄積").await, "i 1 2 1 2 3 ");
    // 0 行なら、ファイルには触れない
    let before = std::fs::read(format!("{dir}/蓄積.parquet")).unwrap();
    run_src(&add(2, "IF i > 9 THEN INSERT;")).await.unwrap();
    assert_eq!(std::fs::read(format!("{dir}/蓄積.parquet")).unwrap(), before);
    assert!(!std::path::Path::new(&format!("{dir}/蓄積.parquet.rollback")).exists());
    // 列の型は、足す先のもの。型の違う値は、代入できない（ファイルはそのまま）
    let err = run_src("APPEND 帳票.蓄積;\n   i = 'a';\n   INSERT;\nRUN;").await.unwrap_err().to_string();
    assert!(err.contains("3行目: 変数「i」（整数）に文字列の値は代入できません"), "{err}");
    assert_eq!(std::fs::read(format!("{dir}/蓄積.parquet")).unwrap(), before);
    // ステップが途中で失敗したら、足した分を取り消す
    let err = run_src("APPEND 帳票.蓄積;\n   FOREACH sys.for keep=i rows=3;\n      s = '😀';\n      INSERT;\n      OUTPUT 字.絵文字 keep=s;\n   END;\nRUN;").await.unwrap_err().to_string();
    assert!(err.contains("Shift_JIS"), "{err}");
    assert_eq!(std::fs::read(format!("{dir}/蓄積.parquet")).unwrap(), before);
    assert!(!std::path::Path::new(&format!("{dir}/蓄積.parquet.rollback")).exists());
    // 読んでいるデータセットには足せない。同じデータセットを OUTPUT で置き換えながらも、足せない
    let err = run_src("APPEND 帳票.蓄積;\n   FOREACH 帳票.蓄積 keep=i;\n      INSERT;\n   END;\nRUN;").await.unwrap_err().to_string();
    assert!(err.contains("このステップが読んでいるデータセットには、行を足せません"), "{err}");
    let err = run_src("APPEND 帳票.蓄積;\n   i = 1;\n   INSERT;\n   OUTPUT 帳票.蓄積;\nRUN;").await.unwrap_err().to_string();
    assert!(err.contains("同じデータセットに、OUTPUT（置き換える）と INSERT（行を足す）の両方は書けません"), "{err}");
    // work にも足せる
    run_src(&format!("{}\nAPPEND work.a;\n   i = 2;\n   INSERT;\nRUN;\nSTREAM work.a;\n   OUTPUT 字.確認;\nRUN;", step(1, "OUTPUT work.a;"))).await.unwrap();
    assert_eq!(read("確認.csv"), "i\r\n1\r\n2\r\n");

    // ---- ライブラリに書いてよいこと（LIB_W。無ければ読むだけ） ----
    const ADD: &str = "APPEND 別.蓄積;\n   i = 7;\n   INSERT;\nRUN;";
    let with = |mark: &str, body: &str| format!("LIB{mark} 別 '{dir}';\n{body}");
    for (mark, body, want) in [
        ("", step(1, "OUTPUT 別.x;"), "4行目: OUTPUT 別.x: ライブラリ「別」は読むだけのライブラリです。書き出すには、LIB_W 別 'フォルダ'; と書きます"),
        ("", step(1, "GROUPBY 別.x key=i;"), "ライブラリ「別」は読むだけのライブラリです。書き出すには"),
        ("", ADD.to_string(), "3行目: APPEND 別.蓄積: ライブラリ「別」は読むだけのライブラリです。行を足すには、LIB_W 別 'フォルダ'; と書きます"),
    ] {
        let err = run_src(&with(mark, &body)).await.unwrap_err().to_string();
        assert!(err.contains(want), "{mark} {body}\n{err}");
    }
    assert!(!std::path::Path::new(&format!("{dir}/x.parquet")).exists());
    run_src(&with("_W", ADD)).await.unwrap();
    run_src(&with("_W", &format!("{ADD}\n{}", step(1, "OUTPUT 別.y;")))).await.unwrap();
    assert_eq!(rows_of("帳票.蓄積").await, "i 1 2 1 2 3 7 7 ");

    // append という名前の変数は、今までどおり使える
    run_src("STREAM sys.for keep=i rows=1;\n   append = i + 1;\n   OUTPUT 字.ログ keep=(append -> i);\nRUN;").await.unwrap();
    assert_eq!(read("ログ.csv"), "i\r\n2\r\n");
}

/// HIVE 形式の Parquet を、何個ものフォルダをまたいで読む: 行の順番は、いつもフォルダの名前の順（リファレンス 13.4）。
/// DataFusion の「手の空いた読み手が、ほかの読み手のファイルを先に取る」仕組みを止めていないと、
/// PC が混んでいるときに、後ろのフォルダの行が先に来ることがある。同時にたくさん動かして確かめる
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hive_形式は_フォルダの名前の順に読む() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let run_src = |body: String| {
        let src = format!("CSV_W 字 '{dir}'; HIVE_W 蓄 '{dir}';\n{body}");
        async move { run_script(&parse_script(&src).unwrap(), &RunOptions::default(), &mut |_| {}).await.map(|_| ()).map_err(|e| e.to_string()) }
    };
    // 区 = 10〜21 の 12 個のフォルダに、2 行ずつ
    run_src("STREAM sys.for keep=(i -> 番号) rows=24;\n   区 = str(10 + mod(番号, 12));\n   OUTPUT 蓄.順 partition=(区);\nRUN;".into()).await.unwrap();
    let want: String = (10..22).flat_map(|k| [k, k]).map(|k| format!("{k} ")).collect();
    for round in 0..6 {
        let runs = (0..24).map(|n| run_src(format!("STREAM 蓄.順 keep=区;\n   OUTPUT 字.確認{n};\nRUN;")));
        for r in futures::future::join_all(runs).await {
            r.unwrap();
        }
        for n in 0..24 {
            let got = std::fs::read_to_string(format!("{dir}/確認{n}.csv")).unwrap().replace("\r\n", " ");
            assert_eq!(got, format!("区 {want}"), "{round} 回目の {n} 本目");
        }
    }
}

/// HIVE 形式の Parquet（HIVE_W のライブラリ）: 分ける列の値ごとのフォルダに書く。INSERT は足し、OUTPUT は置き換える
#[tokio::test]
async fn hive_形式の_parquet() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/置き場")).unwrap();
    let run_src = |body: &str| {
        let src = format!("LIB_W 置 '{dir}'; CSV_W 字 '{dir}' encoding=sjis; HIVE_W 蓄 '{dir}'; HIVE_W 値の庫 '{dir}/置き場';\n{body}");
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
    // 番号 1〜5。月は 11・12・11・12・11、年は 2026
    let step = |rows: usize, stmt: &str| format!("STREAM sys.for keep=(i -> 番号) rows={rows};\n   年 = 2026;\n   月 = 11 + mod(番号 + 1, 2);\n   名前 = 'n' || str(番号);\n   {stmt}\nRUN;");
    // フォルダの下のファイル: (フォルダ, ファイルの数)
    let parts = |sub: &str| {
        let mut out: Vec<(String, usize)> = Vec::new();
        let root = std::path::PathBuf::from(format!("{dir}/{sub}"));
        let mut stack = vec![root.clone()];
        while let Some(d) = stack.pop() {
            let mut files = 0;
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                if e.path().is_dir() {
                    stack.push(e.path());
                } else {
                    assert!(e.file_name().to_string_lossy().starts_with("part-") && e.file_name().to_string_lossy().ends_with(".parquet"), "{:?}", e.path());
                    files += 1;
                }
            }
            if files > 0 {
                out.push((d.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/"), files));
            }
        }
        out.sort();
        out
    };
    // DataFusion で、フォルダの名前から分ける列を戻して読む（Spark などと同じ読み方）
    let read_all = |sub: &str| {
        let folder = format!("{dir}/{sub}/");
        async move {
            let ctx = SessionContext::new();
            let options = ParquetReadOptions::default().table_partition_cols(vec![("年".to_string(), datafusion::arrow::datatypes::DataType::Int64), ("月".to_string(), datafusion::arrow::datatypes::DataType::Int64)]);
            let df = ctx.read_parquet(folder, options).await.unwrap();
            let batches = df.select_columns(&["番号", "名前", "年", "月"]).unwrap().sort(vec![col("番号").sort(true, true), col("名前").sort(true, true)]).unwrap().collect().await.unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push((0..4).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(","));
                }
            }
            rows.join(" ")
        }
    };

    // 初めて書くときは、分ける列を partition= に書く
    let err = run_src(&step(5, "OUTPUT 蓄.蓄積;")).await.unwrap_err();
    assert!(err.contains("6行目: データセット「蓄.蓄積」のフォルダが、まだありません。初めて書くときは、フォルダを分ける列を partition= に書きます（例: OUTPUT 蓄.蓄積 partition=(年 月);"), "{err}");
    // OUTPUT: 値ごとのフォルダに書く。分ける列は、ファイルの中には入れない
    let stats = run_src(&step(5, "OUTPUT 蓄.蓄積 partition=(年 月);")).await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT 蓄.蓄積") && s.contains(": 5 行書き込み（HIVE 形式の Parquet。フォルダ 2 個）")), "{stats:?}");
    assert_eq!(parts("蓄積"), [("年=2026/月=11".to_string(), 1), ("年=2026/月=12".to_string(), 1)]);
    assert_eq!(read_all("蓄積").await, "1,n1,2026,11 2,n2,2026,12 3,n3,2026,11 4,n4,2026,12 5,n5,2026,11");
    // 次からは、今あるフォルダの分け方で書く（partition= は要らない。書くなら、同じ分け方）
    let err = run_src(&step(1, "OUTPUT 蓄.蓄積 partition=(月);")).await.unwrap_err();
    assert!(err.contains("partition=(月) が、今あるフォルダの分け方と違います（今あるフォルダは、年 月 で分けてあります。partition= を消せば、今ある分け方で書きます）"), "{err}");
    // 行を足すステップ（APPEND … INSERT）: 新しいファイルを足すだけ。分ける列は、文字列で入れる
    let stats = run_src("APPEND 蓄.蓄積;\n   番号 = 1;\n   年 = '2026';\n   月 = '11';\n   名前 = 'n1';\n   INSERT;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 蓄.蓄積: 1 行を足しました（HIVE 形式の Parquet。フォルダ 1 個にファイルを足しました）")), "{stats:?}");
    assert_eq!(parts("蓄積"), [("年=2026/月=11".to_string(), 2), ("年=2026/月=12".to_string(), 1)]);
    assert_eq!(read_all("蓄積").await, "1,n1,2026,11 1,n1,2026,11 2,n2,2026,12 3,n3,2026,11 4,n4,2026,12 5,n5,2026,11");
    // OUTPUT: 前からあったファイルを置き換える（ほかのファイルは消さない）
    std::fs::write(format!("{dir}/蓄積/メモ.txt"), "消さない").unwrap();
    std::fs::write(format!("{dir}/蓄積/年=2026/月=11/メモ.txt"), "消さない").unwrap();
    let stats = run_src(&step(2, "OUTPUT 蓄.蓄積 partition=(年 月);")).await.unwrap();
    assert!(stats.iter().any(|s| s.contains("フォルダ 2 個。前からあったファイル 3 個を置き換えました")), "{stats:?}");
    assert!(std::path::Path::new(&format!("{dir}/蓄積/メモ.txt")).exists() && std::path::Path::new(&format!("{dir}/蓄積/年=2026/月=11/メモ.txt")).exists());
    std::fs::remove_file(format!("{dir}/蓄積/メモ.txt")).unwrap();
    std::fs::remove_file(format!("{dir}/蓄積/年=2026/月=11/メモ.txt")).unwrap();
    assert_eq!(read_all("蓄積").await, "1,n1,2026,11 2,n2,2026,12");
    // 途中で失敗したら、前からあったファイルはそのまま（新しいファイルも残らない）
    let err = run_src(&step(3, "s = '😀';\n   OUTPUT 蓄.蓄積 drop=s;\n   OUTPUT 字.絵文字 keep=s;")).await.unwrap_err();
    assert!(err.contains("Shift_JIS"), "{err}");
    assert_eq!(parts("蓄積"), [("年=2026/月=11".to_string(), 1), ("年=2026/月=12".to_string(), 1)]);
    assert_eq!(read_all("蓄積").await, "1,n1,2026,11 2,n2,2026,12");

    // 値の書き方: NULL・空・名前に使えない文字・日付
    run_src("STREAM sys.for keep=(i -> 番号) rows=3;\n   区分 = 'a/b=c';\n   IF 番号 = 2 THEN 区分 = NULL;\n   IF 番号 = 3 THEN 区分 = '';\n   日 = '2026-12-24'd;\n   OUTPUT 値の庫.値 partition=(区分 日);\nRUN;").await.unwrap();
    let dirs: Vec<String> = parts("置き場/値").into_iter().map(|(d, _)| d).collect();
    assert_eq!(dirs, ["区分=__HIVE_DEFAULT_PARTITION__/日=2026-12-24", "区分=a%2Fb%3Dc/日=2026-12-24"]);

    // 書けない書き方
    for (stmt, want) in [
        ("OUTPUT 蓄.誤り partition=(無い);", "6行目: 蓄.誤り: 分ける列「無い」が、書き出す行にありません（ある列: 番号 年 月 名前）"),
        ("OUTPUT 蓄.誤り partition=(番号 年 月 名前);", "書き出す列が、分ける列だけです"),
        ("OUTPUT 置.誤り partition=(年);", "データセット「置.誤り」: partition= は、HIVE のライブラリ（HIVE_W）のデータセットに書くときにだけ書けます"),
        ("GROUPBY 字.誤り key=年 partition=(年);", "partition= は、HIVE のライブラリ"),
    ] {
        let err = run_src(&step(1, stmt)).await.unwrap_err();
        assert!(err.contains(want), "{stmt}\n{err}");
    }
    assert!(!std::path::Path::new(&format!("{dir}/誤り")).exists());
    // 読んでいるデータセットには、足せない（OUTPUT で置き換えることはできる）
    let err = run_src("APPEND 蓄.蓄積;\n   FOREACH 蓄.蓄積 keep=(番号 名前 年 月);\n      INSERT;\n   END;\nRUN;").await.unwrap_err();
    assert!(err.contains("このステップが読んでいるデータセットには、行を足せません"), "{err}");
    let stats = run_src("STREAM 蓄.蓄積;\n   OUTPUT 蓄.蓄積;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.contains("2 行書き込み") && s.contains("（入力を置き換えました）")), "{stats:?}");
    assert_eq!(read_all("蓄積").await, "1,n1,2026,11 2,n2,2026,12");

    // ---- HIVE のライブラリで読む（フォルダの名前から、分けた列を戻す） ----
    let rows_of = |file: &str| {
        let path = format!("{dir}/{file}.parquet");
        async move {
            let batches = SessionContext::new().read_parquet(path, ParquetReadOptions::default()).await.unwrap().collect().await.unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push((0..b.num_columns()).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(","));
                }
            }
            rows.sort();
            rows.join(" ")
        }
    };
    let hive = |body: &str| body.to_string();
    run_src(&hive("STREAM 蓄.蓄積;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,n1,2026,11 2,n2,2026,12");
    // 分けた列の where= は、合うフォルダだけを読む。分けた列は、いつも文字列（数として使うときは int( )）
    let stats = run_src(&hive("STREAM 蓄.蓄積 where=(月 = '12') keep=(番号 月);\n   翌月 = int(月) + 1;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert!(stats.iter().any(|s| s.contains("STREAM 蓄.蓄積: 1 行処理")), "{stats:?}");
    assert_eq!(rows_of("読んだ").await, "2,12,13");
    // NULL のフォルダ・名前に使えない文字を、元の値に戻す。日付で分けたフォルダも、文字列で読む（日付として使うときは date( )）
    run_src(&hive("STREAM 値の庫.値;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,a/b=c,2026-12-24 2,,2026-12-24 3,,2026-12-24");
    run_src(&hive("STREAM 値の庫.値 where=(日 = '2026-12-24' and 区分 = 'a/b=c');\n   翌日 = date(日) + 1;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,a/b=c,2026-12-24,2026-12-25");
    run_src(&hive("STREAM 値の庫.値 where=(区分 is null) keep=番号;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "2 3");
    // LOOKUP でも読める。sys.ds にも出る
    run_src(&hive("STREAM sys.for keep=(i -> 番号) rows=3;\n   LOOKUP 蓄.蓄積 key=番号 keep=(名前 月);\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,n1,11 2,n2,12 3,,");
    run_src(&hive("STREAM sys.ds where=(library = '蓄') keep=dataset;\n   OUTPUT 置.読んだ;\nRUN;")).await.unwrap();
    assert_eq!(rows_of("読んだ").await, "蓄.蓄積");
    // 書けない・無い・文の誤り
    for (src, want) in [
        (format!("HIVE 読 '{dir}';\nSTREAM sys.for keep=i rows=1;\n   OUTPUT 読.蓄積;\nRUN;"), "ライブラリ「読」は読むだけのライブラリです。書き出すには、HIVE_W 読 'フォルダ'; と書きます"),
        ("STREAM sys.for keep=i rows=1;\n   OUTPUT 蓄.x partition=();\nRUN;".to_string(), "partition=( ) の中に名前がありません"),
        (hive("STREAM 蓄.無い;\n   OUTPUT work.x;\nRUN;"), "ライブラリ「蓄」は HIVE のライブラリなので、フォルダ「無い」を読みます"),
        (format!("HIVE 蓄 '{dir}' write;\nSTREAM 蓄.蓄積;\n   OUTPUT work.x;\nRUN;"), "HIVE の文に「write」は書けません"),
        (format!("HIVE 蓄 '{dir}/無いフォルダ';\nSTREAM 蓄.蓄積;\n   OUTPUT work.x;\nRUN;"), "HIVE 蓄: フォルダが存在しません"),
    ] {
        let err = match parse_script(&format!("LIB_W 置 '{dir}';\n{src}")) {
            Ok(_) => run_src(&src).await.unwrap_err(),
            Err(e) => e.to_string(),
        };
        assert!(err.contains(want), "{src}\n{err}");
    }
    // 分け方がそろっていないフォルダは、エラー
    std::fs::create_dir_all(format!("{dir}/蓄積/月=1")).unwrap();
    let err = run_src(&hive("STREAM 蓄.蓄積;\n   OUTPUT work.x;\nRUN;")).await.unwrap_err();
    assert!(err.contains("フォルダの分け方が、そろっていません（同じ深さに、「年=…」と「月=…」のフォルダがあります"), "{err}");
    std::fs::remove_dir(format!("{dir}/蓄積/月=1")).unwrap();
    // 先頭の分けた列を「=」で絞る（名前や値が日本語でも、合う行が返る）
    run_src(&hive("STREAM sys.for keep=(i -> 番号) rows=6;\n   年 = 2026 + mod(番号, 2);\n   y = 年;\n   地域 = '東京';\n   IF mod(番号, 3) = 0 THEN 地域 = 'osaka';\n   日 = '2026-12-24'd + mod(番号, 2);\n   OUTPUT 蓄.年別 partition=(年 地域) keep=(番号 年 地域);\n   OUTPUT 蓄.地域別 partition=(地域 年) keep=(番号 年 地域);\n   OUTPUT 蓄.英字 partition=(y) keep=(番号 y);\n   OUTPUT 蓄.日別 partition=(日 地域) keep=(番号 日 地域);\nRUN;")).await.unwrap();
    for (from, want) in [
        ("蓄.年別 where=(年 = '2026')", "2 4 6"),
        ("蓄.年別 where=(年 = '2027' and 地域 = '東京')", "1 5"),
        ("蓄.年別 where=(年 in ('2027'))", "1 3 5"),
        ("蓄.地域別 where=(地域 = '東京')", "1 2 4 5"),
        ("蓄.地域別 where=(地域 = 'osaka' and 年 = '2026')", "6"),
        ("蓄.英字 where=(y = '2026')", "2 4 6"),
        ("蓄.日別 where=(日 = '2026-12-25')", "1 3 5"),
        ("蓄.日別 where=(日 = '2026-12-24' and 地域 = '東京')", "2 4"),
    ] {
        run_src(&hive(&format!("STREAM {from} keep=番号;\n   OUTPUT 置.読んだ;\nRUN;"))).await.unwrap();
        assert_eq!(rows_of("読んだ").await, want, "{from}");
    }
    // 集計した結果も、分けて書ける（今あるフォルダには、その分け方で。初めてなら partition=）
    run_src(&step(5, "n = 1;\n   GROUPBY 蓄.蓄積 key=(年 月) sum=n;")).await.unwrap();
    assert_eq!(parts("蓄積"), [("年=2026/月=11".to_string(), 1), ("年=2026/月=12".to_string(), 1)]);
    run_src(&step(5, "n = 1;\n   GROUPBY 蓄.集計 key=(年 月) sum=n partition=(年);")).await.unwrap();
    assert_eq!(parts("集計"), [("年=2026".to_string(), 1)]);
    // 今あるフォルダに足す
    run_src(&format!("HIVE_W 足 '{dir}';\nAPPEND 足.蓄積;\n   年 = '2026';\n   月 = '11';\n   n = 1;\n   INSERT;\nRUN;")).await.unwrap();
    assert_eq!(parts("蓄積"), [("年=2026/月=11".to_string(), 2), ("年=2026/月=12".to_string(), 1)]);
}

/// 行を足すステップ（APPEND データセット; … INSERT; … RUN;）で、CSV に足す（リファレンス 14.6・6章）
#[tokio::test(flavor = "multi_thread")]
async fn csv_に行を足す_insert() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let run_src = |body: &str| {
        let src = format!("CSV_W 帳 '{dir}'; CSV_W 無 '{dir}' header=no delimiter=tab null='-'; CSV 読 '{dir}';\n{body}");
        async move {
            let mut stats = Vec::new();
            run_script(&parse_script(&src).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                    stats.extend(r.pandora.lines());
                }
            })
            .await
            .map(|_| stats)
            .map_err(|e| e.to_string())
        }
    };
    let read = |name: &str| std::fs::read_to_string(format!("{dir}/{name}")).unwrap().replace("\r\n", "|");
    std::fs::write(format!("{dir}/ログ.csv"), "番号,内容,日\r\n1,前からある行,2026-12-01\r\n").unwrap();

    // PDV は、今ある見出しの列。どの列も文字列。値を入れなかった列は、空の欄。INSERT の後も、値はそのまま
    let stats = run_src("APPEND 帳.ログ;\n   番号 = '2';\n   内容 = '足した,行';\n   INSERT;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      番号 = str(n + 2);\n      日 = str('2026-12-27'd + n);\n      INSERT;\n   END;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 帳.ログ: 3 行を足しました（CSV。今あるファイルの後ろに足しました）")), "{stats:?}");
    assert!(!stats.iter().any(|s| s.contains("版") || s.contains("文字にして")), "{stats:?}");
    assert_eq!(read("ログ.csv"), "番号,内容,日|1,前からある行,2026-12-01|2,\"足した,行\",|3,\"足した,行\",2026-12-28|4,\"足した,行\",2026-12-29|");
    // 文字列でない値は、入れられない（str( ) で文字にする）。見出しに無い名前の変数は、作業用
    run_src("APPEND 帳.ログ;\n   番号 = 5;\n   INSERT;\nRUN;").await.unwrap_err();
    run_src("APPEND 帳.ログ;\n   数 = 5;\n   番号 = str(数);\n   INSERT;\nRUN;").await.unwrap();
    assert!(read("ログ.csv").ends_with("|5,,|"), "{}", read("ログ.csv"));
    // INSERT を通らなければ、ファイルに触れない。途中でエラーになったら、足した分を取り消す
    let before = read("ログ.csv");
    run_src("APPEND 帳.ログ;\n   番号 = '6';\n   IF 番号 = 'x' THEN INSERT;\nRUN;").await.unwrap();
    run_src("APPEND 帳.ログ;\n   番号 = '6';\n   INSERT;\n   LOOKUP 帳.無いファイル key=番号 keep=内容;\nRUN;").await.unwrap_err();
    assert_eq!(read("ログ.csv"), before);

    // 見出しの無い書き方（header=no）: 列は 列1・列2…（列の数は、1 行目から）。NULL は null= の文字
    std::fs::write(format!("{dir}/表.csv"), "a\tb\tc\r\n").unwrap();
    run_src("APPEND 無.表;\n   列1 = 'x';\n   列3 = 'z';\n   INSERT;\nRUN;").await.unwrap();
    assert_eq!(read("表.csv"), "a\tb\tc|x\t-\tz|");

    // 誤り: まだ無いファイル・空のファイル・読むだけのライブラリ
    let err = run_src("APPEND 帳.無い;\n   a = '1';\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("データセットが、まだありません"), "{err}");
    std::fs::write(format!("{dir}/空.csv"), "").unwrap();
    let err = run_src("APPEND 帳.空;\n   a = '1';\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("列がありません"), "{err}");
    let err = run_src("APPEND 読.ログ;\n   番号 = '9';\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("CSV_W"), "{err}");
}

/// DB の表の読み書き（ODBC ／ ODBC_W）。SQLite の ODBC ドライバーが入っている PC でだけ、DB に書く所まで確かめる
#[tokio::test]
async fn db_の表に書く() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // SQLite の ODBC ドライバーがあれば、それで DB を作る（無ければ、つなげない所までを確かめる）
    let driver = etl_engine::db_out::drivers().unwrap().into_iter().find(|d| d.to_lowercase().contains("sqlite3"));
    let connection = format!("Driver={{{}}};Database={dir}/試し.db", driver.as_deref().unwrap_or("YOSEGI 無いドライバー"));
    let run_src = |body: &str| {
        let src = format!("LIB_W 置 '{dir}'; CSV_W 字 '{dir}' encoding=sjis;\nODBC_W 庫 '{connection}';\n{body}");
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
    let step = |rows: usize, stmt: &str| format!("STREAM sys.for keep=(i -> 番号) rows={rows};\n   名前 = '名' || str(番号);\n   IF 番号 = 2 THEN 名前 = NULL;\n   日 = '2026-12-24'd;\n   {stmt}\nRUN;");

    // 文の誤り
    for (src, want) in [
        ("ODBC x;", "ODBC の接続の文字列（'DSN=名前' など）か、env='環境変数の名前' が必要です"),
        ("ODBC x '';", "ODBC の接続の文字列"),
        ("ODBC x env=;", "env= には、接続の文字列を入れた環境変数の名前を書きます"),
        ("ODBC x 'DSN=x' foo;", "ODBC の文に「foo」は書けません（書けるのは、schema=スキーマ）"),
        ("ODBC x 'DSN=x' schema='a;b';", "schema= のスキーマの名前に、「;」は使えません"),
        ("ODBC x 'DSN=x' schema=a schema=b;", "schema= が 2 つあります"),
    ] {
        let err = parse_script(&format!("{src}\nSTREAM x.t;\n   OUTPUT work.r;\nRUN;")).unwrap_err();
        assert!(err.message.contains(want), "{src}\n{}", err.message);
    }
    // つなぎ方の誤り（ドライバーが無くても確かめられる）。エラーの文に、接続の文字列は出さない
    for (lib, stmt, want) in [
        ("ODBC_W e env='YOSEGI_TEST_無い環境変数';", "APPEND e.t;", "環境変数「YOSEGI_TEST_無い環境変数」がありません"),
        ("ODBC_W e 'Driver={YOSEGI 無いドライバー};Database=x';", "APPEND e.t;", "DB につなげません"),
        ("ODBC_W e 'DSN=x';", "APPEND e.a-b;", ""),
        // 読むだけ・足すだけのライブラリ
        ("ODBC e 'DSN=x';", "APPEND e.t;", "ライブラリ「e」は読むだけのライブラリです。行を足すには、ODBC_W e '接続の文字列'; と書きます"),
        ("ODBC e 'DSN=x';", "OUTPUT e.t;", "書き出すには、ODBC_W e '接続の文字列'; と書きます"),
    ] {
        // APPEND は、ステップの頭に書く文（行を足すステップ）
        let body = if stmt.starts_with("APPEND") { format!("{stmt}\n   番号 = 1;\n   INSERT;\nRUN;") } else { step(1, stmt) };
        let err = match parse_script(&format!("{lib}\n{body}")) {
            Ok(script) => run_script(&script, &RunOptions { threads: 1, ..RunOptions::default() }, &mut |_| {}).await.map(|_| ()).unwrap_err().to_string(),
            Err(e) => e.message,
        };
        assert!(err.contains(want), "{lib} {stmt}\n{err}");
        assert!(!err.contains("Database=x"), "接続の文字列は出さない: {err}");
    }
    // つなげなければ、読むときもエラー
    let err = run_src("ODBC e 'Driver={YOSEGI 無いドライバー};Database=x';\nSTREAM e.t;\n   OUTPUT work.x;\nRUN;").await.unwrap_err();
    assert!(err.contains("DB につなげません") && !err.contains("Database=x"), "{err}");

    // ここから先は、SQLite の ODBC ドライバーが要る
    if driver.is_none() {
        eprintln!("SQLite の ODBC ドライバーが無いので、DB に書く所は確かめていません");
        return;
    }
    let query = |sql: &str| etl_engine::db_out::query_text(&connection, sql).unwrap();
    let cells = |sql: &str| query(sql).into_iter().map(|r| r.into_iter().map(|v| v.unwrap_or_else(|| "NULL".into())).collect::<Vec<_>>().join(",")).collect::<Vec<_>>().join(" ");
    query("CREATE TABLE sales (\"番号\" INTEGER PRIMARY KEY, \"名前\" VARCHAR(20), \"日\" DATE)");
    // 名=E5908D、1=31
    let all = "SELECT \"番号\", hex(\"名前\"), \"名前\" IS NULL, \"日\", typeof(\"番号\") FROM sales ORDER BY 1";

    // 行を足す（APPEND 表; … INSERT;）
    let stats = run_src("APPEND 庫.sales;\n   FOREACH sys.for keep=(i -> n) rows=3;\n      番号 = n;\n      名前 = '名' || str(n);\n      IF n = 2 THEN 名前 = NULL;\n      日 = '2026-12-24'd;\n      INSERT;\n   END;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 庫.sales: 3 行を足しました（DB の表 sales に足しました） → DB の表 sales（庫.sales）")), "{stats:?}");
    assert_eq!(cells(all), "1,E5908D31,0,2026-12-24,integer 2,,1,2026-12-24,integer 3,E5908D33,0,2026-12-24,integer");
    // 行を足すステップ（APPEND 表; … INSERT; … RUN;。リファレンス 16章・6章）: 列の名前と型は、DB に聞く。
    // ステップの中で値を入れていない列は、送らない（DB の側の既定の値・自動の番号になる）。列 = null; と書けば、NULL を送る
    query("CREATE TABLE stock (id INTEGER PRIMARY KEY, \"品\" VARCHAR(20), \"状態\" VARCHAR(10) DEFAULT '未', \"数\" INTEGER, \"入荷\" DATE)");
    let stats = run_src("APPEND 庫.stock;\n   品 = 'りんご';\n   数 = 3;\n   INSERT;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      品 = '品' || str(n);\n      数 += n;\n      入荷 = '2026-12-27'd;\n      INSERT;\n   END;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("INSERT 庫.stock: 3 行を足しました（DB の表 stock に足しました） → DB の表 stock（庫.stock）")), "{stats:?}");
    assert!(!stats.iter().any(|s| s.contains("版")), "{stats:?}");
    let stock = "SELECT id, \"品\", \"状態\", \"数\", \"入荷\" FROM stock ORDER BY 1";
    assert_eq!(cells(stock), "1,りんご,未,3,NULL 2,品1,未,4,2026-12-27 3,品2,未,6,2026-12-27");
    // 列 = null; と書いた列は、NULL を送る（既定の値にならない）。INSERT; INSERT; は 2 行
    run_src("APPEND 庫.stock;\n   品 = 'みかん';\n   状態 = null;\n   INSERT;\n   INSERT;\nRUN;").await.unwrap();
    assert_eq!(cells("SELECT id, \"品\", \"状態\", \"数\" FROM stock WHERE id > 3 ORDER BY 1"), "4,みかん,NULL,NULL 5,みかん,NULL,NULL");
    // 型は、表の列の型。違う型の値は、DB に送る前にエラー。表に無い名前の変数は、作業用（送らない）
    let err = run_src("APPEND 庫.stock;\n   数 = 'たくさん';\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(!err.contains("表 stock に書けません"), "{err}");
    run_src("APPEND 庫.stock;\n   仮 = 10;\n   数 = 仮 * 2;\n   INSERT;\nRUN;").await.unwrap();
    assert_eq!(cells("SELECT id, \"品\", \"状態\", \"数\" FROM stock WHERE id > 5"), "6,NULL,未,20");
    // INSERT を通らなければ、何も送らない。途中で失敗したら、取り消す（1 ステップが 1 トランザクション）
    run_src("APPEND 庫.stock;\n   数 = 1;\n   IF 数 > 9 THEN INSERT;\nRUN;").await.unwrap();
    let err = run_src("APPEND 庫.stock;\n   id = 100;\n   INSERT;\n   id = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("表 stock に書けません"), "{err}");
    assert_eq!(cells("SELECT count(*), max(id) FROM stock"), "6,6");
    // 誤り: 値を入れた列が無い・無い表・足せないライブラリ
    let err = run_src("APPEND 庫.stock;\n   仮 = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    assert!(err.contains("値を入れた列がありません"), "{err}");
    run_src("APPEND 庫.nothing;\n   a = 1;\n   INSERT;\nRUN;").await.unwrap_err();
    let err = run_src(&format!("ODBC 読 '{connection}';\nAPPEND 読.stock;\n   数 = 1;\n   INSERT;\nRUN;")).await.unwrap_err();
    assert!(err.contains("ODBC_W"), "{err}");
    query("DROP TABLE stock");

    // 途中で失敗したら、取り消す（キーが重なる 1〜3 の前に、4 を送っても、4 は残らない）
    let err = run_src("APPEND 庫.sales;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      番号 = 5 - n * 3 + 2;\n      名前 = 'x';\n      日 = '2026-12-24'd;\n      INSERT;\n   END;\nRUN;").await.unwrap_err();
    assert!(err.contains("表 sales に書けません"), "{err}");
    assert_eq!(cells("SELECT count(*) FROM sales"), "3");
    // OUTPUT: 行を置き換える。1,000 行を超えても送れる
    let stats = run_src(&step(2500, "OUTPUT 庫.sales;")).await.unwrap();
    assert!(stats.iter().any(|s| s.contains("2500 行書き込み（DB の表 sales の行を置き換えました）")), "{stats:?}");
    assert_eq!(cells("SELECT count(*), min(\"番号\"), max(\"番号\") FROM sales"), "2500,1,2500");
    // ほかの出力先が失敗したら、DB に書いた分も取り消す
    let err = run_src(&step(3, "s = '😀';\n   OUTPUT 庫.sales keep=(番号 名前 日);\n   OUTPUT 字.絵文字 keep=s;")).await.unwrap_err();
    assert!(err.contains("Shift_JIS"), "{err}");
    assert_eq!(cells("SELECT count(*) FROM sales"), "2500");

    // 書いた Parquet の、(列の名前と型, 行)
    let read_rows = |name: &str| {
        let file = format!("{dir}/{name}.parquet");
        async move {
            let batches = SessionContext::new().read_parquet(file, ParquetReadOptions::default()).await.unwrap().collect().await.unwrap();
            let schema = batches[0].schema().fields().iter().map(|f| format!("{}:{}", f.name(), f.data_type())).collect::<Vec<_>>().join(" ");
            let mut rows = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push((0..b.num_columns()).map(|c| if b.column(c).is_null(r) { "NULL".to_string() } else { datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap() }).collect::<Vec<_>>().join(","));
                }
            }
            (schema, rows.join(" "))
        }
    };
    // 読む: DB の列の型に直る。NULL は NULL。条件は、読んだ後に見る
    run_src("STREAM 庫.sales where=(番号 <= 3);\n   翌日 = 日 + 1;\n   倍 = 番号 * 2;\n   OUTPUT 置.読んだ;\nRUN;").await.unwrap();
    let (schema, rows) = read_rows("読んだ").await;
    assert_eq!(schema, "番号:Int64 名前:Utf8View 日:Date32 翌日:Date32 倍:Int64");
    assert_eq!(rows, "1,名1,2026-12-24,2026-12-25,2 2,NULL,2026-12-24,2026-12-25,4 3,名3,2026-12-24,2026-12-25,6");
    // 8,192 行を超えても読める。LOOKUP でも引ける
    let stats = run_src("STREAM sys.for keep=(i -> 番号) rows=3;\n   番号 = 番号 * 1000;\n   LOOKUP 庫.sales key=番号 keep=(名前 -> 引いた);\n   OUTPUT 置.引いた;\nRUN;\nSTREAM 庫.sales;\n   n = 1;\n   全部 = 1;\n   GROUPBY 置.数 key=全部 sum=n;\nRUN;").await.unwrap();
    let (_, rows) = read_rows("引いた").await;
    assert_eq!(rows, "1000,名1000 2000,名2000 3000,NULL", "{stats:?}");
    let (_, rows) = read_rows("数").await;
    assert_eq!(rows, "1,2500");
    // where= の条件: 結果が変わらないと言える形だけを、DB に送る（送った SELECT の文で確かめる）
    query("CREATE TABLE days (\"番号\" INTEGER, \"名前\" VARCHAR(20), \"日\" DATE, \"額\" DOUBLE)");
    query("INSERT INTO days VALUES (1, 'あ', '2026-12-24', 1.5), (2, 'い', '2026-12-25', 2.5), (3, NULL, '2026-12-26', 3.5), (4, 'A', NULL, NULL), (5, 'a', '2026-12-28', 5.5)");
    for (options, sql, want) in [
        // 整数の比較は送る。読む列は、使う列だけ
        ("keep=(番号) where=(番号 >= 2 and 番号 < 4)", "SELECT \"番号\" FROM days WHERE \"番号\" >= ? AND \"番号\" < ?", "2 3"),
        ("keep=(番号) where=(4 <= 番号)", "SELECT \"番号\" FROM days WHERE \"番号\" >= ?", "4 5"),
        // 文字列は = だけ送る（日本語の値も）。条件に使う列も読む
        ("keep=(番号) where=(名前 = 'い')", "SELECT \"番号\", \"名前\" FROM days WHERE \"名前\" = ?", "2"),
        ("keep=(番号) where=(名前 = 'a')", "SELECT \"番号\", \"名前\" FROM days WHERE \"名前\" = ?", "5"),
        // 文字列の大小と <> は送らない（DB の照合順序で答えが変わり得る）
        ("keep=(番号) where=(名前 > 'A')", "SELECT \"番号\", \"名前\" FROM days", "1 2 5"),
        ("keep=(番号) where=(名前 ^= 'A')", "SELECT \"番号\", \"名前\" FROM days", "1 2 5"),
        // 日付の比較は送る
        ("keep=(番号) where=(日 >= '2026-12-25'd and 日 < '2026-12-28'd)", "SELECT \"番号\", \"日\" FROM days WHERE \"日\" >= ? AND \"日\" < ?", "2 3"),
        ("keep=(番号) where=(日 = '2026-12-24'd)", "SELECT \"番号\", \"日\" FROM days WHERE \"日\" = ?", "1"),
        // or でつないだものは、両方が送れるときだけ送る
        ("keep=(番号) where=(番号 = 1 or 名前 = 'A')", "SELECT \"番号\", \"名前\" FROM days WHERE (\"番号\" = ? OR \"名前\" = ?)", "1 4"),
        ("keep=(番号) where=(番号 = 1 or 名前 > 'a')", "SELECT \"番号\", \"名前\" FROM days", "1 2"),
        // 実数の比較と、計算の入った条件は送らない。送れる部分だけ送る
        ("keep=(番号) where=(額 > 2 and 番号 < 5)", "SELECT \"番号\", \"額\" FROM days WHERE \"番号\" < ?", "2 3"),
        ("keep=(番号) where=(番号 + 1 = 3)", "SELECT \"番号\" FROM days", "2"),
        // 条件が無ければ、全部
        ("keep=(番号 日)", "SELECT \"番号\", \"日\" FROM days", "1,2026-12-24 2,2026-12-25 3,2026-12-26 4,NULL 5,2026-12-28"),
    ] {
        etl_engine::db_in::take_sent();
        run_src(&format!("STREAM 庫.days {options};\n   OUTPUT 置.絞った;\nRUN;")).await.unwrap_or_else(|e| panic!("{options}: {e}"));
        assert_eq!(etl_engine::db_in::take_sent(), [sql], "{options}");
        assert_eq!(read_rows("絞った").await.1, want, "{options}");
    }
    // 値の多い in: 1 つの in で 1000 個、全部で 2000 個までを DB に送る。残りはエンジンの中で絞る（結果は同じ）
    let ints = |n: i64| (2..2 + n).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
    let texts = |n: i64| (0..n).map(|i| format!("'x{i}'")).chain(["'い'".to_string()]).collect::<Vec<_>>().join(", ");
    for (options, params, noted, want) in [
        // 整数の範囲（最小〜最大）は、いつも送る
        (format!("where=(番号 in ({}))", ints(1000)), 1002, 0, "2 3 4 5"),
        (format!("where=(番号 in ({}))", ints(1001)), 2, 1, "2 3 4 5"),
        (format!("where=(番号 in ({}) and 名前 in ({}))", ints(1000), texts(999)), 1002, 1, "2"),
        (format!("where=(番号 in ({}) and 名前 in ({}))", ints(900), texts(899)), 1802, 0, "2"),
    ] {
        etl_engine::db_in::take_sent();
        let stats = run_src(&format!("STREAM 庫.days keep=(番号) {options};
   OUTPUT 置.絞った;
RUN;")).await.unwrap();
        let sent = etl_engine::db_in::take_sent();
        assert_eq!(sent[0].matches('?').count(), params, "{}", sent[0]);
        assert_eq!(format!("{stats:?}").matches("値が多いので DB に送らず").count(), noted, "{stats:?}");
        assert_eq!(read_rows("絞った").await.1, want);
    }
    // 値の多いバインド変数も、範囲だけを送る（1000 個までは、値を全部送る）
    for (n, params) in [(1000, 1002), (1500, 2)] {
        etl_engine::db_in::take_sent();
        run_src(&format!("BIND int 番;\nAPPEND bind.番; FOREACH sys.for keep=i rows={n}; value = i + 1; INSERT; END; RUN;\nSTREAM 庫.days keep=(番号) where=(番号 in (@番));\n   OUTPUT 置.絞った;\nRUN;")).await.unwrap();
        let sent = etl_engine::db_in::take_sent();
        assert_eq!(sent.last().unwrap().matches('?').count(), params, "{sent:?}");
        assert_eq!(read_rows("絞った").await.1, "2 3 4 5");
    }
    // 行にあって表に無い列は、書けない（黙って捨てない。keep= で選ぶ）。表にあって行に無い列は、送らないだけ
    let err = run_src(&step(1, "余り = 1;\n   OUTPUT 庫.days;")).await.unwrap_err();
    assert!(err.contains("庫.days: 列「余り」が、表 days にありません"), "{err}");
    // 行を足すステップでは、表に無い名前の変数は、作業用（送らない）。値を入れなかった列も、送らない
    run_src("APPEND 庫.sales;\n   番号 = 9001;\n   余り = 1;\n   INSERT;\nRUN;").await.unwrap();
    assert_eq!(cells("SELECT \"番号\", \"名前\" IS NULL, \"日\" IS NULL FROM sales WHERE \"番号\" > 9000"), "9001,1,1");
    query("DELETE FROM sales WHERE \"番号\" > 9000");
    // sys.ds には、DB の表も出る
    run_src("STREAM sys.ds where=(library = '庫') keep=(dataset);\n   OUTPUT 置.絞った;\nRUN;").await.unwrap();
    assert_eq!(read_rows("絞った").await.1, "庫.days 庫.sales");

    // 表について調べる: 表の一覧・列と型・主キー・INDEX（一意かどうかと、その列）
    query("CREATE TABLE \"受注\" (\"受注番号\" INTEGER, \"枝番\" INTEGER, \"顧客\" VARCHAR(10), \"受注日\" DATE, \"額\" DOUBLE, PRIMARY KEY (\"受注番号\", \"枝番\"))");
    query("CREATE INDEX \"受注_顧客\" ON \"受注\" (\"顧客\", \"受注日\")");
    query("CREATE UNIQUE INDEX \"受注_一意\" ON \"受注\" (\"顧客\", \"枝番\")");
    let listed = etl_engine::db_info::tables(&connection).unwrap();
    assert!(["days", "sales", "受注"].iter().all(|t| listed.iter().any(|l| l == t)), "{listed:?}");
    let info = etl_engine::db_info::table_info(&connection, "受注").unwrap();
    assert_eq!(info.columns.iter().map(|c| format!("{}:{}", c.name, c.ty)).collect::<Vec<_>>().join(" "), "受注番号:int 枝番:int 顧客:str 受注日:date 額:float");
    assert_eq!(info.primary_key, ["受注番号", "枝番"]);
    let indexes: Vec<String> = info.indexes.iter().map(|i| format!("{}:{}:{}", i.name, if i.unique { "一意" } else { "重複可" }, i.columns.join("+"))).collect();
    assert!(indexes.contains(&"受注_顧客:重複可:顧客+受注日".to_string()) && indexes.contains(&"受注_一意:一意:顧客+枝番".to_string()), "{indexes:?}");
    // 行が1つに決まるか（行を更新する文の決まり）: キーが、主キーか一意の INDEX の列をすべて含むこと
    let key = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    assert!(info.primary_key_answered && info.indexes_answered);
    assert_eq!(info.unique_by(&key(&["枝番", "受注番号"])).unwrap(), "主キー（受注番号 ＋ 枝番）");
    assert_eq!(info.unique_by(&key(&["顧客", "枝番"])).unwrap(), "一意の INDEX 受注_一意（顧客 ＋ 枝番）");
    assert_eq!(info.unique_by(&key(&["受注番号", "枝番", "顧客"])).unwrap(), "主キー（受注番号 ＋ 枝番）");
    let why = info.unique_by(&key(&["顧客", "受注日"])).unwrap_err();
    assert!(why.starts_with("キーの列（顧客 受注日）では、行が1つに決まりません。この表で行が1つに決まるのは: 主キー（受注番号 ＋ 枝番）、一意の INDEX 受注_一意（顧客 ＋ 枝番）"), "{why}");
    assert!(info.unique_by(&key(&["受注番号"])).is_err());
    let none = etl_engine::db_info::table_info(&connection, "days").unwrap();
    assert_eq!(none.unique_by(&key(&["番号"])).unwrap_err(), "この表には、主キーも一意の INDEX もありません");
    // ドライバーが答えないとき
    let silent = etl_engine::db_info::TableInfo::default();
    assert!(silent.unique_by(&key(&["番号"])).unwrap_err().contains("問い合わせに答えないので"));
    // 主キーも INDEX も無い表
    let info = etl_engine::db_info::table_info(&connection, "days").unwrap();
    assert_eq!((info.primary_key.len(), info.indexes.len(), info.columns.len()), (0, 0, 4), "{info:?}");
    assert!(etl_engine::db_info::table_info(&connection, "無い表").unwrap_err().to_string().contains("表 無い表 を調べられません"));
    assert!(etl_engine::db_info::table_info(&connection, "a; DROP TABLE b").unwrap_err().to_string().contains("「;」は使えません"));

    // MODIFY: キーが合う行の、列の値を変更する（UPDATE … SET … WHERE キー）
    query("INSERT INTO \"受注\" VALUES (1, 1, 'あ', '2026-12-01', 10.5), (2, 1, 'い', '2026-12-02', 20.5), (3, 1, 'う', '2026-12-03', 30.5)");
    let orders = "SELECT \"受注番号\", hex(\"顧客\"), \"受注日\", \"額\" FROM \"受注\" ORDER BY 1";
    // 主キーで。keep= に書いた列だけを変える（キーの列は、書かなくても送る）。合う行が無い行は、数えて知らせる
    let stats = run_src("STREAM sys.for keep=(i -> 受注番号) rows=4;\n   枝番 = 1;\n   額 = 受注番号 * 100.0;\n   顧客 = '変えない';\n   MODIFY 庫.受注 key=(受注番号 枝番) keep=額;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("MODIFY 庫.受注（keep=(額 受注番号 枝番)）: 4 行を送りました（DB の表 受注 の 3 行を変更しました。キーに合う行が無かった行が 1 行あります（その行は、何も変えていません）） → DB の表 受注（庫.受注）")), "{stats:?}");
    assert_eq!(cells(orders), "1,E38182,2026-12-01,100.0 2,E38184,2026-12-02,200.0 3,E38186,2026-12-03,300.0");
    // 一意の INDEX で。keep= が無ければ、定義の列のうち行にある列を、すべて変える。NULL にもできる
    let stats = run_src("STREAM sys.for keep=(i -> n) rows=2;\n   枝番 = 1;\n   顧客 = 'あ';\n   IF n = 2 THEN 顧客 = 'い';\n   受注日 = '2027-01-01'd + (n - 1);\n   額 = 1.5;\n   IF n = 2 THEN 額 = NULL;\n   MODIFY 庫.受注 key=(顧客 枝番) drop=n;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.contains("2 行を送りました（DB の表 受注 の 2 行を変更しました）")), "{stats:?}");
    assert_eq!(cells(orders), "1,E38182,2027-01-01,1.5 2,E38184,2027-01-02,NULL 3,E38186,2026-12-03,300.0");
    // 行が1つに決まらないキーでは、変更しない（一意必須）
    let err = run_src("STREAM sys.for keep=(i -> n) rows=1;\n   顧客 = 'あ';\n   額 = 0.0;\n   MODIFY 庫.受注 key=顧客 drop=n;\nRUN;").await.unwrap_err();
    assert!(err.contains("庫.受注: MODIFY できません: キーの列（顧客）では、行が1つに決まりません。この表で行が1つに決まるのは: 主キー（受注番号 ＋ 枝番）、一意の INDEX 受注_一意（顧客 ＋ 枝番）（key= には、主キーか一意の INDEX の列を、すべて書きます"), "{err}");
    let err = run_src("STREAM sys.for keep=(i -> 番号) rows=1;\n   額 = 0.0;\n   MODIFY 庫.days key=番号;\nRUN;").await.unwrap_err();
    assert!(err.contains("MODIFY できません: この表には、主キーも一意の INDEX もありません"), "{err}");
    assert_eq!(cells(orders), "1,E38182,2027-01-01,1.5 2,E38184,2027-01-02,NULL 3,E38186,2026-12-03,300.0");
    // 同じステップのほかの出力先が失敗したら、変更も取り消す
    let err = run_src("STREAM sys.for keep=(i -> 受注番号) rows=3;\n   枝番 = 1;\n   額 = 0.0;\n   s = '😀';\n   MODIFY 庫.受注 key=(受注番号 枝番) keep=額;\n   OUTPUT 字.絵文字 keep=s;\nRUN;").await.unwrap_err();
    assert!(err.contains("Shift_JIS"), "{err}");
    assert_eq!(cells(orders), "1,E38182,2027-01-01,1.5 2,E38184,2027-01-02,NULL 3,E38186,2026-12-03,300.0");
    // 書けない書き方
    for (body, want) in [
        ("STREAM sys.for keep=(i -> a) rows=1;\n   MODIFY work.x key=a;\nRUN;", "4行目: MODIFY work.x: MODIFY・ERASE は、DB の表（ODBC_W のライブラリのデータセット）にだけ使えます"),
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   枝番 = 1;\n   MODIFY 庫.受注 key=(受注番号 枝番);\nRUN;", "MODIFY で変更する列がありません"),
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   額 = 1.0;\n   MODIFY 庫.受注 key=(受注番号 無い);\nRUN;", "MODIFY の key= の列「無い」が、表 受注 にありません"),
        ("APPEND 庫.受注;\n   受注番号 = 1;\n   枝番 = 1;\n   額 = 1.0;\n   顧客 = 'x';\n   受注日 = '2026-01-01'd;\n   INSERT;\n   MODIFY 庫.受注 key=(受注番号 枝番);\nRUN;", "同じ DB の表に、INSERT と MODIFY key=(受注番号 枝番) の両方は、1つのステップでは書けません"),
        ("STREAM 庫.受注;\n   MODIFY 庫.受注 key=(受注番号 枝番);\nRUN;", "このステップが読んでいる DB の表には、書けません"),
    ] {
        let err = run_src(body).await.unwrap_err();
        assert!(err.contains(want), "{body}\n{err}");
    }
    // 読むだけ・足すだけのライブラリでは、変更できない（ODBC_W が要る）
    let no_write = format!("ODBC 足 '{connection}';\nSTREAM sys.for keep=(i -> 受注番号) rows=1;\n   枝番 = 1;\n   額 = 1.0;\n   MODIFY 足.受注 key=(受注番号 枝番);\nRUN;");
    let err = run_script(&parse_script(&no_write).unwrap(), &RunOptions { threads: 1, ..RunOptions::default() }, &mut |_| {}).await.map(|_| ()).unwrap_err().to_string();
    assert!(err.contains("ODBC_W"), "{err}");
    // key= は必ず書く。modify という名前の変数には、代入できる
    let err = parse_script("STREAM sys.for rows=1;\n   MODIFY 庫.受注 keep=額;\nRUN;").unwrap_err();
    assert!(err.message.starts_with("MODIFY には key= が必要です"), "{}", err.message);
    assert!(parse_script("STREAM sys.for rows=1;\n   modify = 1;\n   OUTPUT work.x;\nRUN;").is_ok());

    // ERASE: キーが合う行を消す（DELETE FROM … WHERE キー）。キーに合う行が無い行は、数だけ知らせる
    let stats = run_src("STREAM sys.for keep=(i -> n) rows=2;\n   枝番 = 1;\n   受注番号 = 2;\n   IF n = 2 THEN 受注番号 = 9;\n   ERASE 庫.受注 key=(受注番号 枝番);\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.starts_with("ERASE 庫.受注: 2 行を送りました（DB の表 受注 の 1 行を消しました。キーに合う行が無かった行が 1 行あります）")), "{stats:?}");
    assert_eq!(cells(orders), "1,E38182,2027-01-01,1.5 3,E38186,2026-12-03,300.0");
    for (body, want) in [
        // 行が1つに決まらないキーでは、消さない（一意必須）
        ("STREAM sys.for keep=(i -> n) rows=1;\n   顧客 = 'あ';\n   ERASE 庫.受注 key=顧客;\nRUN;", "庫.受注: ERASE できません: キーの列（顧客）では、行が1つに決まりません"),
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   ERASE 庫.受注 key=(受注番号 無い);\nRUN;", "ERASE 庫.受注 の key=: 変数「無い」がありません"),
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   無い = 1;\n   ERASE 庫.受注 key=(受注番号 無い);\nRUN;", "ERASE の key= の列「無い」が、表 受注 にありません"),
        ("STREAM sys.for keep=(i -> a) rows=1;\n   ERASE work.x key=a;\nRUN;", "MODIFY・ERASE は、DB の表（ODBC_W"),
        // 同じ表に、変更と削除・足すと削除は、1つのステップでは書けない
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   枝番 = 1;\n   額 = 1.0;\n   MODIFY 庫.受注 key=(受注番号 枝番);\n   ERASE 庫.受注 key=(受注番号 枝番);\nRUN;", "同じ DB の表に"),
        ("STREAM sys.for keep=(i -> 受注番号) rows=1;\n   枝番 = 1;\n   額 = 1.0;\n   顧客 = 'x';\n   受注日 = '2026-01-01'd;\n   OUTPUT 庫.受注;\n   ERASE 庫.受注 key=(受注番号 枝番);\nRUN;", "同じ DB の表に"),
        ("STREAM 庫.受注;\n   ERASE 庫.受注 key=(受注番号 枝番);\nRUN;", "このステップが読んでいる DB の表には、書けません"),
    ] {
        let err = run_src(body).await.unwrap_err();
        assert!(err.contains(want), "{body}\n{err}");
    }
    assert_eq!(cells(orders), "1,E38182,2027-01-01,1.5 3,E38186,2026-12-03,300.0");
    for (src, want) in [("STREAM sys.for rows=1;\n   ERASE 庫.受注;\nRUN;", "ERASE には key= が必要です"), ("STREAM sys.for rows=1;\n   ERASE 庫.受注 key=a keep=a;\nRUN;", "ERASE に keep= は書けません")] {
        let err = parse_script(src).unwrap_err();
        assert!(err.message.starts_with(want), "{}", err.message);
    }
    assert!(parse_script("STREAM sys.for rows=1;\n   erase = 1;\n   delete = 2;\n   OUTPUT work.x;\nRUN;").is_ok());

    // エディタで開く: 先頭の行を見せる。条件があれば、合う行を数える
    let stop = std::sync::atomic::AtomicBool::new(false);
    let def = std::path::PathBuf::from("<odbc>/庫/days.table");
    let view = etl_engine::view::view_db(&def, "庫.days", None, 3, &stop).await.unwrap();
    assert_eq!((view.index.len(), view.schema.fields().len(), view.total), (3, 4, 5));
    let view = etl_engine::view::view_db(&def, "庫.days", Some("番号 >= 4"), 100, &stop).await.unwrap();
    assert_eq!((view.index, view.matched, view.total, view.complete), (vec![3, 4], 2, 5, true));
    let err = etl_engine::view::view_db(&std::path::PathBuf::from("<odbc>/庫/無い.table"), "庫.無い", None, 3, &stop).await.err().unwrap();
    assert!(err.contains("DB の表ではありません"), "{err}");

    // 読んでいる表には、書けない
    let err = run_src("APPEND 庫.sales;\n   FOREACH 庫.sales keep=番号;\n      INSERT;\n   END;\nRUN;").await.unwrap_err();
    assert!(err.contains("このステップが読んでいる DB の表には、書けません") || err.contains("このステップが読んでいるデータセットには、行を足せません"), "{err}");
    // 型に直せない値は NULL にして、知らせる
    query("CREATE TABLE memo (\"番号\" INTEGER, \"日\" DATE)");
    query("INSERT INTO memo VALUES ('abc', '2026-12-24 00:00:00'), ('7', 'x')");
    run_src("STREAM 庫.memo;\n   OUTPUT 置.メモ結果;\nRUN;").await.unwrap();
    let (_, rows) = read_rows("メモ結果").await;
    assert_eq!(rows, "NULL,2026-12-24 7,NULL");
}

/// ほかの道具（DataFusion）が Spark と同じ形で分けて書いたフォルダに、HIVE_W で足す・置き換える
#[tokio::test]
async fn ほかの道具が分けて書いたフォルダに足す() {
    use datafusion::dataframe::DataFrameWriteOptions;
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // DataFusion で書く: 番号 1〜4、年 2026、月 11・12（分ける列は、フォルダの名前に入り、ファイルには入らない）
    let ctx = SessionContext::new();
    let df = ctx.sql("select * from (values (1, 'n1', 2026, 11), (2, 'n2', 2026, 12), (3, 'n3', 2026, 11), (4, 'n4', 2026, 12)) as t(\"番号\", \"名前\", \"年\", \"月\")").await.unwrap();
    df.write_parquet(&format!("{dir}/売上/"), DataFrameWriteOptions::new().with_partition_by(vec!["年".to_string(), "月".to_string()]), None).await.unwrap();
    // フォルダの下のファイル（相対パス）
    let files = || {
        let mut out = Vec::new();
        let root = std::path::PathBuf::from(format!("{dir}/売上"));
        let mut stack = vec![root.clone()];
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
    };
    let written = files();
    eprintln!("DataFusion が書いたもの: {written:?}");
    let run_src = |body: &str| {
        let src = format!("LIB_W 置 '{dir}'; HIVE_W 蓄 '{dir}'; HIVE_W 足 '{dir}';\n{body}");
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
    let rows_of = |file: &str| {
        let path = format!("{dir}/{file}.parquet");
        async move {
            let batches = SessionContext::new().read_parquet(path, ParquetReadOptions::default()).await.unwrap().collect().await.unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push((0..b.num_columns()).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(","));
                }
            }
            rows.sort();
            rows.join(" ")
        }
    };

    // DataFusion は、日本語の列の名前を %E5%B9%B4=2026 のように置き換えて書く（Spark は 年=2026 と書く）。この形のままでも読める
    assert!(written.iter().all(|f| f.starts_with("%E5%B9%B4=2026/%E6%9C%88=1")), "{written:?}");
    run_src("STREAM 蓄.売上;\n   OUTPUT 置.読んだ keep=(番号 名前 年 月);\nRUN;").await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,n1,2026,11 2,n2,2026,12 3,n3,2026,11 4,n4,2026,12");
    // フォルダの名前を、Spark が書く形（年=2026/月=11）に直す
    for month in ["11", "12"] {
        std::fs::rename(format!("{dir}/売上/%E5%B9%B4=2026/%E6%9C%88={month}"), format!("{dir}/売上/%E5%B9%B4=2026/月={month}")).unwrap();
    }
    std::fs::rename(format!("{dir}/売上/%E5%B9%B4=2026"), format!("{dir}/売上/年=2026")).unwrap();
    let written = files();
    assert!(written.iter().all(|f| f.starts_with("年=2026/月=1")), "{written:?}");
    // Spark が書くときの形に似せる: ファイルの名前を part-…snappy.parquet にし、_SUCCESS と .crc を置く
    for (n, f) in written.iter().enumerate() {
        let from = std::path::PathBuf::from(format!("{dir}/売上/{f}"));
        let name = format!("part-{n:05}-0f7a3a51-6d0e-4b5c-9a0e-3a1f1c2d4e5f.c000.snappy.parquet");
        std::fs::rename(&from, from.with_file_name(&name)).unwrap();
        std::fs::write(from.with_file_name(format!(".{name}.crc")), b"crc").unwrap();
    }
    std::fs::write(format!("{dir}/売上/_SUCCESS"), b"").unwrap();
    let before = files();

    // DataFusion で、フォルダごと読む（ほかの道具から見た姿）
    let read_all = || {
        let folder = format!("{dir}/売上/");
        async move {
            let ctx = SessionContext::new();
            let options = ParquetReadOptions::default().table_partition_cols(vec![("年".to_string(), datafusion::arrow::datatypes::DataType::Int64), ("月".to_string(), datafusion::arrow::datatypes::DataType::Int64)]);
            let df = ctx.read_parquet(folder, options).await.unwrap();
            let batches = df.select_columns(&["番号", "名前", "年", "月"]).unwrap().sort(vec![col("番号").sort(true, true)]).unwrap().collect().await.unwrap();
            let mut rows = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    rows.push((0..4).map(|c| datafusion::arrow::util::display::array_value_to_string(b.column(c), r).unwrap()).collect::<Vec<_>>().join(","));
                }
            }
            rows.join(" ")
        }
    };
    // 読む: 分けた列がフォルダの名前から戻る。_SUCCESS と .crc は読まない
    run_src("STREAM 蓄.売上;\n   OUTPUT 置.読んだ keep=(番号 名前 年 月);\nRUN;").await.unwrap();
    assert_eq!(rows_of("読んだ").await, "1,n1,2026,11 2,n2,2026,12 3,n3,2026,11 4,n4,2026,12");
    // 足す（HIVE_W）: 今あるフォルダの分け方で、今ある月と、新しい年月に足す。分ける列は、文字列で入れる
    let stats = run_src("APPEND 足.売上;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      番号 = n + 4;\n      名前 = 'n' || str(番号);\n      年 = str(2026 + 番号 - 5);\n      月 = str(12 - 11 * (番号 - 5));\n      INSERT;\n   END;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.contains("2 行を足しました（HIVE 形式の Parquet。フォルダ 2 個にファイルを足しました）")), "{stats:?}");
    // 前からあったものは、そのまま（増えたのは、新しいファイル 2 個だけ）
    let after = files();
    assert!(before.iter().all(|f| after.contains(f)), "{after:?}");
    let added: Vec<&String> = after.iter().filter(|f| !before.contains(f)).collect();
    assert_eq!(added.len(), 2, "{added:?}");
    assert!(added[0].starts_with("年=2026/月=12/part-") && added[1].starts_with("年=2027/月=1/part-"), "{added:?}");
    // ほかの道具からも、このエンジンからも、全部の行が読める
    assert_eq!(read_all().await, "1,n1,2026,11 2,n2,2026,12 3,n3,2026,11 4,n4,2026,12 5,n5,2026,12 6,n6,2027,1");
    run_src("STREAM 蓄.売上 where=(年 = '2026' and 月 = '12');\n   OUTPUT 置.読んだ keep=(番号 名前 年 月);\nRUN;").await.unwrap();
    assert_eq!(rows_of("読んだ").await, "2,n2,2026,12 4,n4,2026,12 5,n5,2026,12");
    // 置き換える（HIVE_W の OUTPUT）: ほかの道具が書いた .parquet は、名前がどうでも置き換える（DuckDB は data_0.parquet。
    // 前は part-….parquet だけを消していて、前の行が残った）。_SUCCESS と、.parquet でないファイルは残す
    std::fs::copy(format!("{dir}/売上/{}", added[0]), format!("{dir}/売上/年=2026/月=12/data_0.parquet")).unwrap();
    std::fs::write(format!("{dir}/売上/年=2026/月=12/メモ.txt"), b"memo").unwrap();
    run_src("STREAM sys.for keep=(i -> 番号) rows=1;\n   名前 = 'x';\n   年 = 2030;\n   月 = 1;\n   OUTPUT 蓄.売上;\nRUN;").await.unwrap();
    assert_eq!(read_all().await, "1,x,2030,1");
    let left = files();
    // 消したファイルの .crc も、一緒に消す
    assert_eq!(left.len(), 3, "{left:?}");
    assert!(left[0] == "_SUCCESS" && left[1] == "年=2026/月=12/メモ.txt" && left[2].starts_with("年=2030/月=1/part-"), "{left:?}");

    // フォルダの名前が DataFusion の形（%E5%B9%B4=2026）のままのフォルダに足すと、同じ書き方のフォルダに足す
    let df = SessionContext::new().sql("select * from (values (1, 2026), (2, 2027)) as t(\"番号\", \"年\")").await.unwrap();
    df.write_parquet(&format!("{dir}/別/"), DataFrameWriteOptions::new().with_partition_by(vec!["年".to_string()]), None).await.unwrap();
    run_src("APPEND 足.別;\n   FOREACH sys.for keep=(i -> n) rows=2;\n      番号 = n + 2;\n      年 = str(2024 + 番号);\n      INSERT;\n   END;\nRUN;").await.unwrap();
    let mut dirs: Vec<String> = std::fs::read_dir(format!("{dir}/別")).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
    dirs.sort();
    assert_eq!(dirs, ["%E5%B9%B4=2026", "%E5%B9%B4=2027", "%E5%B9%B4=2028"]);
    run_src("STREAM 蓄.別 where=(年 = '2027');\n   OUTPUT 置.読んだ keep=(番号 年);\nRUN;").await.unwrap();
    assert_eq!(rows_of("読んだ").await, "2,2027 3,2027");
    // 書き方の違うフォルダが混ざっていたら、エラー
    std::fs::create_dir(format!("{dir}/別/年=2029")).unwrap();
    let err = run_src("STREAM 蓄.別;\n   OUTPUT work.x;\nRUN;").await.unwrap_err();
    assert!(err.contains("列「年」のフォルダの名前の書き方が、そろっていません（「%E5%B9%B4=…」と「年=…」のフォルダがあります"), "{err}");
}

/// 前方一致（STREAM ライブラリ.名前の頭:）: RUN; のステップでは、今ある、名前の合うデータセット（Parquet のライブラリ・CSV のライブラリ）を、名前の順に読む（リファレンス 4章）
#[tokio::test]
async fn 前方一致で読む() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let run_src = |body: &str| {
        let src = format!("LIB_W t '{dir}'; CSV_W 字 '{dir}';\n{body}");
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
    for (name, from) in [("m_02", 20), ("m_01", 10), ("n_01", 90)] {
        run_src(&format!("STREAM sys.for keep=i rows=2;\n   i = i + {from};\n   OUTPUT t.{name};\nRUN;")).await.unwrap();
    }
    // 名前の順に読む。filename= には、読んだデータセットの名前が入る
    let stats = run_src("STREAM t.m_: filename=元;\n   OUTPUT 字.確認;\nRUN;").await.unwrap();
    assert_eq!(read("確認.csv"), "i,元 11,t.m_01 12,t.m_01 21,t.m_02 22,t.m_02 ");
    // 統計の見出しは、読んだデータセットの名前
    assert!(stats.iter().any(|s| s == "STREAM t.m_01 t.m_02: 4 行処理"), "{stats:?}");
    // 1レベル名（work）にも書ける
    run_src("STREAM sys.for keep=i rows=1;\n   OUTPUT w_1;\nRUN;\nSTREAM w_:;\n   OUTPUT 字.確認;\nRUN;").await.unwrap();
    assert_eq!(read("確認.csv"), "i 1 ");
    // 1つも無ければ、そのステップは実行しない（エラーにしない）
    let stats = run_src("STREAM t.無い:;\n   OUTPUT 字.無し;\nRUN;").await.unwrap();
    assert!(stats.iter().any(|s| s.contains("STREAM t.無い: 読むデータセットが 1 つも在りません（名前の合うデータセットが、まだ置かれていません）。このステップは実行しませんでした")), "{stats:?}");
    assert!(!std::path::Path::new(&format!("{dir}/無し.csv")).exists());
    // CSV のライブラリでも選べる（フォルダの .csv を、名前の順に）
    std::fs::write(format!("{dir}/表_2.csv"), "k\nb\n").unwrap();
    std::fs::write(format!("{dir}/表_1.csv"), "k\na\n").unwrap();
    run_src("STREAM 字.表_: filename=元;\n   OUTPUT 字.まとめ;\nRUN;").await.unwrap();
    assert_eq!(read("まとめ.csv"), "k,元 a,字.表_1 b,字.表_2 ");
}

/// 配る見本（samples/）が、どれも誤りなく動く
#[tokio::test(flavor = "multi_thread")]
async fn 見本が動く() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("samples");
    let mut scripts: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|e| e == "ysg")).collect();
    scripts.sort();
    assert_eq!(scripts.len(), 3);
    for path in scripts {
        let src = etl_engine::language::with_root(&std::fs::read_to_string(&path).unwrap(), &dir.display().to_string());
        let script = etl_engine::parser::parse_script(&src).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        etl_engine::exec::run_script(&script, &etl_engine::exec::RunOptions::default(), &mut |_| {}).await.unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    }
}

/// OUTPUT CSV 'ファイル': ライブラリを通さずに、CSV のファイルに直接書く（リファレンス 14.5）
#[tokio::test]
async fn output_csv_でファイルに直接書く() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let opts = RunOptions { threads: 1, ..RunOptions::default() };
    let run_src = |src: String| {
        let opts = opts.clone();
        async move {
            let mut stats = Vec::new();
            let script = parse_script(&src).map_err(|e| e.to_string())?;
            run_script(&script, &opts, &mut |e| {
                if let StepEvent::Done(_, r) = e {
                    stats.extend(r.stats.iter().map(|s| s.to_string()));
                }
            })
            .await
            .map(|_| stats)
            .map_err(|e| e.to_string())
        }
    };
    let bytes = |name: &str| std::fs::read(format!("{dir}/{name}")).unwrap();
    let read = |name: &str| String::from_utf8(bytes(name)).unwrap();
    let step = |outputs: &str| format!("ROOT '{dir}';\nSTREAM sys.for keep=(i -> 番号) rows=2;\n   名 = '品' || str(番号);\n   空 = '';\n   IF 番号 = 2 THEN 空 = null;\n{outputs}\nRUN;");

    // 相対パスは ROOT から。書き方のオプションと keep= は、どの順でも書ける
    let stats = run_src(step("   OUTPUT CSV '売上.csv' keep=(名 -> 商品 空) encoding=utf8_bom delimiter=';' null='-';")).await.unwrap();
    assert_eq!(read("売上.csv"), "\u{feff}商品;空\r\n品1;\r\n品2;-\r\n");
    assert!(stats.iter().any(|s| s.starts_with("OUTPUT CSV '売上.csv'") && s.contains("2 行書き込み（CSV）")), "{stats:?}");
    // 短い形・タブ・見出しなし・Shift_JIS・.csv でない拡張子。もう一度書くと、置き換える
    for _ in 0..2 {
        run_src(step("   outp csv \"一覧.txt\" delimiter=tab header=no encoding=sjis drop=(空 番号);\n   OUTPUT work.確認;")).await.unwrap();
        assert_eq!(bytes("一覧.txt"), [0x95, 0x69, b'1', b'\r', b'\n', 0x95, 0x69, b'2', b'\r', b'\n']);
    }
    // 同じファイルに、同じ書き方なら 2 か所から書ける
    run_src(step("   IF 番号 = 1 THEN OUTPUT CSV '二か所.csv' keep=名;\n   ELSE OUTPUT CSV './二か所.csv' keep=名;")).await.unwrap();
    assert_eq!(read("二か所.csv"), "名\r\n品1\r\n品2\r\n");
    // 書いた CSV を、ライブラリで読める。読んでいる CSV を、書き直すこともできる
    run_src(format!("CSV 手元 '{dir}';\nSTREAM 手元.二か所;\n   名 = 名 || '改';\n   OUTPUT CSV '{dir}/二か所.csv';\nRUN;")).await.unwrap();
    assert_eq!(read("二か所.csv"), "名\r\n品1改\r\n品2改\r\n");

    // 名前が csv の work のデータセットは、今までどおり
    run_src(step("   OUTPUT csv;")).await.unwrap();

    // 誤り
    for (outputs, message) in [
        ("   OUTPUT CSV '無い/売上.csv';", "フォルダが存在しません"),
        ("   OUTPUT CSV '売上';", "拡張子まで"),
        ("   OUTPUT CSV '売上.parquet';", ".parquet のファイルには書けません"),
        ("   OUTPUT CSV 's3://b/売上.csv';", "S3 には書けません"),
        ("   OUTPUT CSV '売上.csv' start=2;", "OUTPUT CSV に「start=」は書けません"),
        ("   OUTPUT CSV '売上.csv' partition=名;", "OUTPUT CSV に「partition=」は書けません"),
        ("   OUTPUT CSV '売上.csv' encoding=utf16;", "encoding= には"),
        ("   OUTPUT CSV '売上.csv' keep=名;\n   OUTPUT CSV '売上.csv' keep=名 encoding=sjis;", "書き方（encoding=・delimiter= など）が違います"),
        ("   OUTPUT CSV '売上.csv' keep=ない;", "変数「ない」がありません"),
        ("   GROUPBY CSV '売上.csv' key=名 sum=番号;", "OUTPUT だけです"),
        ("   LOOKUP CSV '売上.csv' key=名;\n   OUTPUT work.a;", "OUTPUT だけです"),
    ] {
        let e = run_src(step(outputs)).await.unwrap_err();
        assert!(e.contains(message), "{outputs}: {e}");
    }
    assert_eq!(read("売上.csv"), "\u{feff}商品;空\r\n品1;\r\n品2;-\r\n", "誤りのときは、前のファイルのまま");
}
