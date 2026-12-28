//! 行の処理を複数のスレッドに配っても、結果が変わらないことの差分テスト（spec の「速さの調べ直し」の案 C）。
//!
//! parallel= を書かなくても、RECALL が無いステップは、読んだバッチを複数のスレッドに配って処理する
//! （RunOptions::row_parallel。既定）。バッチに読んだ順の番号を付けて、番号順に書き出すので、
//! - 配る道（既定。8 スレッド）
//! - 1本で処理する道（row_parallel: false）
//! で、書き出したファイル（列・行の中身・行の順番）、パンドラの箱（件数と「最初の例」）、最初に出るエラーが
//! 完全に一致することを確認する。GROUPBY の実数の sum= / mean= だけは、足す順番が変わるので、近い値であることを確認する。

use datafusion::arrow::array::{Array, Float64Array, RecordBatch};
use datafusion::arrow::compute::concat_batches;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use etl_engine::exec::{run, RunOptions, RunResult};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse;

async fn write(ctx: &SessionContext, sql: &str, path: &str) {
    ctx.sql(sql)
        .await
        .unwrap()
        .write_parquet(path, DataFrameWriteOptions::new().with_single_file_output(true), None)
        .await
        .unwrap();
}

async fn read(ctx: &SessionContext, path: &str) -> RecordBatch {
    let batches = ctx.read_parquet(path, ParquetReadOptions::default()).await.unwrap().collect().await.unwrap();
    concat_batches(&batches[0].schema(), &batches).unwrap()
}

const ROWS: usize = 100_000;

#[tokio::test(flavor = "multi_thread")]
async fn 行の処理を配っても_結果は変わらない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let config = SessionConfig::new().set_usize("datafusion.execution.parquet.max_row_group_size", 10_000);
    let ctx = SessionContext::new_with_config(config);
    // n は 32ビットの整数（大きな数を掛けて書き戻すと、列の型に入らないエラーになる）。x は NULL のある整数
    let columns = "SELECT value AS id, CAST(value % 100 AS INT) AS n, value % 7 AS k,
        CASE WHEN value % 1000 = 777 THEN NULL ELSE value % 3 END AS x,
        CAST(value AS DOUBLE) / 7 AS f, 'あ' || CAST(value % 50 AS VARCHAR) AS s";
    write(&ctx, &format!("{columns} FROM generate_series(1, {ROWS})"), &format!("{dir}/in.parquet")).await;
    write(&ctx, &format!("{columns} FROM generate_series(1, 30000)"), &format!("{dir}/r1.parquet")).await;
    write(&ctx, &format!("{columns} FROM generate_series(30001, 60000)"), &format!("{dir}/r2.parquet")).await;
    write(&ctx, &format!("{columns} FROM generate_series(1, 60000)"), &format!("{dir}/r.parquet")).await;
    write(&ctx, "SELECT value AS k, value * 10 AS 点 FROM generate_series(0, 4)", &format!("{dir}/m.parquet")).await;

    // (スクリプトの本体, 行ごとの出力, GROUPBY の出力)。{o} は出力の名前の頭に付ける文字に置き換える
    let cases: &[(&str, &[&str], &[&str])] = &[
        ("STREAM t.in;\n  OUTPUT t.{o}a;\nRUN;", &["a"], &[]),
        // 少しだけ書く・2つの出力先・計算した列
        ("STREAM t.in;\n  n2 = n * 2;\n  IF n > 97 THEN OUTPUT t.{o}a;\n  IF k = 3 THEN OUTPUT t.{o}b keep=(id n2 s);\nRUN;", &["a", "b"], &[]),
        // LOOKUP・同じ行を何回も書く
        ("STREAM t.in where=(id <= 40000);\n  LOOKUP t.m keep=点 key=k in=有;\n  FOREACH i in (1 .. x);\n    OUTPUT t.{o}a;\n  END;\nRUN;", &["a"], &[]),
        // where=（読む段階で絞り込む部分と、残り）
        ("STREAM t.in where=(n > 10 and f * 2 > 100);\n  OUTPUT t.{o}a drop=f;\nRUN;", &["a"], &[]),
        // データセットの並び（ファイルをまたいでも順番どおり）
        ("STREAM t.r: filename=元;\n  IF n < 3 THEN OUTPUT t.{o}a;\nRUN;", &["a"], &[]),
        // GROUPBY（整数は同じ。実数は近い値）と行ごとの出力
        ("STREAM t.in;\n  件 = 1;\n  GROUPBY t.{o}g key=k sum=(n 件 f) min=id max=id mean=f;\n  IF n = 0 THEN OUTPUT t.{o}a;\nRUN;", &["a"], &["g"]),
        // 大きな参照データ（案 D-1: 参照データを値に直す作業も配る）。同じキーが何度も出て、最初に読んだ1件を残す
        ("STREAM t.in keep=(n k x);\n  LOOKUP t.r keep=(id f s) key=(n k) in=有;\n  OUTPUT t.{o}a;\nRUN;", &["a"], &[]),
        // 同じキーの行が複数（パンドラの箱の例も同じ）・where=（読む段階の部分と残り）・キーが NULL の行
        ("STREAM t.in keep=(n k x);\n  LOOKUP t.r keep=(id f) key=x where=(n > 5 and f * 2 > 100);\n  OUTPUT t.{o}a;\nRUN;", &["a"], &[]),
        // 内側の FOREACH（参照データの行の順番どおりに回る）
        ("STREAM t.in keep=(n k x) where=(n = 1);\n  FOREACH t.r keep=(id s) key=(n k x) where=(id <= 2000);\n    OUTPUT t.{o}a;\n  END;\nRUN;", &["a"], &[]),
        // 内側の FOREACH を sortkey= の順に回る（同じ値の行もある）
        ("STREAM t.in keep=(n k x) where=(n = 1 and id <= 3000);\n  FOREACH t.r keep=(id s) key=(n k x) sortkey=(s f);\n    OUTPUT t.{o}a;\n  END;\nRUN;", &["a"], &[]),
    ];
    let run_with = |n: usize, body: &'static str, table_key_limit: usize| {
        let dir = dir.clone();
        async move {
            let mut results: Vec<Result<RunResult, String>> = Vec::new();
            for (prefix, row_parallel) in [("p", true), ("s", false)] {
                let src = format!("LIB_W t '{dir}';\n{}", body.replace("{o}", &format!("{prefix}{n}")));
                let opts = RunOptions { row_parallel, threads: 8, table_key_limit, ..RunOptions::default() };
                results.push(run(&parse(&src).unwrap(), &opts).await.map_err(|e| e.to_string()));
            }
            results
        }
    };
    let run_both = |n: usize, body: &'static str| run_with(n, body, etl_engine::group::MAX_TABLE_KEYS);

    for (n, (body, outputs, groups)) in cases.iter().enumerate() {
        let results = run_both(n, body).await;
        let (p, s) = (results[0].as_ref().unwrap_or_else(|e| panic!("{n}: {e}")), results[1].as_ref().unwrap_or_else(|e| panic!("{n}: {e}")));
        assert_eq!(p.pandora.lines(), s.pandora.lines(), "{n}: パンドラの箱が違います\n{body}");
        for name in outputs.iter() {
            let (a, b) = (read(&ctx, &format!("{dir}/p{n}{name}.parquet")).await, read(&ctx, &format!("{dir}/s{n}{name}.parquet")).await);
            assert!(a.num_rows() > 0, "{n}: {name} が 0 行です\n{body}");
            assert_eq!(a, b, "{n}: {name} の中身か順番が違います\n{body}");
        }
        for name in groups.iter() {
            let (a, b) = (read(&ctx, &format!("{dir}/p{n}{name}.parquet")).await, read(&ctx, &format!("{dir}/s{n}{name}.parquet")).await);
            assert_eq!(a.schema(), b.schema());
            for (x, y) in a.columns().iter().zip(b.columns()) {
                match (x.as_any().downcast_ref::<Float64Array>(), y.as_any().downcast_ref::<Float64Array>()) {
                    (Some(x), Some(y)) => {
                        assert_eq!(x.len(), y.len());
                        for (x, y) in x.iter().zip(y.iter()) {
                            let (x, y) = (x.unwrap(), y.unwrap());
                            assert!((x - y).abs() <= x.abs() * 1e-12, "{n}: 実数の集計が離れすぎています: {x} と {y}");
                        }
                    }
                    _ => assert_eq!(x, y, "{n}: {name} の整数の集計・キーの並びが違います\n{body}"),
                }
            }
        }
    }

    // メモリに収まらない参照データ（ディスクの索引）でも同じ
    for (n, body) in [(80, cases[6].0), (81, cases[8].0)] {
        let results = run_with(n, body, 100).await;
        let (p, s) = (results[0].as_ref().unwrap(), results[1].as_ref().unwrap());
        assert!(p.stats.iter().any(|s| s.to_string().contains("ディスク")), "{n}: ディスクの索引になっていません");
        assert_eq!(p.pandora.lines(), s.pandora.lines());
        let (a, b) = (read(&ctx, &format!("{dir}/p{n}a.parquet")).await, read(&ctx, &format!("{dir}/s{n}a.parquet")).await);
        assert!(a.num_rows() > 0);
        assert_eq!(a, b, "{n}: ディスクの索引で、中身か順番が違います");
    }

    // 配ったことは、統計の「スレッド」で分かる
    let results = run_both(90, "STREAM t.in;\n  OUTPUT t.{o}a;\nRUN;").await;
    let threads = |r: &RunResult| r.stats.iter().map(|s| s.to_string()).find(|s| s.starts_with("処理時間")).unwrap();
    assert!(threads(results[0].as_ref().unwrap()).contains("行の処理を 8 スレッドに配りました"), "{}", threads(results[0].as_ref().unwrap()));
    assert!(!threads(results[1].as_ref().unwrap()).contains("配りました"));

    // パンドラの箱: 件数も「最初の例」も、1本で処理したときと同じ（x が NULL の最初の行は id = 777）
    let results = run_both(91, "STREAM t.in;\n  FOREACH i in (1 .. x);\n  END;\n  IF n = 0 THEN OUTPUT t.{o}a;\nRUN;").await;
    let (p, s) = (results[0].as_ref().unwrap().pandora.lines(), results[1].as_ref().unwrap().pandora.lines());
    assert_eq!(p, s);
    assert!(p.len() == 1 && p[0].contains("100 回"), "{p:?}");

    // エラー: 後ろのバッチが先にエラーになっても、ファイルの中で最初の行のエラーを出す（n = 22 の行。id = 22）
    let results = run_both(92, "STREAM t.in;\n  n = n * 100000000;\n  OUTPUT t.{o}a;\nRUN;").await;
    let (p, s) = (results[0].as_ref().err().unwrap(), results[1].as_ref().err().unwrap());
    assert_eq!(p, s);
    assert!(p.contains("列 n の値 2200000000 は"), "{p}");

    // RECALL があるステップは配らない（前の行の値を引き継ぐので、1本で処理する）
    let results = run_both(93, "STREAM t.in;\n  RECALL key=k keep=c;\n  c ++;\n  IF c > 14280 THEN OUTPUT t.{o}a;\nRUN;").await;
    assert!(!threads(results[0].as_ref().unwrap()).contains("配りました"));
    assert_eq!(read(&ctx, &format!("{dir}/p93a.parquet")).await, read(&ctx, &format!("{dir}/s93a.parquet")).await);
}
