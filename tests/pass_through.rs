//! 通すだけの列の差分テスト（spec §4 の「結果が変わらない内側の工夫」）。
//!
//! 読んだまま書き出す列は、値に直さずに Arrow の列のまま写す（RunOptions::pass_through。既定）。
//! いろいろな型と NULL を含むデータにいろいろなスクリプトを当てて、
//! - 写す道（既定）
//! - 全部の列を値に直して運ぶ道（pass_through: false）
//! で、書き出したファイル（列の名前・型・行の中身・順番）と画面の行が完全に一致することを確認する。

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use etl_engine::exec::{run, RunOptions};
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

/// いろいろな型の列（NULL・空文字・長い文字列・狭い整数・単精度の実数・日付・日時・Decimal）
fn columns(from: i64, to: i64, n_type: &str) -> String {
    format!(
        "SELECT value AS id,
            CAST(value % 100 AS {n_type}) AS n,
            value % 7 AS k,
            CASE WHEN value % 11 = 0 THEN NULL ELSE CAST(value AS FLOAT) / 3 END AS f4,
            CAST(value AS DOUBLE) / 7 AS f8,
            CASE WHEN value % 13 = 0 THEN NULL WHEN value % 5 = 0 THEN '' WHEN value % 3 = 0 THEN repeat('長い文字列', 6) || CAST(value AS VARCHAR) ELSE 'あ' || CAST(value % 50 AS VARCHAR) END AS s,
            CASE WHEN value % 17 = 0 THEN NULL ELSE value % 2 = 0 END AS b,
            CAST(to_timestamp_seconds(value * 86400) AS DATE) AS d,
            to_timestamp_nanos(value * 1000001) AS t_ns,
            to_timestamp_millis(value * 1001) AS t_ms,
            CAST(value AS DECIMAL(12, 2)) / 4 AS dec
         FROM generate_series({from}, {to})"
    )
}

/// 1つのデータセット（または画面の行）を1つのバッチにまとめる
fn one(batches: &[RecordBatch]) -> Option<RecordBatch> {
    batches.first().map(|b| concat_batches(&b.schema(), batches).unwrap())
}

#[tokio::test]
async fn 通すだけの列を写しても_結果は変わらない() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    // 1000 行ごとの Row Group で書く
    let config = SessionConfig::new().set_usize("datafusion.execution.parquet.max_row_group_size", 1000);
    let ctx = SessionContext::new_with_config(config);
    write(&ctx, &columns(1, 20000, "INT"), &format!("{dir}/in.parquet")).await;
    // 型の幅が違うデータセットの並び（n が 32ビットと 64ビット）
    write(&ctx, &columns(1, 3000, "INT"), &format!("{dir}/r1.parquet")).await;
    write(&ctx, &columns(3001, 6000, "BIGINT"), &format!("{dir}/r2.parquet")).await;
    write(&ctx, "SELECT value AS k, 'マスタ' || CAST(value AS VARCHAR) AS s, value * 10 AS 点 FROM generate_series(0, 4)", &format!("{dir}/m.parquet")).await;

    // (スクリプトの本体, 書き出すデータセット, 順番が決まっているか)。{o} は出力の名前の頭に付ける文字に置き換える
    let cases: &[(&str, &[&str], bool)] = &[
        ("STREAM t.in;\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        ("STREAM t.in keep=(s id f4);\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        // 少しだけ書く（バッチごとの小さなかけらをつなぐ）・全然書かないバッチがある
        ("STREAM t.in;\n  IF n > 97 THEN OUTPUT t.{o}a;\n  IF id > 19990 THEN OUTPUT t.{o}b;\nRUN;", &["a", "b"], true),
        // 入力の列を書き換える・新しい変数を足す・列を選ぶ
        ("STREAM t.in;\n  IF n > 50 THEN s = s || '!';\n  n2 = n * 2;\n  f8 = f8 + 1;\n  OUTPUT t.{o}a;\n  OUTPUT t.{o}b keep=(n2 d id b);\n  OUTPUT t.{o}c drop=(s f8);\nRUN;", &["a", "b", "c"], true),
        // 同じ行を何回も書く
        ("STREAM t.in where=(id <= 3000);\n  FOREACH i in (1 .. k);\n    OUTPUT t.{o}a;\n  END;\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        // where=（読む段階で絞り込む部分と、残り）
        ("STREAM t.in where=(n > 10 and f8 * 2 > 100);\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        ("STREAM t.in keep=(id s) where=(f4 * 2 > 100);\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        // LOOKUP が入力の列を上書きする・LOOKUP の列を足す
        ("STREAM t.in;\n  LOOKUP t.m keep=(s 点) key=k in=有;\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        ("STREAM t.in;\n  LOOKUP t.m keep=点 key=k;\n  IF 点 > 20 THEN OUTPUT t.{o}a;\nRUN;", &["a"], true),
        // RECALL・GROUPBY と一緒に
        ("STREAM t.in;\n  RECALL key=k keep=(件数 前のs);\n  件数 ++;\n  OUTPUT t.{o}a;\n  前のs = s;\n  GROUPBY t.{o}g key=b sum=(n 件数) max=id;\nRUN;", &["a"], true),
        // 型の幅が違うデータセットの並び
        ("STREAM t.r: filename=元;\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
        // 並列（順番は決まらないので、並べてから比べる）
        ("STREAM t.in parallel=rowgroup;\n  IF n > 30 THEN OUTPUT t.{o}a;\nRUN;", &["a"], false),
        // 書き出さない出力先と一緒に
        ("STREAM t.in where=(id <= 500);\n  n2 = n + 1;\n  OUTPUT _NULL_ keep=(s n2 dec);\n  OUTPUT t.{o}a;\nRUN;", &["a"], true),
    ];

    for (n, (body, outputs, ordered)) in cases.iter().enumerate() {
        for (prefix, pass_through) in [("p", true), ("v", false)] {
            let o = format!("{prefix}{n}");
            let src = format!("LIB_W t '{dir}';\n{}", body.replace("{o}", &o));
            let opts = RunOptions { pass_through, threads: 4, ..RunOptions::default() };
            run(&parse(&src).unwrap(), &opts).await.unwrap_or_else(|e| panic!("{n}: {e}\n{src}"));
        }
        for name in outputs.iter() {
            let mut files = Vec::new();
            for prefix in ["p", "v"] {
                let df = ctx.read_parquet(format!("{dir}/{prefix}{n}{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
                let df = if *ordered { df } else { df.sort(vec![col("id").sort(true, true)]).unwrap() };
                let batch = one(&df.collect().await.unwrap()).unwrap_or_else(|| panic!("{n}: {name} が空です\n{body}"));
                files.push(batch);
            }
            assert!(files[0].num_rows() > 0, "{n}: {name} が 0 行です\n{body}");
            assert_eq!(files[0], files[1], "{n}: {name} の中身が違います\n{body}");
        }
    }
}
