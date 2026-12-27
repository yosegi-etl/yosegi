//! 性能確認用の大きなサンプルデータを作る（data/big/ に出力）。
//!
//! 実行: cargo run --release --example make_big -- [明細の行数] [顧客数]
//!   既定: 明細 10,000,000 行、顧客 1,000,000 人
//!
//! - data/big/売上明細.parquet: 明細ID, 顧客ID, 年月, 加盟店番号, 売上
//!   顧客ID は顧客数の 1.2 倍の範囲に散らばるので、約 83% が顧客マスタにヒットする
//! - data/big/顧客マスタ.parquet: 顧客ID, 顧客名, 住所, 更新日時
//!   顧客の 2 割は更新日時の違う 2 件目を持つ（sort= の比較が働く）。更新日時の一部は NULL

use std::time::Instant;

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::error::Result;
use datafusion::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let rows: u64 = args.next().map_or(10_000_000, |s| s.parse().expect("明細の行数は整数で指定してください"));
    let customers: u64 = args.next().map_or(1_000_000, |s| s.parse().expect("顧客数は整数で指定してください"));
    let id_range = customers * 6 / 5;

    std::fs::create_dir_all("data/big")?;
    let config = SessionConfig::new().set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    let ctx = SessionContext::new_with_config(config);

    let started = Instant::now();
    let detail = format!(
        r#"
        SELECT
            value AS "明細ID",
            'C' || lpad(CAST((value * 2654435761) % {id_range} AS VARCHAR), 8, '0') AS "顧客ID",
            '2026-' || lpad(CAST(value % 12 + 1 AS VARCHAR), 2, '0') AS "年月",
            (value * 7) % 500 AS "加盟店番号",
            (value * 37) % 10000 + 100 AS "売上"
        FROM range(0, {rows})
        "#
    );
    write(&ctx, &detail, "data/big/売上明細.parquet").await?;
    println!("作成しました: data/big/売上明細.parquet（{rows} 行、{:.1}秒）", started.elapsed().as_secs_f64());

    let started = Instant::now();
    let master = format!(
        r#"
        SELECT
            'C' || lpad(CAST(value AS VARCHAR), 8, '0') AS "顧客ID",
            '顧客' || CAST(value AS VARCHAR) AS "顧客名",
            '都道府県' || CAST(value % 47 AS VARCHAR) || '市区町村' || CAST(value % 1000 AS VARCHAR) AS "住所",
            CASE WHEN value % 50 = 0 THEN NULL
                 ELSE to_timestamp_seconds(1735689600 + (value % 700) * 86400) END AS "更新日時"
        FROM range(0, {customers})
        UNION ALL
        SELECT
            'C' || lpad(CAST(value AS VARCHAR), 8, '0'),
            '顧客' || CAST(value AS VARCHAR) || '（新）',
            '移転先' || CAST(value % 47 AS VARCHAR),
            to_timestamp_seconds(1735689600 + (value % 700 + 30) * 86400)
        FROM range(0, {customers})
        WHERE value % 5 = 0
        "#
    );
    write(&ctx, &master, "data/big/顧客マスタ.parquet").await?;
    println!(
        "作成しました: data/big/顧客マスタ.parquet（{} 行、{:.1}秒）",
        customers + customers.div_ceil(5),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn write(ctx: &SessionContext, sql: &str, path: &str) -> Result<()> {
    ctx.sql(sql)
        .await?
        .write_parquet(path, DataFrameWriteOptions::new().with_single_file_output(true), None)
        .await?;
    Ok(())
}
