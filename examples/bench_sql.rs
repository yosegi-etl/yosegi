//! 比較用: scripts/bench/*.ysg と同じ処理を DataFusion の SQL で実行し、時間を測る。
//!
//! 実行: cargo run --release --example bench_sql -- [スレッド数]
//!   スレッド数を省略すると CPU のコア数（DataFusion の既定）。1 を指定すると 1 スレッドで実行する。
//!
//! 出力は OS の一時フォルダに書き、終わったら削除する。

use std::time::Instant;

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::error::Result;
use datafusion::prelude::*;
use etl_engine::library::WorkDir;

const SCENARIOS: [(&str, &str); 3] = [
    ("B1 素通し", r#"SELECT * FROM "売上明細""#),
    ("B2 where=", r#"SELECT * FROM "売上明細" WHERE "加盟店番号" = 7"#),
    (
        "B3 LOOKUP",
        // LOOKUP ... sort=desc 更新日時 と同じ: キーごとに更新日時が新しい1件（NULL は最後）を選んで左結合
        r#"
        WITH m AS (
            SELECT "顧客ID", "顧客名", "住所",
                   ROW_NUMBER() OVER (PARTITION BY "顧客ID" ORDER BY "更新日時" DESC NULLS LAST) AS rn
            FROM "顧客マスタ"
        )
        SELECT d.*,
               CASE WHEN m."顧客ID" IS NULL THEN '不明' ELSE m."顧客名" END AS "顧客名",
               m."住所",
               d."売上" * 1.1 AS "税込"
        FROM "売上明細" d
        LEFT JOIN m ON d."顧客ID" = m."顧客ID" AND m.rn = 1
        "#,
    ),
];

#[tokio::main]
async fn main() -> Result<()> {
    let threads: Option<usize> = std::env::args().nth(1).map(|s| s.parse().expect("スレッド数は整数で指定してください"));
    let mut config = SessionConfig::new().set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    if let Some(n) = threads {
        config = config.with_target_partitions(n);
    }
    println!("DataFusion SQL（target_partitions = {}）", config.target_partitions());
    let ctx = SessionContext::new_with_config(config);
    ctx.register_parquet("売上明細", "data/big/売上明細.parquet", ParquetReadOptions::default()).await?;
    ctx.register_parquet("顧客マスタ", "data/big/顧客マスタ.parquet", ParquetReadOptions::default()).await?;

    let work = WorkDir::create(None)?;
    for (i, (name, sql)) in SCENARIOS.iter().enumerate() {
        let path = work.path().join(format!("out{i}.parquet"));
        let started = Instant::now();
        ctx.sql(sql)
            .await?
            .write_parquet(path.to_str().unwrap(), DataFrameWriteOptions::new().with_single_file_output(true), None)
            .await?;
        let rows = ctx
            .read_parquet(path.to_str().unwrap(), ParquetReadOptions::default())
            .await?
            .count()
            .await?;
        println!("{name}: {:.3}秒（{rows} 行出力）", started.elapsed().as_secs_f64());
    }
    Ok(())
}
