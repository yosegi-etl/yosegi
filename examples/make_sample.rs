//! 動作確認用のサンプル Parquet（売上明細・顧客マスタ）を data/ に作成する。
//! 実行: cargo run --example make_sample

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::error::Result;
use datafusion::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let ctx = SessionContext::new();

    let df = ctx
        .sql(
            r#"
            SELECT
                column1 AS "明細ID",
                column2 AS "顧客ID",
                column3 AS "年月",
                column4 AS "加盟店番号",
                column5 AS "売上"
            FROM (VALUES
                (1, 'C001', '2026-10', 101, 1200),
                (2, 'C002', '2026-10', 102,  800),
                (3, 'C001', '2026-11', 101, 1500),
                (4, 'C003', '2026-11', 103, 3000),
                (5, 'C002', '2026-11', 101,  450)
            )
            "#,
        )
        .await?;

    let path = "data/売上明細.parquet";
    df.write_parquet(
        path,
        DataFrameWriteOptions::new().with_single_file_output(true),
        None,
    )
    .await?;

    println!("作成しました: {path}");

    // 顧客マスタ
    // - C003 はわざと入れず、ミスヒットを確認できるようにする
    // - 同じ顧客IDに複数行を入れ、sort=desc 更新日時 の動作を確認できるようにする
    //   C001: 最新（2026-06-01）が2行ある → 同値なので最初に読んだ「港区」が残るはず
    //   C002: NULL の行が先に来る → 値のある行に置き換わり「堺市」が残るはず
    //   C004: 全行 NULL → 最初に読んだ「横浜市」が残るはず
    let master = ctx
        .sql(
            r#"
            SELECT
                column1 AS "顧客ID",
                column2 AS "顧客名",
                column3 AS "住所",
                column4 AS "電話番号",
                CAST(column5 AS TIMESTAMP) AS "更新日時"
            FROM (VALUES
                ('C001', '山田太郎', '東京都千代田区', '03-0000-0001', '2026-01-10 09:00:00'),
                ('C002', '佐藤花子', '大阪府大阪市',   '06-0000-0002', NULL),
                ('C001', '山田太郎', '東京都港区',     '03-0000-0001', '2026-06-01 09:00:00'),
                ('C004', '鈴木一郎', '神奈川県横浜市', '045-000-0004', NULL),
                ('C001', '山田太郎', '東京都新宿区',   '03-0000-0001', '2026-06-01 09:00:00'),
                ('C002', '佐藤花子', '大阪府堺市',     '06-0000-0002', '2026-03-15 12:00:00'),
                ('C001', '山田太郎', '東京都渋谷区',   '03-0000-0001', '2025-12-31 23:59:59'),
                ('C004', '鈴木一郎', '神奈川県川崎市', '045-000-0004', NULL)
            )
            "#,
        )
        .await?;

    let path = "data/顧客マスタ.parquet";
    master
        .write_parquet(
            path,
            DataFrameWriteOptions::new().with_single_file_output(true),
            None,
        )
        .await?;

    println!("作成しました: {path}");

    // 顧客履歴（内側 FOREACH の確認用。読み込み順は日時順になっていない）
    // - C001: 港区(2026-06) → 千代田区(2026-01) → 千代田区(2025-01) の3件
    // - C002: 堺市(2026-03) → 大阪市(2025-05) の2件
    // - C003: 履歴なし（ミスヒット）
    let history = ctx
        .sql(
            r#"
            SELECT
                column1 AS "顧客ID",
                column2 AS "住所",
                CAST(column3 AS TIMESTAMP) AS "更新日時"
            FROM (VALUES
                ('C001', '東京都千代田区', '2026-01-10 09:00:00'),
                ('C002', '大阪府大阪市',   '2025-05-01 09:00:00'),
                ('C001', '東京都港区',     '2026-06-01 09:00:00'),
                ('C001', '東京都千代田区', '2025-01-15 09:00:00'),
                ('C002', '大阪府堺市',     '2026-03-15 12:00:00')
            )
            "#,
        )
        .await?;

    let path = "data/顧客履歴.parquet";
    history
        .write_parquet(
            path,
            DataFrameWriteOptions::new().with_single_file_output(true),
            None,
        )
        .await?;

    println!("作成しました: {path}");
    Ok(())
}
