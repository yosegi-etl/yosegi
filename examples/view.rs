//! Parquet ファイルを読み込んで、列の定義（スキーマ）と中身を表示する。
//!
//! 実行: cargo run --example view -- [Parquetファイルのパス] [オプション]
//!   --var 列1,列2,...    表示する列を絞る（keep= 相当）
//!   --where 条件         行を絞る（where= 相当、SQL の条件式で書く）
//!   --explain            実行計画を表示する（読み込み列・条件の押し込み状況の確認用）
//! パスを省略すると data/売上明細.parquet を読む。

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;

/// コマンドライン引数の内容
struct Args {
    path: String,
    var: Option<Vec<String>>,
    where_cond: Option<String>,
    explain: bool,
}

fn parse_args() -> Result<Args> {
    let mut args = Args {
        path: "data/売上明細.parquet".to_string(),
        var: None,
        where_cond: None,
        explain: false,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--var" => {
                let value = iter.next().ok_or_else(|| {
                    DataFusionError::Plan("--var の後に列名を指定してください".into())
                })?;
                args.var = Some(value.split(',').map(|s| s.trim().to_string()).collect());
            }
            "--where" => {
                let value = iter.next().ok_or_else(|| {
                    DataFusionError::Plan("--where の後に条件を指定してください".into())
                })?;
                args.where_cond = Some(value);
            }
            "--explain" => args.explain = true,
            _ => args.path = arg,
        }
    }
    Ok(args)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;

    // 列名の大文字小文字を変換しない（"顧客ID" が "顧客id" にならないようにする）
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
    let ctx = SessionContext::new_with_config(config);

    let mut df = ctx
        .read_parquet(&args.path, ParquetReadOptions::default())
        .await?;

    // where を先に適用する（var に含まれない列も条件に使えるようにするため）
    if let Some(cond) = &args.where_cond {
        let expr = df.parse_sql_expr(cond)?;
        df = df.filter(expr)?;
    }
    if let Some(cols) = &args.var {
        let cols: Vec<&str> = cols.iter().map(|s| s.as_str()).collect();
        df = df.select_columns(&cols)?;
    }

    println!("ファイル: {}", args.path);
    println!("\n[列の定義]");
    for field in df.schema().fields() {
        println!("  {}: {}", field.name(), field.data_type());
    }

    if args.explain {
        println!("\n[実行計画]");
        df.clone().explain(false, false)?.show().await?;
    }

    println!("\n[データ]");
    df.show().await?;

    Ok(())
}
