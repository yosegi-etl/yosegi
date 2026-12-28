//! where= の差分テスト（リファレンス 1.11）。
//!
//! NULL・-0.0・Float32・Int32・日本語を含むランダムなデータに、ランダムに作った条件式を当てて、
//! - DataFusion に渡す部分＋エンジン内で評価する残り（実際の実行と同じ分け方）
//! - 条件全体をエンジン内で評価（SQL 方式の NULL の基準）
//! で残る行が完全に一致することを確認する。

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::Schema;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::*;
use etl_engine::compile::compile_where;
use etl_engine::expr::truthy;
use etl_engine::library::WorkDir;
use etl_engine::parser::{parse, Expr};
use etl_engine::pushdown::split_where;
use etl_engine::value::{ColumnReader, Kind, Value};

/// 再現できる簡単な乱数（線形合同法）
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
    /// 約 1/5 の確率で NULL
    fn maybe<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        if self.below(5) == 0 { None } else { Some(*self.pick(items)) }
    }
}

const ROWS: usize = 300;

fn make_batch(rng: &mut Rng) -> RecordBatch {
    let ints = [-3i64, -2, -1, 0, 1, 2, 3];
    let i: Int64Array = (0..ROWS).map(|_| rng.maybe(&ints)).collect();
    let j: Int32Array = (0..ROWS).map(|_| rng.maybe(&[-2i32, 0, 1, 2])).collect();
    let f: Float64Array = (0..ROWS).map(|_| rng.maybe(&[-1.5f64, -0.0, 0.0, 0.1, 0.5, 2.0])).collect();
    let g: Float32Array = (0..ROWS).map(|_| rng.maybe(&[-0.0f32, 0.0, 0.1, 2.5])).collect();
    let s: StringArray = (0..ROWS).map(|_| rng.maybe(&["", "a", "b", "B", "あ", "x"])).collect();
    let b: BooleanArray = (0..ROWS).map(|_| rng.maybe(&[true, false])).collect();
    let id: Int64Array = (0..ROWS as i64).map(Some).collect();
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(id)),
        ("i", Arc::new(i)),
        ("j", Arc::new(j)),
        ("f", Arc::new(f)),
        ("g", Arc::new(g)),
        ("s", Arc::new(s)),
        ("b", Arc::new(b)),
    ];
    RecordBatch::try_from_iter(cols).unwrap()
}

/// 数値の式（型の合う式だけを作る）
fn num(rng: &mut Rng, depth: usize) -> String {
    let choice = rng.below(if depth == 0 { 4 } else { 5 });
    match choice {
        0 => rng.pick(&["i", "j"]).to_string(),
        1 => rng.pick(&["f", "g"]).to_string(),
        2 => rng.pick(&["0", "1", "2", "-1", "-3"]).to_string(),
        3 => rng.pick(&["0.0", "-0.0", "0.1", "0.5", "-1.5", "2.5"]).to_string(),
        _ => {
            let op = rng.pick(&["+", "-", "*", "/"]);
            format!("({} {op} {})", num(rng, depth - 1), num(rng, depth - 1))
        }
    }
}

fn str_term(rng: &mut Rng) -> String {
    if rng.below(2) == 0 {
        "s".to_string()
    } else {
        rng.pick(&["''", "'a'", "'b'", "'B'", "'あ'", "'x'"]).to_string()
    }
}

/// 条件式
fn cond(rng: &mut Rng, depth: usize) -> String {
    let op = *rng.pick(&["=", "^=", "<", "<=", ">", ">="]);
    let choice = rng.below(if depth == 0 { 5 } else { 8 });
    match choice {
        0 | 1 => format!("{} {op} {}", num(rng, 1), num(rng, 1)),
        2 => format!("{} {op} {}", str_term(rng), str_term(rng)),
        3 => rng.pick(&["b", "not b", "b = b", "i", "f", "g", "i is null", "s is not null", "f is null", "(i + 1) is null", "not g is null",
            "i in (1, 2)", "i not in (0 -1)", "j in (1, 2)", "i in (1.0, 2)", "(i + 1) in (0, 1)",
            "s in ('a', 'あ')", "s not in ('' 'B')", "f in (0, 0.5)", "f not in (-1.5)", "g not in (0.1, 2.5)"]).to_string(),
        4 => format!("{} {op} {}", rng.pick(&["i", "j", "f", "g"]), rng.pick(&["i", "j", "f", "g"])),
        5 => format!("not ({})", cond(rng, depth - 1)),
        6 => format!("({}) and ({})", cond(rng, depth - 1), cond(rng, depth - 1)),
        _ => format!("({}) or ({})", cond(rng, depth - 1), cond(rng, depth - 1)),
    }
}

/// DataFrame の全行を Value の行にする
async fn rows_of(df: DataFrame) -> (Vec<String>, Vec<Kind>, Vec<Vec<Value>>) {
    let schema = df.schema().as_arrow().clone();
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let kinds: Vec<Kind> = schema.fields().iter().map(|f| Kind::of(f.data_type())).collect();
    let mut rows = Vec::new();
    for batch in df.collect().await.unwrap() {
        let readers: Vec<ColumnReader> =
            batch.columns().iter().zip(&kinds).map(|(a, k)| ColumnReader::new(a, k).unwrap()).collect();
        for r in 0..batch.num_rows() {
            rows.push(readers.iter().map(|c| c.value(r).unwrap()).collect());
        }
    }
    (names, kinds, rows)
}

/// 条件をエンジン内で評価して、残る行の id を集める
fn engine_ids(w: Option<&Expr>, names: &[String], kinds: &[Kind], rows: &[Vec<Value>]) -> BTreeSet<i64> {
    let cond = w.map(|w| compile_where(w, names, kinds, "テスト").unwrap());
    rows.iter()
        .filter(|row| cond.as_ref().is_none_or(|c| truthy(&c.eval(row).unwrap())))
        .map(|row| match row[0] {
            Value::Int(id) => id,
            ref other => panic!("id が整数でない: {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn where_の変形は_sql_方式の結果と一致する() {
    let mut rng = Rng(20261218);
    let tmp = WorkDir::create(None).unwrap();
    let path = format!("{}/t.parquet", tmp.path().to_str().unwrap().replace('\\', "/"));
    let ctx = SessionContext::new();
    ctx.read_batch(make_batch(&mut rng))
        .unwrap()
        .write_parquet(&path, DataFrameWriteOptions::new().with_single_file_output(true), None)
        .await
        .unwrap();

    let df = ctx.read_parquet(&path, ParquetReadOptions::default()).await.unwrap();
    let schema: Schema = df.schema().as_arrow().clone();
    let (names, kinds, all_rows) = rows_of(df.clone()).await;

    let (mut fully, mut partly, mut none) = (0, 0, 0);
    for n in 0..600 {
        let src = cond(&mut rng, 2);
        let program = parse(&format!("STREAM t where=({src}); RUN;"))
            .unwrap_or_else(|e| panic!("{n}: 構文エラー {e}: {src}"));
        let w = program.stream.where_.as_ref().unwrap();

        // 基準: 全部エンジン内で評価
        let expected = engine_ids(Some(w), &names, &kinds, &all_rows);

        // 実際の分け方: DataFusion で絞り込み → 残りをエンジン内で評価
        let split = split_where(w, &schema);
        match (&split.pushed, &split.residual) {
            (Some(_), None) => fully += 1,
            (Some(_), Some(_)) => partly += 1,
            _ => none += 1,
        }
        let filtered = match &split.pushed {
            Some(e) => df.clone().filter(e.clone()).unwrap(),
            None => df.clone(),
        };
        let (_, _, rows) = rows_of(filtered).await;
        let actual = engine_ids(split.residual.as_ref(), &names, &kinds, &rows);

        assert_eq!(
            actual,
            expected,
            "{n}: 結果が違います\n条件: {src}\nDataFusion に渡した条件: {}\n残り: {:?}",
            split.pushed.as_ref().map_or("なし".to_string(), |e| e.to_string()),
            split.residual
        );
    }
    println!("全部渡せた: {fully} 件、一部: {partly} 件、渡せなかった: {none} 件");
    // 変形がちゃんと使われていること（全部エンジン内に逃げていないこと）
    assert!(fully > 100, "全部渡せた件数が少なすぎます: {fully}");
}
