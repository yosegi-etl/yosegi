//! データセット（Parquet と、CSV のライブラリの CSV）の中身を見る（エディタの「結果」と、データセットのタブ）。条件に合う行を、全体から探して先頭だけ返す。
//! 条件の書き方と NULL の扱いは where= と同じ（リファレンス 1.11）。使えるのはそのデータセットの列。
//!
//! Parquet で条件があるときは、2回に分けて読む。1回目は条件に使う列だけを全部の行について読み（Row Group ごとに並列）、
//! 合った行の番号を集める。2回目は、返す行だけを全部の列について読む

#[cfg(test)]
use std::fs::File;

use crate::append::Readable;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use datafusion::arrow::array::{RecordBatch, UInt32Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::parquet::arrow::arrow_reader::{ParquetRecordBatchReaderBuilder, RowSelection};
use datafusion::parquet::arrow::ProjectionMask;
use datafusion::prelude::SessionContext;
use futures::StreamExt;

use crate::compile::expr_vars;
use crate::expr::{compile_expr, is_condition, truthy, CExpr};
use crate::value::{ColumnReader, Kind, Value};

/// 長い式でも足りる、スレッドの作業領域の大きさ（CLI と同じ）
const STACK_SIZE: usize = 256 << 20;

/// 条件の式だけの文字列をコンパイルする。allowed は、名前が見つからないときの「何が使えるか」の説明
pub(crate) fn compile_condition(src: &str, lookup: &dyn Fn(&str) -> Option<(usize, Kind)>, allowed: &str, today: i32) -> Result<CExpr, String> {
    let mut e = crate::parser::parse_condition(src).map_err(|e| e.message)?;
    crate::parser::replace_today_expr(&mut e, today);
    let (cond, kind) = compile_expr(&e, lookup).map_err(|e| e.message().replace("（入力列・keep=・この文より前の代入で作られた変数が使えます）", allowed))?;
    if !is_condition(&kind) {
        return Err(format!("条件に{}は使えません（比較の結果・真偽値・数値のみ）", kind.label()));
    }
    Ok(cond)
}

/// データセットの中身
pub struct View {
    pub schema: SchemaRef,
    /// 返す行（limit 行まで。ファイルの順）
    pub rows: Vec<RecordBatch>,
    /// rows の行の、データセットの中での番号（0 から）
    pub index: Vec<u64>,
    /// 条件に合った行の数（条件が無ければ total と同じ）
    pub matched: u64,
    /// データセットの行の数
    pub total: u64,
    /// 最後まで読んだか。false なら先頭だけを読んでやめていて、matched と total は読んだ所までの数（CSV を条件なしで見たとき）
    pub complete: bool,
}

fn open(path: &Path) -> Result<ParquetRecordBatchReaderBuilder<Readable>, String> {
    // 足している途中の印が残っているファイルは、足す前の部分だけを見せる（src/append.rs）
    let file = Readable::open(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => format!("データセットのファイルが見つかりません（後の実行で消えたか、移されました）: {}", path.display()),
        _ => format!("「{}」を開けません: {e}", path.display()),
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| format!("「{}」を読めません: {e}", path.display()))?;
    Ok(builder.with_batch_size(8192))
}

/// Parquet の先頭 limit 行。condition があれば、全体から探した、条件に合う行の先頭 limit 行。
/// cancel が true になったら、途中でやめる（エラーを返す）
pub fn view_parquet(path: &Path, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let builder = open(path)?;
    let schema = builder.schema().clone();
    let total = builder.metadata().file_metadata().num_rows() as u64;
    let (index, matched) = match condition {
        None => ((0..total.min(limit as u64)).collect(), total),
        Some(c) => find(path, c, limit, cancel)?,
    };
    // 返す行だけを読む
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    for &i in &index {
        let i = i as usize;
        match ranges.last_mut() {
            Some(r) if r.end == i => r.end += 1,
            _ => ranges.push(i..i + 1),
        }
    }
    let rows = if index.is_empty() {
        Vec::new()
    } else {
        let selection = RowSelection::from_consecutive_ranges(ranges.into_iter(), total as usize);
        let reader = builder.with_row_selection(selection).build().map_err(|e| e.to_string())?;
        reader.collect::<Result<_, _>>().map_err(|e| e.to_string())?
    };
    Ok(View { schema, rows, index, matched, total, complete: true })
}

/// 条件と、それに使う列
struct Filter {
    /// 条件に使う列の番号（小さい順）
    used: Vec<usize>,
    kinds: Vec<Kind>,
    cond: CExpr,
}

impl Filter {
    fn new(condition: &str, schema: &Schema) -> Result<Self, String> {
        // 書いたとおりの列、無ければ大文字小文字だけ違う列
        let position = |name: &str| {
            let fields = schema.fields();
            fields.iter().position(|f| f.name() == name).or_else(|| fields.iter().position(|f| crate::names::same(f.name(), name)))
        };
        let mut names = Vec::new();
        expr_vars(&crate::parser::parse_condition(condition).map_err(|e| e.message)?, &mut names);
        let mut used: Vec<usize> = names.iter().filter_map(|n| position(n)).collect();
        used.sort();
        used.dedup();
        let kinds: Vec<Kind> = used.iter().map(|&i| Kind::of(schema.field(i).data_type())).collect();
        let lookup = |name: &str| {
            let slot = used.binary_search(&position(name)?).ok()?;
            Some((slot, kinds[slot].clone()))
        };
        let cond = compile_condition(condition, &lookup, "（このデータセットの列が使えます）", crate::exec::local_today())?;
        Ok(Filter { used, kinds, cond })
    }

    /// 合う行（バッチの中での番号）ごとに hit を呼ぶ。batch は、条件に使う列だけのもの
    fn each(&self, batch: &RecordBatch, mut hit: impl FnMut(usize)) -> Result<(), String> {
        let readers = batch.columns().iter().zip(&self.kinds).map(|(a, k)| ColumnReader::new(a, k)).collect::<Result<Vec<_>, _>>().map_err(message)?;
        let mut values: Vec<Value> = Vec::new();
        for row in 0..batch.num_rows() {
            values.clear();
            for r in &readers {
                values.push(r.value(row).map_err(message)?);
            }
            if truthy(&self.cond.eval(&values).map_err(message)?) {
                hit(row);
            }
        }
        Ok(())
    }
}

fn message(e: DataFusionError) -> String {
    e.message().into_owned()
}

const CANCELLED: &str = "途中でやめました";

/// CSV のライブラリの CSV の中身。返すものは view_parquet と同じ。
/// 条件が無ければ、先頭の limit 行を読んだ所でやめる（大きな CSV でもすぐに出す。全部の行の数は数えない）。
/// 条件があれば、合う行を数えるために最後まで読む
pub async fn view_csv(def: &crate::parser::CsvDef, csv: &Path, dataset: &str, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let df = crate::csv::read(&SessionContext::new(), def, csv, dataset, &Default::default()).await.map_err(message)?;
    view_frame(df, condition, limit, cancel).await
}

/// DB のライブラリ（ODBC）の表の中身（リファレンス 14章）。返すものは view_parquet と同じ。
/// 条件が無ければ、先頭の limit 行を受け取った所でやめる。条件があれば、送れる条件は DB に送り、合う行を数えるために最後まで読む
pub async fn view_db(def: &Path, dataset: &str, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let df = crate::db_in::read(&SessionContext::new(), def, dataset, &Default::default()).await.map_err(message)?;
    view_frame(df, condition, limit, cancel).await
}

/// HIVE のライブラリのデータセット（HIVE 形式の Parquet のフォルダ）の中身（リファレンス 11章）。返すものは view_parquet と同じ
pub async fn view_hive(dir: &Path, dataset: &str, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let df = crate::hive::read(&SessionContext::new(), dir, dataset).await.map_err(message)?;
    view_frame(df, condition, limit, cancel).await
}

/// CSV のライブラリ（CSV_W ／ CSV_A）に書いた CSV の中身（実行の「結果」）。書いた文字のまま見せる（どの列も文字列。空の欄は NULL）。
/// 定義は、書いたときに覚えたもの（src/csv_out.rs）を使う
pub async fn view_written_csv(csv: &Path, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let target = crate::csv_out::target(csv).ok_or("この結果の書き方が、もう分かりません。もう一度実行してください")?;
    let df = crate::csv::read(&SessionContext::new(), &crate::csv_out::as_text_def(&target.def), csv, &target.dataset, &Default::default()).await.map_err(message)?;
    view_frame(df, condition, limit, cancel).await
}

/// 実行で書いた結果（OUTPUT の出力先）の中身。Parquet か、CSV のライブラリに書いた CSV（.csv）。
/// どこから呼んでもよい（CSV は、別のスレッドで読む）
pub fn view_output(path: &Path, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    view_version(path, None, condition, limit, cancel)
}

/// view_output と同じ。version があれば、Parquet のその版の時点の姿を見せる（リファレンス 7章。None なら最新）
pub fn view_version(path: &Path, version: Option<u32>, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    if !path.extension().is_some_and(|e| e.eq_ignore_ascii_case("csv")) {
        // 更新分（UPDATE 文で繋いだもの）があるファイルは、重ねた最新の姿を見せる（src/update.rs）
        if version.is_some() || crate::update::list_of(path).is_ok_and(|u| !u.is_empty()) {
            return std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
                        runtime.block_on(async {
                            let df = crate::update::read(&SessionContext::new(), path, version, false).map_err(message)?;
                            view_frame(df, condition, limit, cancel).await
                        })
                    })
                    .join()
                    .unwrap_or_else(|_| Err("データセットを読んでいる途中で止まりました".to_string()))
            });
        }
        return view_parquet(path, condition, limit, cancel);
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
                runtime.block_on(view_written_csv(path, condition, limit, cancel))
            })
            .join()
            .unwrap_or_else(|_| Err("CSV を読んでいる途中で止まりました".to_string()))
    })
}

async fn view_frame(df: datafusion::dataframe::DataFrame, condition: Option<&str>, limit: usize, cancel: &AtomicBool) -> Result<View, String> {
    let schema: SchemaRef = std::sync::Arc::new(df.schema().as_arrow().clone());
    let filter = condition.map(|c| Filter::new(c, &schema)).transpose()?;
    let (mut stream, _) = crate::exec::ordered_stream(df, 1).await.map_err(message)?;
    let mut view = View { schema, rows: Vec::new(), index: Vec::new(), matched: 0, total: 0, complete: true };
    while let Some(batch) = stream.next().await {
        if cancel.load(Ordering::Relaxed) {
            return Err(CANCELLED.into());
        }
        let batch = batch.map_err(message)?;
        if filter.is_none() && view.index.len() >= limit && batch.num_rows() > 0 {
            // 出す分はそろっていて、まだ続きがある
            view.complete = false;
            break;
        }
        let mut hits: Vec<u32> = Vec::new();
        let room = limit - view.index.len();
        match &filter {
            None => {
                view.matched += batch.num_rows() as u64;
                hits.extend(0..batch.num_rows().min(room) as u32);
            }
            Some(f) => f.each(&batch.project(&f.used).map_err(|e| e.to_string())?, |row| {
                view.matched += 1;
                if hits.len() < room {
                    hits.push(row as u32);
                }
            })?,
        }
        if !hits.is_empty() {
            view.index.extend(hits.iter().map(|&i| view.total + i as u64));
            view.rows.push(take_record_batch(&batch, &UInt32Array::from(hits)).map_err(|e| e.to_string())?);
        }
        view.total += batch.num_rows() as u64;
    }
    Ok(view)
}

/// 条件に合う行の番号（先頭 limit 個）と、合う行の数
fn find(path: &Path, condition: &str, limit: usize, cancel: &AtomicBool) -> Result<(Vec<u64>, u64), String> {
    let builder = open(path)?;
    let filter = Filter::new(condition, builder.schema())?;

    let groups: Vec<u64> = builder.metadata().row_groups().iter().map(|g| g.num_rows() as u64).collect();
    drop(builder);
    // Row Group ごとの、合った行の番号（Row Group の中での番号。先頭 limit 個）と数
    let found: Vec<Mutex<Result<(Vec<u64>, u64), String>>> = groups.iter().map(|_| Mutex::new(Ok((Vec::new(), 0)))).collect();
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let work = || loop {
        let g = next.fetch_add(1, Ordering::Relaxed);
        if g >= groups.len() || failed.load(Ordering::Relaxed) || cancel.load(Ordering::Relaxed) {
            return;
        }
        let r = find_in_group(path, g, &filter, limit, cancel);
        if r.is_err() {
            failed.store(true, Ordering::Relaxed);
        }
        *found[g].lock().expect("探した結果") = r;
    };
    let threads = crate::exec::default_threads().min(groups.len()).max(1);
    std::thread::scope(|s| {
        (0..threads).try_for_each(|_| std::thread::Builder::new().stack_size(STACK_SIZE).spawn_scoped(s, work).map(|_| ()))
    })
    .map_err(|e| format!("探すスレッドを作れません: {e}"))?;
    if cancel.load(Ordering::Relaxed) {
        return Err(CANCELLED.into());
    }

    let (mut index, mut matched, mut start) = (Vec::new(), 0, 0);
    for (rows, r) in groups.iter().zip(found) {
        let (hits, n) = r.into_inner().expect("探した結果")?;
        index.extend(hits.into_iter().take(limit - index.len()).map(|i| start + i));
        matched += n;
        start += rows;
    }
    Ok((index, matched))
}

fn find_in_group(path: &Path, group: usize, filter: &Filter, limit: usize, cancel: &AtomicBool) -> Result<(Vec<u64>, u64), String> {
    let builder = open(path)?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), filter.used.iter().copied());
    let reader = builder.with_projection(mask).with_row_groups(vec![group]).build().map_err(|e| e.to_string())?;
    let (mut hits, mut matched, mut start) = (Vec::new(), 0, 0);
    for batch in reader {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let batch = batch.map_err(|e| e.to_string())?;
        filter.each(&batch, |row| {
            matched += 1;
            if hits.len() < limit {
                hits.push(start + row as u64);
            }
        })?;
        start += batch.num_rows() as u64;
    }
    Ok((hits, matched))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, AsArray, Date32Array, Float64Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    fn file(name: &str, batch: &RecordBatch, group: usize) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("etl_view_{name}_{}.parquet", std::process::id()));
        let props = WriterProperties::builder().set_max_row_group_row_count(Some(group)).build();
        let mut w = ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
        path
    }

    #[test]
    fn 中身を条件で絞る() {
        let batch = RecordBatch::try_from_iter([
            ("Id", Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef),
            ("名前", Arc::new(StringArray::from(vec![Some("山田"), None, Some("鈴木"), Some("山本")]))),
            ("率", Arc::new(Float64Array::from(vec![Some(0.1), Some(0.5), None, Some(0.9)]))),
            ("日", Arc::new(Date32Array::from(vec![20758, 20759, 20760, 20761]))),
        ])
        .unwrap();
        let path = file("a", &batch, 3);
        let go = AtomicBool::new(false);
        let hits = |c: &str| view_parquet(&path, Some(c), 10, &go).map(|v| (v.index, v.matched, v.rows.iter().map(|b| b.num_rows()).sum::<usize>()));
        assert_eq!(hits("id >= 2 and 率 is not null"), Ok((vec![1, 3], 2, 2)));
        // NULL との比較は偽
        assert_eq!(hits("名前 ^= '山田'"), Ok((vec![2, 3], 2, 2)));
        assert_eq!(hits("率 < 0.5 or 名前 is null"), Ok((vec![0, 1], 2, 2)));
        assert_eq!(hits("日 = '2026-11-02'd"), Ok((vec![1], 1, 1)));
        assert_eq!(hits("id > 100"), Ok((vec![], 0, 0)));
        // 列を使わない条件
        assert_eq!(hits("1"), Ok((vec![0, 1, 2, 3], 4, 4)));
        assert!(hits("無い列 = 1").unwrap_err().contains("このデータセットの列が使えます"));
        assert!(hits("名前").unwrap_err().contains("条件に文字列は使えません"));
        assert!(hits("id >").is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(hits("1").unwrap_err().contains("見つかりません"));
    }

    #[test]
    fn 先頭だけを返し_数は全体で数える() {
        let batch = RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from_iter_values(0..50_000)) as ArrayRef)]).unwrap();
        let path = file("b", &batch, 7_000);
        let go = AtomicBool::new(false);
        let first = |v: &View| v.rows.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect::<Vec<_>>();
        let v = view_parquet(&path, None, 100, &go).unwrap();
        assert_eq!((first(&v), v.matched, v.total), ((0..100).collect(), 50_000, 50_000));
        // Row Group をまたいでも、ファイルの順の先頭
        let v = view_parquet(&path, Some("mod(n, 100) = 7 and n > 6500"), 10, &go).unwrap();
        assert_eq!(first(&v), (0..10).map(|i| 6507 + i * 100).collect::<Vec<_>>());
        assert_eq!((v.index[0], v.index.len(), v.matched, v.total), (6507, 10, 435, 50_000));
        assert!(view_parquet(&path, Some("n = 1"), 10, &AtomicBool::new(true)).is_err_and(|e| e.contains("やめました")));
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test]
    async fn csv_の中身() {
        let dir = std::env::temp_dir().join(format!("etl_view_csv_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (def, csv) = (crate::parser::CsvDef::text(), dir.join("得意先_東.csv"));
        std::fs::write(&csv, (1..=20_000).fold("コード,名前\n".to_string(), |s, i| s + &format!("{i},{}\n", if i % 2 == 0 { "偶" } else { "奇" }))).unwrap();
        let go = AtomicBool::new(false);
        let v = view_csv(&def, &csv, "m.得意先_東", None, 100, &go).await.unwrap();
        // 条件が無ければ、先頭を読んだ所でやめる（全部の行は数えない）
        assert_eq!((v.index.len(), v.index[99], v.complete), (100, 99, false));
        assert!(v.total >= 100 && v.total < 20_000, "{}", v.total);
        let v = view_csv(&def, &csv, "m.得意先_東", None, 30_000, &go).await.unwrap();
        assert_eq!((v.index.len(), v.matched, v.total, v.complete), (20_000, 20_000, 20_000, true));
        let v = view_csv(&def, &csv, "m.得意先_東", Some("名前 = '偶' and int(コード) > 15000"), 100, &go).await.unwrap();
        assert_eq!((v.index.len(), v.index[0], v.index[99], v.matched, v.total), (100, 15_001, 15_199, 2_500, 20_000));
        assert!(v.complete);
        assert_eq!(v.rows.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
        assert!(view_csv(&def, &csv, "m.得意先_東", Some("無い = 1"), 100, &go).await.is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
