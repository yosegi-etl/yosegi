//! EXCEL のライブラリ（リファレンス 13章）を通しで確かめるテスト。Excel のファイルは、その場で作る

use datafusion::prelude::*;
use etl_engine::exec::{run_script, RunOptions, StepEvent};
use etl_engine::library::WorkDir;
use etl_engine::parser::parse_script;
use rust_xlsxwriter::{ExcelDateTime, Format, Formula, Table, TableColumn, Workbook};

/// テスト用の Excel: シート「売上」（1 行目が見出し）・「1月」（上に題名。見出しは 3 行目）・「一覧 表」（テーブル「明細」を置く）
fn book(dir: &str) -> String {
    let mut wb = Workbook::new();
    let date = Format::new().set_num_format("yyyy-mm-dd");
    let stamp = Format::new().set_num_format("yyyy-mm-dd hh:mm:ss");
    let s = wb.add_worksheet().set_name("売上").unwrap();
    for (c, h) in ["店舗", "金額", "率", "日付", "日時", "済"].iter().enumerate() {
        s.write(0, c as u16, *h).unwrap();
    }
    s.write(1, 0, "東京").unwrap();
    s.write(1, 1, 1200).unwrap();
    s.write(1, 2, 0.25).unwrap();
    s.write_with_format(1, 3, &ExcelDateTime::parse_from_str("2026-12-25").unwrap(), &date).unwrap();
    s.write_with_format(1, 4, &ExcelDateTime::parse_from_str("2026-12-25T10:30:00").unwrap(), &stamp).unwrap();
    s.write(1, 5, true).unwrap();
    s.write(2, 0, "大阪, \"本店\"").unwrap();
    s.write(2, 1, 800).unwrap();
    s.write_formula(2, 2, Formula::new("=1/0").set_result("#DIV/0!")).unwrap();
    s.write_with_format(2, 3, &ExcelDateTime::parse_from_str("2026-12-26").unwrap(), &date).unwrap();

    let s = wb.add_worksheet().set_name("1月").unwrap();
    s.write(0, 1, "月次の売上").unwrap();
    s.write(2, 1, "店舗").unwrap();
    s.write(2, 2, "金額").unwrap();
    s.write(3, 1, "東京").unwrap();
    s.write(3, 2, 100).unwrap();
    s.write(4, 1, "博多").unwrap();
    s.write(4, 2, 200).unwrap();

    let s = wb.add_worksheet().set_name("一覧 表").unwrap();
    s.write(0, 0, "テーブルの外").unwrap();
    for (r, (code, name, price, day)) in [("A01", "鉛筆", 50, "2026-12-25"), ("A02", "消しゴム", 80, "2026-12-26")].iter().enumerate() {
        let row = 3 + r as u32;
        s.write(row, 1, *code).unwrap();
        s.write(row, 2, *name).unwrap();
        s.write(row, 3, *price).unwrap();
        s.write_with_format(row, 4, &ExcelDateTime::parse_from_str(day).unwrap(), &date).unwrap();
    }
    // 数と文字がまざる列は、文字列
    s.write(3, 5, 1).unwrap();
    s.write(4, 5, "x").unwrap();
    let columns: Vec<TableColumn> = ["コード", "品名", "単価", "入荷日", "まぜこぜ"].iter().map(|h| TableColumn::new().set_header(*h)).collect();
    s.add_table(2, 1, 4, 5, &Table::new().set_name("明細").set_columns(&columns)).unwrap();
    let path = format!("{dir}/帳票.xlsx");
    wb.save(&path).unwrap();
    path
}

/// スクリプトを実行し、(最後に書いたデータセットの中身, 統計, パンドラの箱) を返す。エラーならメッセージ
async fn run(body: &str) -> Result<(String, Vec<String>, Vec<String>), String> {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    let file = book(&dir);
    let src = format!("LIB_W t '{dir}';\n{}", body.replace("{file}", &file));
    let script = parse_script(&src).map_err(|e| e.to_string())?;
    let (mut stats, mut boxes, mut last) = (Vec::new(), Vec::new(), None);
    run_script(&script, &RunOptions { threads: 4, ..RunOptions::default() }, &mut |e| {
        if let StepEvent::Done(_, r) = e {
            stats.extend(r.stats.iter().map(|s| s.to_string()));
            boxes.extend(r.pandora.lines());
            if let Some(w) = r.written.last() {
                last = w.name.clone();
            }
        }
    })
    .await
    .map_err(|e| e.message().into_owned())?;
    let table = match last {
        Some(name) => {
            let ctx = SessionContext::new();
            let file = format!("{dir}/{}.parquet", name.trim_start_matches("t."));
            ctx.register_parquet("x", &file, ParquetReadOptions::default()).await.unwrap();
            let batches = ctx.sql("SELECT * FROM x").await.unwrap().collect().await.unwrap();
            datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
        }
        None => String::new(),
    };
    Ok((table, stats, boxes))
}

fn rows(table: &str) -> Vec<String> {
    table.lines().skip(3).filter(|l| l.starts_with('|')).map(|l| l.replace(' ', "")).collect()
}

/// シートを読む: 列の名前は COL_A・COL_B…。どの行もデータの行で、どの列も文字列。エラーのセルは NULL にして、パンドラの箱で知らせる
#[tokio::test(flavor = "multi_thread")]
async fn シートを文字列で読む() {
    let (table, _, boxes) = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.売上;\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(table.lines().nth(1).unwrap().replace(' ', ""), "|COL_A|COL_B|COL_C|COL_D|COL_E|COL_F|", "{table}");
    assert_eq!(
        rows(&table),
        ["|店舗|金額|率|日付|日時|済|", "|東京|1200|0.25|2026-12-25|2026-12-2510:30:00|true|", "|大阪,\"本店\"|800||2026-12-26|||"],
        "{table}"
    );
    assert!(boxes.iter().any(|b| b.contains("列「COL_C」にエラーのセルがあり、NULL にしました")), "{boxes:?}");
}

/// parser=auto: 型を推測する（整数・日付・真偽値）。見出しの行は、start= で読まない
#[tokio::test(flavor = "multi_thread")]
async fn 型を推測して読む() {
    let (table, _, _) = run("EXCEL 帳票 '{file}' parser=auto start=2;\nSTREAM 帳票.売上;\n   倍 = COL_B * 2;\n   翌日 = COL_D + 1;\n   OUTPUT t.o keep=(COL_A 倍 翌日 COL_F);\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|東京|2400|2026-12-26|true|", "|大阪,\"本店\"|1600|2026-12-27||"], "{table}");
}

/// B 列から始まるシートは、COL_B から。start= は Excel の行番号（その行から読む）
#[tokio::test(flavor = "multi_thread")]
async fn 題名のあるシートを読む() {
    let (table, _, _) = run("EXCEL 帳票 '{file}' start=4;\nSTREAM 帳票.1月;\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(table.lines().nth(1).unwrap().replace(' ', ""), "|COL_B|COL_C|", "{table}");
    assert_eq!(rows(&table), ["|東京|100|", "|博多|200|"], "{table}");
    // start= が無ければ、値のある最初の行から（題名の行も、空の行も、データの行）
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.1月;\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|月次の売上||", "|||", "|店舗|金額|", "|東京|100|", "|博多|200|"], "{table}");
}

/// テーブルもデータセット。列の名前はテーブルの見出し、列の型はセルの型（parser= と start= は見ない）
#[tokio::test(flavor = "multi_thread")]
async fn テーブルを読む() {
    let (table, _, _) = run("EXCEL 帳票 '{file}' start=3;\nSTREAM 帳票.明細;\n   倍 = 単価 * 2;\n   翌日 = 入荷日 + 1;\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(table.lines().nth(1).unwrap().replace(' ', ""), "|コード|品名|単価|入荷日|まぜこぜ|倍|翌日|", "{table}");
    assert_eq!(rows(&table), ["|A01|鉛筆|50|2026-12-25|1|100|2026-12-26|", "|A02|消しゴム|80|2026-12-26|x|160|2026-12-27|"], "{table}");
    // 一覧: シート（並んでいる順）、その後ろにテーブル。空白のあるシートの名前は _ に直る
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM sys.ds where=(library = '帳票') keep=(name);\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|売上|", "|1月|", "|一覧_表|", "|明細|"], "{table}");
    // LOOKUP でも引ける
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM sys.for keep=i rows=1;\n   コード = 'A02';\n   LOOKUP 帳票.明細 key=コード keep=品名;\n   OUTPUT t.o keep=品名;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|消しゴム|"], "{table}");
}

/// rownum=変数: Excel の行番号が入る（where= で絞っても、番号は変わらない。keep= があっても読める）
#[tokio::test(flavor = "multi_thread")]
async fn 行番号を入れる() {
    // シート: B 列・1 行目から始まるシートの、4 行目から
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.1月 rownum=行 where=(行 >= 4);\n   OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(table.lines().nth(1).unwrap().replace(' ', ""), "|COL_B|COL_C|行|", "{table}");
    assert_eq!(rows(&table), ["|東京|100|4|", "|博多|200|5|"], "{table}");
    // start= で読み始める行を変えても、番号は Excel の行番号のまま。keep= に書かなくても使える。型は整数
    let (table, _, _) = run("EXCEL 帳票 '{file}' start=3;\nSTREAM 帳票.1月 rownum=行 keep=(COL_B -> 店舗);\n   次 = 行 + 1;\n   IF 行 > 3 THEN OUTPUT t.o;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|東京|4|5|", "|博多|5|6|"], "{table}");
    // テーブル: テーブルの行の、Excel の行番号（見出しは 3 行目、データは 4 行目から）
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.明細 rownum=行;\n   OUTPUT t.o keep=(コード 行);\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|A01|4|", "|A02|5|"], "{table}");
    // 名前の頭で何枚も読むときは、シートごとの行番号
    let (table, _, _) = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.1: rownum=行 filename=元;\n   IF 行 = 5 THEN OUTPUT t.o keep=(元 行);\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|帳票.1月|5|"], "{table}");
    // 列と同じ名前・Excel と CSV でないデータセットは、エラー
    let e = run("EXCEL 帳票 '{file}';\nSTREAM 帳票.売上 rownum=COL_A;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("rownum= の変数「COL_A」は、入力の列と同じ名前です"), "{e}");
    let e = run("STREAM sys.for keep=i rows=2 rownum=行;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("STREAM sys.for: rownum= は、Excel と CSV のライブラリのデータセットにだけ書けます"), "{e}");
    let e = run("STREAM sys.for keep=i rows=2;\n   OUTPUT t.p;\nRUN;\nSTREAM t.p rownum=行;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("STREAM t.p: rownum= は、Excel と CSV のライブラリのデータセットにだけ書けます"), "{e}");
}

/// CSV の rownum=: データの何行目か（見出しの行は数えない）。前のステップの rownum= は、次のステップに残らない
#[tokio::test(flavor = "multi_thread")]
async fn csv_の行番号() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(format!("{dir}/店.csv"), "店舗,金額\n東京,100\n大阪,200\n博多,300\n").unwrap();
    let src = format!("LIB_W t '{dir}';\nCSV 取込 '{dir}' parser=auto;\nSTREAM 取込.店 rownum=行 where=(金額 >= 200);\n   OUTPUT t.o;\nRUN;\nSTREAM 取込.店;\n   OUTPUT t.p;\nRUN;");
    let script = parse_script(&src).unwrap();
    run_script(&script, &RunOptions { threads: 4, ..RunOptions::default() }, &mut |_| {}).await.map_err(|e| e.message().into_owned()).unwrap();
    let ctx = SessionContext::new();
    let show = |name: &'static str| {
        let (ctx, dir) = (ctx.clone(), dir.clone());
        async move {
            ctx.register_parquet(name, &format!("{dir}/{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
            let batches = ctx.sql(&format!("SELECT * FROM {name}")).await.unwrap().collect().await.unwrap();
            datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
        }
    };
    let o = show("o").await;
    assert_eq!(rows(&o), ["|大阪|200|2|", "|博多|300|3|"], "{o}");
    let p = show("p").await;
    assert_eq!(p.lines().nth(1).unwrap().replace(' ', ""), "|店舗|金額|", "{p}");
}

/// CSV の、項目の数が列の数と違う行: 少なければ NULL、多ければ捨てて読み、パンドラの箱に知らせる（SAS の MISSOVER）
#[tokio::test(flavor = "multi_thread")]
async fn csv_の項目の数が違う行() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::write(format!("{dir}/店.csv"), "店舗,金額,日付\n東京,100,2026-01-01\n合計\n別の明細,1,2,3,4\n大阪,200,2026-01-02\n").unwrap();
    for parser in ["", " parser=auto"] {
        let src = format!("LIB_W t '{dir}';\nCSV 取込 '{dir}'{parser};\nSTREAM 取込.店;\n   OUTPUT t.o;\nRUN;");
        let script = parse_script(&src).unwrap();
        let mut boxes: Vec<String> = Vec::new();
        run_script(&script, &RunOptions { threads: 4, ..RunOptions::default() }, &mut |e| {
            if let StepEvent::Done(_, r) = e {
                boxes.extend(r.pandora.lines());
            }
        })
        .await
        .map_err(|e| e.message().into_owned())
        .unwrap();
        let pandora = boxes.join("\n");
        assert!(pandora.contains("項目の数が、列の数（3）より少ない行があり、足りない項目を NULL にしました（1 回。最初: 店.csv の 3 行目（項目 1 個））"), "{pandora}");
        assert!(pandora.contains("項目の数が、列の数（3）より多い行があり、多い項目を捨てました（1 回。最初: 店.csv の 4 行目（項目 5 個））"), "{pandora}");
        let ctx = SessionContext::new();
        ctx.register_parquet("o", &format!("{dir}/o.parquet"), ParquetReadOptions::default()).await.unwrap();
        let batches = ctx.sql("SELECT \"店舗\", \"金額\", \"日付\" IS NULL AS n FROM o").await.unwrap().collect().await.unwrap();
        let o = datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string();
        assert_eq!(rows(&o), ["|東京|100|false|", "|合計||true|", "|別の明細|1|false|", "|大阪|200|false|"], "{o}");
    }
}

/// CSV の filter=: ほかの拡張子・名前の形のファイルを、データセットにする
#[tokio::test(flavor = "multi_thread")]
async fn csv_のファイルの絞り込み() {
    let tmp = WorkDir::create(None).unwrap();
    let dir = tmp.path().to_str().unwrap().replace('\\', "/");
    std::fs::create_dir(format!("{dir}/in")).unwrap();
    for (name, text) in [("売上_01.txt", "id\t数\n1\t10\n"), ("売上_02.TXT", "id\t数\n2\t20\n"), ("別.txt", "x\n9\n"), ("売上_03.csv", "id,数\n3,30\n")] {
        std::fs::write(format!("{dir}/in/{name}"), text).unwrap();
    }
    let run = |body: &str| {
        let src = format!("LIB_W t '{dir}';\n{}", body.replace("{in}", &format!("{dir}/in")));
        async move {
            let script = parse_script(&src).map_err(|e| e.to_string())?;
            run_script(&script, &RunOptions { threads: 4, ..RunOptions::default() }, &mut |_| {}).await.map_err(|e| e.message().into_owned())
        }
    };
    // 名前の形に合う .txt だけが、データセット（大文字の拡張子も）。名前は、拡張子を外したもの
    run("CSV s '{in}' filter='売上_*.txt' delimiter=tab;\nSTREAM s.売: filename=元;\n   OUTPUT t.o;\nRUN;\nSTREAM sys.ds where=(library = 's');\n   OUTPUT t.d keep=dataset;\nRUN;").await.unwrap();
    let ctx = SessionContext::new();
    for name in ["o", "d"] {
        ctx.register_parquet(name, &format!("{dir}/{name}.parquet"), ParquetReadOptions::default()).await.unwrap();
    }
    let show = |sql: &'static str| {
        let ctx = ctx.clone();
        async move { datafusion::arrow::util::pretty::pretty_format_batches(&ctx.sql(sql).await.unwrap().collect().await.unwrap()).unwrap().to_string() }
    };
    let o = show("SELECT * FROM o ORDER BY id").await;
    assert_eq!(rows(&o), ["|1|10|s.売上_01|", "|2|20|s.売上_02|"], "{o}");
    let d = show("SELECT * FROM d ORDER BY dataset").await;
    assert_eq!(rows(&d), ["|s.売上_01|", "|s.売上_02|"], "{d}");
    // 形に合わない名前・書き方の誤り
    let e = run("CSV s '{in}' filter='売上_*.txt';\nSTREAM s.別;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("データセット「s.別」は、ライブラリ「s」の filter='売上_*.txt' に合わないので、読めません"), "{e}");
    let e = run("CSV s '{in}' filter='売上_?';\nSTREAM s.別;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("filter= には「名前の形.拡張子」を書きます"), "{e}");
    let e = run("CSV s '{in}' filter='*.*';\nSTREAM s.別;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("filter= には「名前の形.拡張子」を書きます"), "{e}");
    let e = run("CSV_W s '{in}' filter='*.txt';\nSTREAM s.別;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("CSV_W の文に filter= は書けません"), "{e}");
}

/// 名前の頭で、シートをまとめて読む
#[tokio::test(flavor = "multi_thread")]
async fn 名前の頭で読む() {
    let (table, _, _) = run("EXCEL 帳票 '{file}' start=4;\nSTREAM 帳票.1: filename=元;\n   OUTPUT t.o keep=(COL_B 元);\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|東京|帳票.1月|", "|博多|帳票.1月|"], "{table}");
}

/// filter=: 名前の形に合うシート・テーブルだけが、データセット
#[tokio::test(flavor = "multi_thread")]
async fn シートとテーブルを絞り込む() {
    let (table, _, _) = run("EXCEL 帳票 '{file}' filter='?月';\nSTREAM sys.ds where=(library = '帳票');\n   OUTPUT t.o keep=dataset;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|帳票.1月|"], "{table}");
    let (table, _, _) = run("EXCEL 帳票 '{file}' filter='1*' start=4;\nSTREAM 帳票.1月;\n   OUTPUT t.o keep=COL_B;\nRUN;").await.unwrap();
    assert_eq!(rows(&table), ["|東京|", "|博多|"], "{table}");
    // 形に合わない名前は、そのライブラリには無い
    let e = run("EXCEL 帳票 '{file}' filter='1*';\nSTREAM 帳票.売上;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("その名前のシートもテーブルもありません。在るのは: 1月"), "{e}");
    let e = run("EXCEL 帳票 '{file}' filter='';\nSTREAM 帳票.売上;\n   OUTPUT t.o;\nRUN;").await.unwrap_err();
    assert!(e.contains("filter= には、シート・テーブルの名前の形を書きます"), "{e}");
}

#[tokio::test(flavor = "multi_thread")]
async fn 書き方の誤り() {
    for (src, want) in [
        ("EXCEL 帳票 'C:/無い';", "EXCEL の場所には、Excel のファイル（.xlsx）を書きます"),
        ("EXCEL 帳票 'C:/無い/無い.xlsx';\nSTREAM 帳票.a; OUTPUT t.o; RUN;", "EXCEL 帳票: ファイルが存在しません"),
        ("EXCEL 帳票 '{file}' delimiter=tab;", "EXCEL の文に「delimiter」は書けません（書けるのは、parser=text / auto・start=読み始める行・null=NULL とみなす文字・filter='名前の形'）"),
        ("EXCEL 帳票 '{file}' header=no;", "EXCEL の文に「header」は書けません"),
        ("EXCEL 帳票 '{file}' parser=self;", "parser= には text（どの列も文字列。省略時）/ auto（型を推測する）を書きます"),
        ("EXCEL 帳票 '{file}';\nSTREAM 帳票.無い; OUTPUT t.o; RUN;", "その名前のシートもテーブルもありません。在るのは: 売上・1月・一覧_表・明細"),
        ("EXCEL 帳票 '{file}';\nSTREAM sys.for keep=i rows=1; OUTPUT 帳票.売上; RUN;", "ライブラリ「帳票」は Excel を読むライブラリなので、書けません"),
        ("EXCEL 帳票 '{file}';\nAPPEND 帳票.売上; INSERT; RUN;", "ライブラリ「帳票」は Excel を読むライブラリなので、書けません"),
    ] {
        let e = run(src).await.unwrap_err();
        assert!(e.contains(want), "{src}\n→ {e}");
    }
}
