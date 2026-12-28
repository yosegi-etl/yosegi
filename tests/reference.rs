//! 言語リファレンス（docs/リファレンス/*.md）の例を実際に動かして確かめる。
//!
//! - ```etl のブロックはスクリプトの例。直後に ```結果 のブロックがあれば、実行して画面の表示と比べる
//!   （[統計] と [LIVE] の行と空行は比べない）。無ければ構文だけを確かめる（--parse-only）。
//! - 例はそれぞれ作業フォルダの中で「例.ysg」として実行する（エラーの表示のファイル名は 例.ysg になる）。
//!   作業フォルダには、例で使うデータ（`データ/` の Parquet。下の SAMPLE_DATA）を置く。
//! - ```結果の終わり の枠は、画面の表示の終わりの部分だけ（前の例と同じ表を、くり返し載せないため）。
//! - 「00_入門_」の章の例には、配っている見本のデータ（samples/data）を `data/` に、空のフォルダを `結果/` に置く。
//! - ```ファイル パス の枠は、その章のそれ以降の例の作業フォルダに、そのパスで置くファイル（.vds など）。
//! - ```出力 パス の枠は、例が書き出したファイル（Parquet）の中身。.csv・.jsonl なら、書いた文字のまま（14章）。
//! - ```統計 の枠は、[統計] の行（WORK の場所と処理時間の行は比べない。work に書いたファイルの場所は「work\名前.parquet」と書く）。
//! - parallel= を書いた例は、OUTPUT の行の順番が決まらないので、結果の枠を行の並びを問わずに比べる。
//! - 例の1行目に /* 起動引数: --vds-row-limit=5 */ と書くと、その起動引数で実行する。

use std::path::Path;

use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::{SessionConfig, SessionContext};
use std::process::Command;

mod common;
use common::{blocks, hide_work, normalize, show_parquet, tempfile_dir};

struct Example {
    file: String,
    line: usize,
    script: String,
    expected: Option<String>,
    /// 「結果の終わり」の枠: 画面の表示の、終わりの部分だけを比べる
    tail_only: bool,
    /// 例が書き出すファイル（作業フォルダからのパス）と、その中身の表示
    outputs: Vec<(String, String)>,
    /// 例の前に置くファイル（その章で、例より前に「ファイル パス」の枠で書かれたもの）
    files: Vec<(String, String)>,
    /// 「統計」の枠（[統計] の行。WORK の場所と処理時間の行は比べない）
    stats: Option<String>,
}

fn examples() -> Vec<Example> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/リファレンス");
    let mut files: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|e| e == "md")).collect();
    files.sort();
    let mut out = Vec::new();
    for f in files {
        let bs = blocks(&std::fs::read_to_string(&f).unwrap());
        let mut files: Vec<(String, String)> = Vec::new();
        for (i, (lang, line, body)) in bs.iter().enumerate() {
            // 「ファイル パス」の枠: その章のこれ以降の例の作業フォルダに置く（同じパスなら書き換え）
            if let Some(path) = lang.strip_prefix("ファイル ") {
                files.retain(|(p, _)| p != path.trim());
                files.push((path.trim().to_string(), format!("{body}\n")));
                continue;
            }
            if lang != "etl" {
                continue;
            }
            // 直後に続く「結果」（画面の表示）と「出力 ファイル」（書き出したファイルの中身）の枠
            let (mut expected, mut outputs, mut stats) = (None, Vec::new(), None);
            let mut tail_only = false;
            for (l, _, b) in bs[i + 1..].iter() {
                if l == "結果" || l == "結果の終わり" {
                    expected = Some(b.clone());
                    tail_only = l != "結果";
                } else if l == "統計" {
                    stats = Some(b.clone());
                } else if let Some(file) = l.strip_prefix("出力 ") {
                    outputs.push((file.trim().to_string(), b.clone()));
                } else {
                    break;
                }
            }
            // 出力の枠だけがある例は、画面に（[統計] のほかに）何も出ないこと
            if expected.is_none() && !outputs.is_empty() && stats.is_none() {
                expected = Some(String::new());
            }
            out.push(Example { file: f.file_name().unwrap().to_string_lossy().into(), line: *line, script: body.clone(), expected, tail_only, outputs, files: files.clone(), stats });
        }
    }
    out
}

/// 例で使うデータ（ファイル名, 作る SQL）。リファレンスの README に中身を載せている
const SAMPLE_DATA: &[(&str, &str)] = &[
    (
        "売上.parquet",
        "SELECT column1 AS \"明細ID\", column2 AS \"顧客ID\", CAST(column3 AS DATE) AS \"売上日\", column4 AS \"商品ID\", column5 AS \"数量\" FROM (VALUES
            (1, 'C001', '2026-10-05', 'P1', 2),
            (2, 'C002', '2026-10-20', 'P2', 1),
            (3, 'C001', '2026-11-03', 'P1', 5),
            (4, 'C003', '2026-11-15', 'P2', 3),
            (5, 'C002', '2026-12-01', 'P1', 1))",
    ),
    (
        "顧客.parquet",
        "SELECT column1 AS \"顧客ID\", CAST(column2 AS DATE) AS \"更新日\", column3 AS \"顧客名\", column4 AS \"住所\" FROM (VALUES
            ('C001', '2025-04-01', '山田', '千代田区'),
            ('C001', '2026-06-01', '山田', '港区'),
            ('C002', '2026-01-10', '佐藤', '大阪市'),
            ('C001', '2026-09-01', '山田', '新宿区'),
            ('C002', NULL, '佐藤', '堺市'))",
    ),
    (
        "名簿.parquet",
        "SELECT column1 AS \"顧客ID\", column2 AS \"顧客名\", column3 AS \"住所\", CAST(column4 AS DATE) AS \"入会日\" FROM (VALUES
            ('C001', '山田', '新宿区', '2025-04-01'),
            ('C002', '佐藤', '大阪市', '2026-01-10'))",
    ),
    // 削除フラグのある履歴（リファレンス 3章）
    (
        "会員.parquet",
        "SELECT column1 AS \"会員ID\", CAST(column2 AS DATE) AS \"更新日\", column3 AS \"住所\", column4 AS \"削除\" FROM (VALUES
            ('M01', '2025-04-01', '千代田区', 0),
            ('M01', '2026-06-01', '港区', 0),
            ('M02', '2025-05-01', '大阪市', 0),
            ('M02', '2026-03-01', '大阪市', 1))",
    ),
    // 起きた順に並んでいない履歴（リファレンス 3.6）
    (
        "注文履歴.parquet",
        "SELECT column1 AS \"注文ID\", column2 AS \"枝番\", column3 AS \"出来事\" FROM (VALUES
            ('A1', 3, '取消依頼'), ('A2', 2, '取消依頼'), ('A1', 1, '受付'),
            ('A1', 4, '住所変更'), ('A2', 1, '受付'), ('A1', 2, '出荷'))",
    ),
    (
        "単価表.parquet",
        "SELECT column1 AS \"商品ID\", CAST(column2 AS DATE) AS \"適用開始\", CAST(column3 AS DATE) AS \"適用終了\", column4 AS \"単価\" FROM (VALUES
            ('P1', '2026-01-01', '2026-11-01', 100),
            ('P1', '2026-11-01', '2027-01-01', 120),
            ('P2', '2026-01-01', '2027-01-01', 300))",
    ),
    // 大文字小文字だけ違う列のあるファイル（リファレンス 1.8）
    (
        "コード.parquet",
        "SELECT column1 AS \"ID\", column2 AS \"Code\", column3 AS \"CODE\" FROM (VALUES
            (1, 'a01', 'A-01'),
            (2, 'a02', 'A-02'))",
    ),
    // 売上を月ごとのファイルに分けたもの（データセットの並び。リファレンス 1.6）
    (
        "月別/m2610.parquet",
        "SELECT column1 AS \"明細ID\", column2 AS \"顧客ID\", CAST(column3 AS DATE) AS \"売上日\", column4 AS \"商品ID\", column5 AS \"数量\" FROM (VALUES
            (1, 'C001', '2026-10-05', 'P1', 2),
            (2, 'C002', '2026-10-20', 'P2', 1))",
    ),
    (
        "月別/m2611.parquet",
        "SELECT column1 AS \"明細ID\", column2 AS \"顧客ID\", CAST(column3 AS DATE) AS \"売上日\", column4 AS \"商品ID\", column5 AS \"数量\" FROM (VALUES
            (3, 'C001', '2026-11-03', 'P1', 5),
            (4, 'C003', '2026-11-15', 'P2', 3))",
    ),
    (
        "月別/m2612.parquet",
        "SELECT column1 AS \"明細ID\", column2 AS \"顧客ID\", CAST(column3 AS DATE) AS \"売上日\", column4 AS \"商品ID\", column5 AS \"数量\" FROM (VALUES
            (5, 'C002', '2026-12-01', 'P1', 1))",
    ),
    // 売上を 2 行ずつの Row Group で書いたもの（Row Group 3 個。parallel=rowgroup。リファレンス 11章）
    (
        "RG/売上.parquet",
        "SELECT column1 AS \"明細ID\", column2 AS \"顧客ID\", CAST(column3 AS DATE) AS \"売上日\", column4 AS \"商品ID\", column5 AS \"数量\" FROM (VALUES
            (1, 'C001', '2026-10-05', 'P1', 2),
            (2, 'C002', '2026-10-20', 'P2', 1),
            (3, 'C001', '2026-11-03', 'P1', 5),
            (4, 'C003', '2026-11-15', 'P2', 3),
            (5, 'C002', '2026-12-01', 'P1', 1))",
    ),
];

/// 配っている例のデータ（samples/データ）を作り直す: cargo test --test reference -- --ignored
#[tokio::test]
#[ignore]
async fn 配る例のデータを作る() {
    make_sample_data(&Path::new(env!("CARGO_MANIFEST_DIR")).join("samples")).await;
}

/// 例で使うデータを dir/データ に作る
async fn make_sample_data(dir: &Path) {
    let data = dir.join("データ");
    std::fs::create_dir_all(&data).unwrap();
    // CSV を書く例（14章）の、書き出し先のフォルダ
    std::fs::create_dir_all(data.join("帳票")).unwrap();
    for (file, sql) in SAMPLE_DATA {
        // RG/ のファイルは 2 行ずつの Row Group で書く
        let rows_per_group = if file.starts_with("RG/") { 2 } else { 1024 * 1024 };
        let ctx = SessionContext::new_with_config(SessionConfig::new().set_usize("datafusion.execution.parquet.max_row_group_size", rows_per_group));
        std::fs::create_dir_all(data.join(file).parent().unwrap()).unwrap();
        ctx.sql(sql)
            .await
            .unwrap()
            .write_parquet(data.join(file).to_str().unwrap(), DataFrameWriteOptions::new().with_single_file_output(true), None)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn リファレンスの例() {
    // 読む人の手元にあるものと同じ、配っている例のデータで確かめる
    let sample = Path::new(env!("CARGO_MANIFEST_DIR")).join("samples");
    let exe = env!("CARGO_BIN_EXE_yosegi");
    let examples = examples();
    assert!(!examples.is_empty());
    let mut failures = Vec::new();
    for ex in &examples {
        let dir = tempfile_dir();
        copy_dir(&sample.join("データ"), &dir.join("データ"));
        std::fs::create_dir_all(dir.join("データ/帳票")).unwrap();
        // 入門の例: 配っている見本のデータ（samples/data）と、書き出し先のフォルダ
        if ex.file.starts_with("00_入門_") {
            copy_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("samples/data"), &dir.join("data"));
            std::fs::create_dir_all(dir.join("結果")).unwrap();
        }
        for (path, content) in &ex.files {
            let p = dir.join(path);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, content).unwrap();
        }
        std::fs::write(dir.join("例.ysg"), &ex.script).unwrap();
        let mut cmd = Command::new(exe);
        cmd.current_dir(&dir);
        // 結果・統計・出力の枠がどれも無い例は、構文だけを確かめる
        if ex.expected.is_none() && ex.stats.is_none() && ex.outputs.is_empty() {
            cmd.arg("--parse-only");
        }
        // 1行目の /* 起動引数: ... */ は、そのまま起動引数として渡す
        if let Some(args) = ex.script.lines().next().and_then(|l| l.trim().strip_prefix("/* 起動引数:")).and_then(|l| l.strip_suffix("*/")) {
            cmd.args(args.split_whitespace());
        }
        let out = cmd.arg("例.ysg").output().unwrap();
        let shown: Vec<String> = String::from_utf8_lossy(&out.stdout)
            .lines()
            .chain(String::from_utf8_lossy(&out.stderr).lines())
            // [LIVE] の行（LIVE; の途中経過。時刻が入る）も、[統計] と同じく比べない
            .filter(|l| !l.starts_with("[統計]") && !l.starts_with("[LIVE]") && !l.trim().is_empty())
            .map(|l| l.trim_end().to_string())
            .collect();
        let shown = shown.join("\n");
        let ok = match &ex.expected {
            Some(exp) => {
                let exp = exp.lines().filter(|l| !l.trim().is_empty()).map(str::trim_end).collect::<Vec<_>>().join("\n");
                // parallel= の例は、OUTPUT の行の順番が決まらないので、行を並べ替えて比べる
                if ex.script.contains("parallel=") {
                    let sorted = |s: &str| {
                        let mut lines: Vec<&str> = s.lines().collect();
                        lines.sort();
                        lines.join("\n")
                    };
                    sorted(&shown) == sorted(&exp)
                } else if ex.tail_only {
                    !exp.is_empty() && shown.ends_with(&exp)
                } else {
                    shown == exp
                }
            }
            None => out.status.success() || ex.stats.is_some(),
        };
        if !ok {
            failures.push(format!("{} {}行目の例:\n--- 表示 ---\n{shown}\n--- 期待 ---\n{}", ex.file, ex.line, ex.expected.as_deref().unwrap_or("（構文エラーにならないこと）")));
        }
        if let Some(exp) = &ex.stats {
            let stat_lines: Vec<String> = String::from_utf8_lossy(&out.stdout)
                .lines()
                .filter(|l| l.starts_with("[統計]") && !l.starts_with("[統計] WORK:") && !l.starts_with("[統計] 処理時間:"))
                .map(|l| hide_work(l.trim_end()))
                .collect();
            let got = stat_lines.join("\n");
            if normalize(&got) != normalize(exp) {
                failures.push(format!("{} {}行目の例の統計:\n--- 表示 ---\n{got}\n--- 期待 ---\n{exp}", ex.file, ex.line));
            }
        }
        for (file, expected) in &ex.outputs {
            // CSV（14章）は、文字のまま比べる（BOM は外し、行の終わりは LF にそろえる）
            let shown = if file.ends_with(".csv") || file.ends_with(".jsonl") {
                match std::fs::read_to_string(dir.join(file)) {
                    Ok(text) => text.trim_start_matches('\u{feff}').replace("\r\n", "\n"),
                    Err(e) => format!("（ファイルを読めません: {e}）"),
                }
            } else {
                show_parquet(&dir.join(file)).await
            };
            if normalize(&shown) != normalize(expected) {
                failures.push(format!("{} {}行目の例の出力「{file}」:\n--- 中身 ---\n{shown}\n--- 期待 ---\n{expected}", ex.file, ex.line));
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// 22章の「AI に渡す Markdown」の例が、アプリの作るものと同じか
#[tokio::test]
async fn ai_に渡す形の例() {
    let dir = tempfile_dir();
    make_sample_data(&dir).await;
    let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/リファレンス/22_AIに相談する.md")).unwrap();
    let bs = blocks(&text);
    let at = bs.iter().position(|b| b.0 == "markdown").expect("markdown の枠");
    let expected = &bs[at].2;
    let request = expected.split("## 依頼\n").nth(1).and_then(|s| s.split("\n\n## スクリプト").next()).unwrap_or("顧客名が空になる行があります。原因の候補と、確かめ方を教えてください。");
    let ask = etl_engine::share::Ask { request: request.into(), columns: true, ..Default::default() };
    // リファレンスの番号は、この章の中身からも決まるので、例には書けない
    let shown = etl_engine::share::ask_markdown(&bs[at - 1].2, dir.as_path(), &ask).replace(&etl_engine::share::reference_id(), "xxxxxx");
    std::fs::remove_dir_all(&dir).ok();
    assert_eq!(shown.trim_end(), expected.trim_end(), "\n--- アプリの出力 ---\n{shown}\n--- ここまで ---");
}

/// 22章の「書き換え」の例が、同じ章のスクリプトの例に当たるか
#[test]
fn 書き換えの例() {
    let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/リファレンス/22_AIに相談する.md")).unwrap();
    let bs = blocks(&text);
    let find = |lang: &str| &bs.iter().find(|b| b.0 == lang).unwrap().2;
    let found = etl_engine::rewrite::parse(find("書き換え"));
    assert_eq!(found.len(), 1);
    let edit = etl_engine::rewrite::locate(find("etl"), found[0].as_ref().unwrap()).unwrap();
    assert!(edit.notes.is_empty() && edit.result.contains("in=見つかった;"), "{edit:?}");
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            copy_dir(&p, &to.join(p.file_name().unwrap()));
            continue;
        }
        std::fs::copy(&p, to.join(p.file_name().unwrap())).unwrap();
    }
}


/// 表の列の数が、見出しの行とそろっているか。
/// GitHub の表では、`||` のような `|` も列の区切りになる（表の中では `\|` と書く）。
#[test]
fn 表の列の数がそろっている() {
    let mut bad = Vec::new();
    for entry in std::fs::read_dir("docs/リファレンス").unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "md") {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let (mut fence, mut want) = (false, None);
        for (i, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("```") {
                fence = !fence;
            }
            if fence || !line.starts_with('|') {
                want = None;
                continue;
            }
            let n = line.replace("\\|", "").matches('|').count();
            if *want.get_or_insert(n) != n {
                bad.push(format!("{}:{}: {line}", path.display(), i + 1));
            }
        }
    }
    assert!(bad.is_empty(), "表の列の数が違います（表の中の | は \\| と書く）\n{}", bad.join("\n"));
}
