//! よくある相談の見本（tests/相談/*.md）を実際に動かして確かめる。
//!
//! 1つのファイルに1つの相談を、次の枠で順に書く。
//! - `ファイル パス`: 作業フォルダに置くファイル
//! - `表 パス`: 作業フォルダに置く Parquet のデータセット（パス.parquet）。1行目は「列:型」をカンマで並べた見出し（型は str / int / float / date）、2行目からは値
//! - `依頼`: AI に書く文
//! - `etl`: 直す前のスクリプト。続く `結果`・`出力 ファイル` は、直す前の表示（リファレンスの例と同じ比べ方）
//! - `書き換え`: 正しい直し方（AI に返してもらう形）。続く `結果`・`出力 ファイル` は、当てた後の表示

use std::path::{Path, PathBuf};
use std::process::Command;

mod common;
use common::{blocks, normalize, show_parquet, tempfile_dir};

/// 「表」の枠（1行目は「列:型」の見出し）を、Parquet に書く
async fn write_table(path: &Path, body: &str) {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::{CsvReadOptions, SessionContext};
    let (head, rows) = body.split_once('\n').unwrap_or((body, ""));
    let fields: Vec<Field> = head
        .split(',')
        .map(|c| {
            let (name, ty) = c.split_once(':').unwrap_or_else(|| panic!("表の見出しは「列:型」で書きます: {c}"));
            let ty = match ty {
                "str" => DataType::Utf8,
                "int" => DataType::Int64,
                "float" => DataType::Float64,
                "date" => DataType::Date32,
                _ => panic!("表の型「{ty}」は使えません"),
            };
            Field::new(name, ty, true)
        })
        .collect();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let csv = path.with_extension("表.csv");
    std::fs::write(&csv, format!("{rows}\n")).unwrap();
    let ctx = SessionContext::new();
    let schema = Schema::new(fields);
    let df = ctx.read_csv(csv.to_str().unwrap(), CsvReadOptions::new().has_header(false).schema(&schema)).await.unwrap();
    df.write_parquet(path.to_str().unwrap(), Default::default(), None).await.unwrap();
    std::fs::remove_file(&csv).unwrap();
}

/// スクリプトを動かし、続く「結果」「出力」の枠と比べる。違えば failures に足す
async fn check(dir: &Path, script: &str, expected: &[(String, usize, String)], what: &str, failures: &mut Vec<String>) {
    std::fs::write(dir.join("例.ysg"), script).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_yosegi")).current_dir(dir).arg("例.ysg").output().unwrap();
    let shown = String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr);
    let shown = shown.lines().filter(|l| !l.starts_with("[統計]")).collect::<Vec<_>>().join("\n");
    let mut compared = false;
    for (lang, line, body) in expected {
        let got = match lang.strip_prefix("出力 ") {
            Some(file) => show_parquet(&dir.join(file.trim())).await,
            None if lang == "結果" => shown.clone(),
            None => break,
        };
        compared = true;
        if normalize(&got) != normalize(body) {
            failures.push(format!("{what}（{line}行目「{lang}」）\n--- 表示 ---\n{got}\n--- 期待 ---\n{body}\n--- 画面 ---\n{shown}"));
        }
    }
    assert!(compared, "{what}: 結果の枠がありません");
}

#[tokio::test]
async fn よくある相談の見本() {
    let mut files: Vec<PathBuf> = std::fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/相談")).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    assert!(!files.is_empty());
    let mut failures = Vec::new();
    for file in files {
        let name = file.file_stem().unwrap().to_string_lossy().into_owned();
        let bs = blocks(&std::fs::read_to_string(&file).unwrap());
        let at = |lang: &str| bs.iter().position(|b| b.0 == lang).unwrap_or_else(|| panic!("{name}: 「{lang}」の枠がありません"));
        let (before, answer) = (at("etl"), at("書き換え"));
        let rewrite = etl_engine::rewrite::parse(&bs[answer].2).remove(0).unwrap();
        let edit = match etl_engine::rewrite::locate(&bs[before].2, &rewrite) {
            Ok(e) => e,
            Err(e) => {
                failures.push(format!("{name}: 書き換えを当てられません: {e}"));
                continue;
            }
        };
        assert!(edit.notes.is_empty(), "{name}: {:?}", edit.notes);
        // 前と後で、別の作業フォルダを使う（前の出力が残らないように）
        for (what, script, i) in [("直す前", &bs[before].2, before), ("直した後", &edit.result, answer)] {
            let dir = tempfile_dir();
            for (lang, _, body) in &bs {
                if let Some(path) = lang.strip_prefix("ファイル ") {
                    let p = dir.join(path.trim());
                    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                    std::fs::write(p, format!("{body}\n")).unwrap();
                }
                if let Some(path) = lang.strip_prefix("表 ") {
                    write_table(&dir.join(format!("{}.parquet", path.trim())), body).await;
                }
            }
            check(&dir, script, &bs[i + 1..], &format!("{name} {what}"), &mut failures).await;
            std::fs::remove_dir_all(&dir).ok();
        }
        // 相談の文面が作れて、依頼が入る
        let ask = etl_engine::share::Ask { request: bs[at("依頼")].2.clone(), columns: true, ..Default::default() };
        assert!(etl_engine::share::ask_markdown(&bs[before].2, Path::new("."), &ask).contains(&bs[at("依頼")].2));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

// ---- 見本の相談を、実際に AI に送って確かめるための道具（ふだんは動かさない。#[ignore]） ----
//
// 1. cargo test --test consult 相談の文面を書き出す -- --ignored
//      → target/tmp_work/consult/番号.ask.md（エディタの「AI に相談」が作るのと同じ文面）
// 2. (cd ui/src-tauri && cargo test 相談の見本を実際に送る -- --ignored --nocapture)
//      → 番号.reply.md（登録してある API キーで Claude に送る。費用がかかる）
// 3. cargo test --test consult 返事を当てて確かめる -- --ignored --nocapture
//      → 返事の書き換えを当てて動かし、見本の「直した後」の結果と比べて、結果.md に書く

fn consult_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("target/tmp_work/consult")
}

/// 見本のファイルと、その枠
fn consult_cases() -> Vec<(String, Vec<(String, usize, String)>)> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/相談")).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    files.iter().map(|f| (f.file_stem().unwrap().to_string_lossy().into_owned(), blocks(&std::fs::read_to_string(f).unwrap()))).collect()
}

/// 見本の「ファイル」「表」の枠を、作業フォルダに置く
async fn consult_setup(dir: &Path, bs: &[(String, usize, String)]) {
    for (lang, _, body) in bs {
        if let Some(path) = lang.strip_prefix("ファイル ") {
            let p = dir.join(path.trim());
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, format!("{body}\n")).unwrap();
        }
        if let Some(path) = lang.strip_prefix("表 ") {
            write_table(&dir.join(format!("{}.parquet", path.trim())), body).await;
        }
    }
}

#[tokio::test]
#[ignore]
async fn 相談の文面を書き出す() {
    let out = consult_dir();
    std::fs::create_dir_all(&out).unwrap();
    for (name, bs) in consult_cases() {
        let at = |lang: &str| bs.iter().position(|b| b.0 == lang).unwrap();
        let (before, answer) = (at("etl"), at("書き換え"));
        let dir = tempfile_dir();
        consult_setup(&dir, &bs).await;
        // 直す前に動かしたときの表示（etl と 書き換え の間の枠）を、ログとして渡す
        let shown: Vec<String> = bs[before + 1..answer].iter().map(|(lang, _, body)| format!("[{lang}]\n{body}")).collect();
        let ask = etl_engine::share::Ask { request: bs[at("依頼")].2.clone(), columns: true, log: (!shown.is_empty()).then(|| shown.join("\n\n")), ..Default::default() };
        let markdown = etl_engine::share::ask_markdown(&bs[before].2, dir.as_path(), &ask);
        std::fs::remove_dir_all(&dir).ok();
        std::fs::write(out.join(format!("{}.ask.md", &name[..2])), markdown).unwrap();
    }
}

#[tokio::test]
#[ignore]
async fn 返事を当てて確かめる() {
    let out = consult_dir();
    let mut report = String::new();
    for (name, bs) in consult_cases() {
        let Ok(reply) = std::fs::read_to_string(out.join(format!("{}.reply.md", &name[..2]))) else { continue };
        let at = |lang: &str| bs.iter().position(|b| b.0 == lang).unwrap();
        let (before, answer) = (at("etl"), at("書き換え"));
        // 返事の書き換えを、上から順に当てる
        let mut script = bs[before].2.clone();
        let mut notes = Vec::new();
        let rewrites = etl_engine::rewrite::parse(&reply);
        for r in &rewrites {
            match r.as_ref().map_err(|e| e.clone()).and_then(|r| etl_engine::rewrite::locate(&script, r)) {
                Ok(edit) => {
                    notes.extend(edit.notes.iter().map(|n| format!("{n:?}")));
                    script = edit.result;
                }
                Err(e) => notes.push(format!("当てられない: {e}")),
            }
        }
        let dir = tempfile_dir();
        consult_setup(&dir, &bs).await;
        let mut failures = Vec::new();
        check(&dir, &script, &bs[answer + 1..], &name, &mut failures).await;
        std::fs::remove_dir_all(&dir).ok();
        let verdict = if rewrites.is_empty() { "書き換えなし" } else if failures.is_empty() && notes.is_empty() { "見本と同じ結果" } else { "見本と違う" };
        report += &format!("# {name}: {verdict}（書き換え {} 個）\n\n", rewrites.len());
        for n in &notes {
            report += &format!("- {n}\n");
        }
        report += &format!("\n```etl\n{script}\n```\n\n{}\n\n", failures.join("\n\n"));
        println!("{name}: {verdict}");
    }
    std::fs::write(out.join("結果.md"), report).unwrap();
}

