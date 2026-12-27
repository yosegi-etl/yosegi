//! reference.rs と consult.rs で一緒に使うもの

use std::path::Path;

use datafusion::prelude::SessionContext;

/// ``` か ~~~~ で囲まれたブロックを（言語名, 開始行, 中身）で取り出す。~~~~ の中の ``` は、中身として扱う
pub fn blocks(text: &str) -> Vec<(String, usize, String)> {
    let mut out = Vec::new();
    let mut lines = text.lines().enumerate();
    while let Some((i, l)) = lines.next() {
        let Some((fence, lang)) = ["```", "~~~~"].iter().find_map(|f| Some((*f, l.trim_start().strip_prefix(f)?))) else { continue };
        let mut body = Vec::new();
        for (_, l) in lines.by_ref() {
            if l.trim_start().starts_with(fence) {
                break;
            }
            body.push(l);
        }
        out.push((lang.trim().to_string(), i + 1, body.join("\n")));
    }
    out
}

/// 空行を除き、行末の空白を除く
pub fn normalize(s: &str) -> String {
    s.lines().filter(|l| !l.trim().is_empty()).map(str::trim_end).collect::<Vec<_>>().join("\n")
}

/// 統計の行の中の、実行ごとに変わる work の場所（…\work\_TD数字_…\）を「work\」に直す
#[allow(dead_code)]
pub fn hide_work(line: &str) -> String {
    let Some(at) = line.find("→ ") else { return line.to_string() };
    let (head, path) = line.split_at(at + "→ ".len());
    match path.find("\\_TD").and_then(|td| path[td + 1..].find('\\').map(|end| td + 1 + end + 1)) {
        Some(end) => format!("{head}work\\{}", &path[end..]),
        None => line.to_string(),
    }
}

/// Parquet ファイルの中身を表にする（無ければその旨）
pub async fn show_parquet(path: &Path) -> String {
    if !path.exists() {
        return format!("（ファイルがありません: {}）", path.display());
    }
    let ctx = SessionContext::new();
    let batches = ctx.read_parquet(path.to_str().unwrap(), Default::default()).await.unwrap().collect().await.unwrap();
    datafusion::arrow::util::pretty::pretty_format_batches(&batches).unwrap().to_string()
}

/// 例ごとの空の作業フォルダ
pub fn tempfile_dir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static N: AtomicUsize = AtomicUsize::new(0);
    let d = std::env::temp_dir().join(format!("etl_reference_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst)));
    std::fs::create_dir_all(&d).unwrap();
    d
}
