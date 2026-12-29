//! AI に渡す Markdown（形はリファレンス 22章）。
//!
//! 文面はここで1か所だけで作る。渡す前に利用者が見て確かめられるよう、エディタはこれをそのまま画面に出す。

use crate::language::{check, lex, libnames, Lex, Places};

/// 渡す Markdown の形の番号。見出しや返してもらう形を変えたら増やす（リファレンス 22章も直す）
pub const FORMAT: u32 = 3;

/// 渡さない場所の代わりに書く文
pub(crate) const HIDDEN: &str = "（場所は省略）";

/// 統計の読み方
const STATS_NOTE: &str = "最後の実行の、文ごとの数値です。メモリの「使ってよい量」は、実行の初めに空きメモリから決めた予算を、表を作る文で分けたものです。超えると、ディスクに書き出しながら続けるので遅くなります（結果は同じです）。時間の「その他」は、実行の準備と後片付けです。";
/// 最適化なしの版で測ったとき（時間を、エンジンの速さと取り違えないように）
const SLOW_BUILD: &str = "開発用の版（最適化なし）で測ったので、時間は数倍長く出ています。";

/// 渡すものの選び方。Option の項目は、None なら渡さない、空の文字列ならまだ実行していない
#[derive(Debug, Clone, Default)]
pub struct Ask {
    /// 利用者の依頼
    pub request: String,
    /// データセットの列の名前と型を渡す
    pub columns: bool,
    /// スクリプトに出てこないが、列を渡すデータセット
    pub extra: Vec<String>,
    /// LIB の場所を渡す
    pub paths: bool,
    /// 文ごとの統計の数値（Markdown の箇条書き。report::numbers_markdown）
    pub stats: Option<String>,
    pub log: Option<String>,
    pub pandora: Option<String>,
    /// 結果の表の先頭（Markdown の表）
    pub values: Option<String>,
    /// 実行した後に、スクリプトが変わっている
    pub stale: bool,
}

/// リファレンスの全部の章（1つのファイルにして AI に渡す）
const CHAPTERS: &[(&str, &str)] = &[
    ("README.md", include_str!("../docs/リファレンス/README.md")),
    ("00_早見表.md", include_str!("../docs/リファレンス/00_早見表.md")),
    ("00_用語.md", include_str!("../docs/リファレンス/00_用語.md")),
    ("00_入門_はじめてのスクリプト.md", include_str!("../docs/リファレンス/00_入門_はじめてのスクリプト.md")),
    ("01_データを1行ずつ読む（STREAM）.md", include_str!("../docs/リファレンス/01_データを1行ずつ読む（STREAM）.md")),
    ("02_紐づくデータを探す（LOOKUP）.md", include_str!("../docs/リファレンス/02_紐づくデータを探す（LOOKUP）.md")),
    ("03_複数の行が紐づくとき.md", include_str!("../docs/リファレンス/03_複数の行が紐づくとき.md")),
    ("04_データを出力する（OUTPUT）.md", include_str!("../docs/リファレンス/04_データを出力する（OUTPUT）.md")),
    ("05_データを集計する（GROUPBY）.md", include_str!("../docs/リファレンス/05_データを集計する（GROUPBY）.md")),
    ("06_データを追記する（APPEND）.md", include_str!("../docs/リファレンス/06_データを追記する（APPEND）.md")),
    ("07_データの更新と削除（UPDATE・DELETE）.md", include_str!("../docs/リファレンス/07_データの更新と削除（UPDATE・DELETE）.md")),
    ("08_前の行の値を使う（RECALL）.md", include_str!("../docs/リファレンス/08_前の行の値を使う（RECALL）.md")),
    ("10_ステップをまたいで値を使う（BIND）.md", include_str!("../docs/リファレンス/10_ステップをまたいで値を使う（BIND）.md")),
    ("11_速さとメモリ.md", include_str!("../docs/リファレンス/11_速さとメモリ.md")),
    ("12_S3のデータを読む・書く.md", include_str!("../docs/リファレンス/12_S3のデータを読む・書く.md")),
    ("13_フォルダに分けて置く（HIVE）.md", include_str!("../docs/リファレンス/13_フォルダに分けて置く（HIVE）.md")),
    ("14_CSVを読む・書く（CSV）.md", include_str!("../docs/リファレンス/14_CSVを読む・書く（CSV）.md")),
    ("15_Excelのファイルを読む（EXCEL）.md", include_str!("../docs/リファレンス/15_Excelのファイルを読む（EXCEL）.md")),
    ("16_データベースの表を読む・書く（ODBC）.md", include_str!("../docs/リファレンス/16_データベースの表を読む・書く（ODBC）.md")),
    ("17_日付や番号の並びを作る（sys）.md", include_str!("../docs/リファレンス/17_日付や番号の並びを作る（sys）.md")),
    ("18_自分で作る仮想データセット（vds）.md", include_str!("../docs/リファレンス/18_自分で作る仮想データセット（vds）.md")),
    ("19_文の埋め込み.md", include_str!("../docs/リファレンス/19_文の埋め込み.md")),
    ("19_文の埋め込み_はじめての例.md", include_str!("../docs/リファレンス/19_文の埋め込み_はじめての例.md")),
    ("20_実行したときの表示と起動のしかた.md", include_str!("../docs/リファレンス/20_実行したときの表示と起動のしかた.md")),
    ("21_ファイルを待って集計し続ける（LIVE）.md", include_str!("../docs/リファレンス/21_ファイルを待って集計し続ける（LIVE）.md")),
    ("22_AIに相談する.md", include_str!("../docs/リファレンス/22_AIに相談する.md")),
    ("23_繰り返しと書き方の決まり.md", include_str!("../docs/リファレンス/23_繰り返しと書き方の決まり.md")),
    ("24_sysの一覧.md", include_str!("../docs/リファレンス/24_sysの一覧.md")),
    ("25_YouTubeのデータを読む（youtube）.md", include_str!("../docs/リファレンス/25_YouTubeのデータを読む（youtube）.md")),
    ("26_WebAPIを定義して読む（api）.md", include_str!("../docs/リファレンス/26_WebAPIを定義して読む（api）.md")),
    ("09_変数の型と計算.md", include_str!("../docs/リファレンス/09_変数の型と計算.md")),
];

/// リファレンスの番号。中身が少しでも変われば変わる（相談の文にも入れ、古いリファレンスを渡したら AI が気づけるようにする）
pub fn reference_id() -> String {
    // FNV-1a（どの環境でも同じ値になる、簡単なハッシュ）
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for (file, text) in CHAPTERS {
        for b in file.bytes().chain(text.bytes().filter(|b| *b != b'\r')) {
            hash = (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
        }
    }
    format!("{:06x}", (hash ^ (hash >> 32)) & 0xff_ffff)
}

/// 今日の日付（保存するファイルの名前に使う。例: 2026-12-22）
pub fn today() -> String {
    chrono::Local::now().format("%Y-%m-%d").to_string()
}

/// リファレンスを1つの Markdown にまとめる
pub fn reference() -> String {
    let mut out = format!(
        "# ETL エンジンのリファレンス（番号 {}）\n\nETL エンジン {} の言語の書き方です。章ごとのファイルを1つにまとめています。\n",
        reference_id(),
        env!("CARGO_PKG_VERSION")
    );
    for (file, text) in CHAPTERS {
        out += &format!("\n<!-- ファイル: {file} -->\n\n{}\n", text.replace("\r\n", "\n").trim());
    }
    out
}

/// AI に渡す Markdown を作る
pub fn ask_markdown<'a>(src: &str, places: impl Into<Places<'a>>, ask: &Ask) -> String {
    let places = places.into();
    let src = src.replace("\r\n", "\n");
    let (toks, _) = lex(&src, src.len());
    let libs = libnames(&toks);
    let catalog = crate::language::catalog_for(&toks, places);
    let mut known = known_paths(&libs, places);
    known.extend((0..toks.len()).filter_map(|i| crate::language::csv_file_of(&toks[i..])).filter(|p| p.contains(['/', '\\'])).map(str::to_string));
    known.sort_by_key(|p| std::cmp::Reverse(p.len()));
    let clean = |text: &str| if ask.paths { text.to_string() } else { hide_paths(text, &known) };
    let shown = if ask.paths { src.clone() } else { hide_libnames(&src) };
    let mut withheld: Vec<String> = Vec::new();

    let request = ask.request.trim();
    let id = reference_id();
    let mut out = format!(
        "# ETL スクリプトの相談（形式 {FORMAT}）\n\n\
         言語の書き方は、一緒に渡す「リファレンス（番号 {id}）」に従ってください。SAS に似ていますが、別の言語です。\n\
         リファレンスが無いとき、または1行目の番号が {id} でないときは、書き方が古いので、答える前にそのことを知らせてください。\n\
         「渡していないもの」に書かれた内容は推測せず、必要なら質問してください。\n\n\
         ## 依頼\n{}\n\n## スクリプト\n{}\n\n## 構文の確認\n",
        if request.is_empty() { "（まだ書いていません）" } else { request },
        fenced("etl", &shown),
    );
    let problems = check(&src);
    if problems.is_empty() {
        out += "誤りはありません。\n";
    }
    for d in problems {
        out += &format!("- {}行目: {}\n", d.line, clean(&d.message));
    }

    if ask.columns {
        out += "\n## データセット\n";
        // フォルダが無い・S3 などで列を読めないライブラリのものも、落とさずに拾う
        let mut names: Vec<&str> = Vec::new();
        for (_, t) in &toks {
            let Lex::Word(w) = t else { continue };
            let Some((lib, member)) = w.split_once('.') else { continue };
            let is_library = catalog.has_library(lib) || lib.eq_ignore_ascii_case(crate::library::WORK) || libs.iter().any(|(n, _)| n.eq_ignore_ascii_case(lib));
            if is_library && !member.is_empty() && !names.iter().any(|n| n.eq_ignore_ascii_case(w)) {
                names.push(w);
            }
        }
        for e in &ask.extra {
            if !names.iter().any(|n| n.eq_ignore_ascii_case(e)) {
                names.push(e);
            }
        }
        // sys のものは、リファレンスに載っている
        names.retain(|n| !n.split('.').next().unwrap().eq_ignore_ascii_case(crate::sys_ds::SYS));
        out += if ask.extra.is_empty() { "スクリプトで使っているものだけです。\n" } else { "スクリプトで使っているものと、利用者が足したものです。\n" };
        let mut unknown = Vec::new();
        for name in names {
            let columns = catalog.columns(name);
            let args = catalog.virtual_args(name);
            if columns.is_empty() && args.is_none() {
                unknown.push(name);
                continue;
            }
            out += &format!("\n### {name}\n");
            if let Some(args) = args {
                let args: Vec<String> = args.iter().map(|a| a.name.clone()).collect();
                out += &format!("仮想データセット（.vds）です。引数: {}\n\n", if args.is_empty() { "なし".into() } else { args.join("、") });
            }
            out += "| 列 | 型 |\n|---|---|\n";
            for (column, ty) in columns {
                out += &format!("| {} | {} |\n", cell(&column), cell(&ty));
            }
        }
        if !unknown.is_empty() {
            out += &format!("\n列が分からないもの（まだ作られていない、読めないなど）: {}\n", unknown.join("、"));
        }
    } else {
        withheld.push("データセットの列の名前と型（利用者が渡さない設定にしています）".into());
    }

    if !ask.paths && shown != src {
        withheld.push(format!("`LIB` と `OUTPUT CSV` の場所（「{HIDDEN}」に置き換えています。書き換えの「前」に、この文を入れないでください）"));
    }
    let mut ran = false;
    for (title, what, text) in [("統計", "統計", ask.stats.as_deref().map(clean)), ("ログ", "ログ", ask.log.as_deref().map(clean)), ("パンドラの箱", "パンドラの箱", ask.pandora.as_deref().map(clean)), ("結果の表", "データの値", ask.values.clone())] {
        match text.as_deref().map(str::trim) {
            None => withheld.push(format!("{what}（利用者が渡さない設定にしています）")),
            Some("") => withheld.push(format!("{what}（まだ実行していません）")),
            Some(t) => {
                ran = true;
                // 統計と結果の表は Markdown なので、そのまま置く
                let body = match title {
                    "統計" => format!("{STATS_NOTE}{}\n\n{t}", if cfg!(debug_assertions) { SLOW_BUILD } else { "" }),
                    "結果の表" => t.to_string(),
                    _ => fenced("text", t),
                };
                out += &format!("\n## {title}\n{body}\n");
            }
        }
    }
    if ran && ask.stale {
        out += "\n実行した後にスクリプトが変わっているので、上の実行の記録は、今のスクリプトのものではありません。\n";
    }

    out += "\n## 渡していないもの\n";
    if withheld.is_empty() {
        out += "ありません。\n";
    }
    for w in withheld {
        out += &format!("- {w}\n");
    }
    out += "\n## 返してほしい形\n\
            説明は Markdown で書いてください。\n\
            スクリプトを直すときは、変える部分だけを次の形で書いてください。「前」は元のスクリプトと一字一句同じにし、1か所に決まる長さにしてください。スクリプトの最後に新しく足すときは、「前」を空にしてください。\n\n\
            ```書き換え\n<<<<<<< 前\n（元の文）\n=======\n（新しい文）\n>>>>>>> 後\n```\n";
    out
}

/// ``` で囲む。中に同じ印があれば、囲みのほうを長くする
fn fenced(lang: &str, text: &str) -> String {
    let longest = text.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(3.max(longest + 1));
    format!("{fence}{lang}\n{}\n{fence}", text.trim_end())
}

/// Markdown の表の1マス
fn cell(s: &str) -> String {
    s.replace('|', "\\|").replace(['\r', '\n'], " ")
}

/// スクリプトの LIB の場所を隠す（書きかけで引用符が閉じていないものも）
fn hide_libnames(src: &str) -> String {
    let (toks, open) = lex(src, src.len());
    let mut ranges = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        // OUTPUT CSV 'ファイル' の場所
        if crate::language::csv_file_of(&toks[i..]).is_some() {
            let from = toks[i + 2].0;
            ranges.push((from, string_end(src, from)));
            continue;
        }
        let starts = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(_), Some((name_at, _))) = (starts, t, crate::language::library_stmt(&toks, i)) else { continue };
        let Some((at, Lex::Word(name))) = toks.get(name_at) else { continue };
        match toks.get(name_at + 1) {
            Some((from, Lex::Str(_))) => ranges.push((*from, string_end(src, *from))),
            None if open => {
                let from = at + name.len();
                ranges.push((from, src[from..].find('\n').map_or(src.len(), |p| from + p)));
            }
            _ => {}
        }
    }
    let mut out = src.to_string();
    for (from, to) in ranges.into_iter().rev() {
        out.replace_range(from..to, &format!("{}'{HIDDEN}'", if src[from..].starts_with(['\'', '"']) { "" } else { " " }));
    }
    out
}

/// from の引用符で始まる文字列の終わり（閉じる引用符の次。2つ重ねは引用符そのもの）
fn string_end(src: &str, from: usize) -> usize {
    let q = src.as_bytes()[from];
    let bytes = src.as_bytes();
    let mut i = from + 1;
    while i < bytes.len() {
        if bytes[i] == q {
            if bytes.get(i + 1) != Some(&q) {
                return i + 1;
            }
            i += 1;
        }
        i += 1;
    }
    src.len()
}

/// ログなどに出てくるかもしれない場所（長い順）
fn known_paths(libs: &[(String, String)], places: Places<'_>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (_, path) in libs {
        out.push(places.base.join(path).to_string_lossy().into());
        out.push(path.clone());
    }
    out.push(places.base.to_string_lossy().into());
    out.extend(places.work.map(|w| w.to_string_lossy().into()));
    out.extend(["USERPROFILE", "HOME"].iter().filter_map(|v| std::env::var(v).ok()));
    // 「data」のような短い相対パスは、ふつうの言葉まで消してしまうので、区切りのあるものだけ
    out.retain(|p| p.len() > 3 && p.contains(['/', '\\']));
    out.sort_by_key(|p| std::cmp::Reverse(p.len()));
    out
}

/// 文の中のファイルの場所を隠す
fn hide_paths(text: &str, known: &[String]) -> String {
    let mut text = text.to_string();
    for p in known {
        for p in [p.clone(), p.replace('/', "\\"), p.replace('\\', "/")] {
            text = text.replace(&p, HIDDEN);
        }
    }
    // 残った「C:\…」の形
    let mut out = String::new();
    let mut rest = text.as_str();
    while let Some(p) = rest.find([':']) {
        let drive = rest[..p].chars().last().filter(char::is_ascii_alphabetic);
        let alone = !rest[..p].chars().rev().nth(1).is_some_and(|c| c.is_ascii_alphanumeric());
        if drive.is_some() && alone && rest[p + 1..].starts_with(['\\', '/']) {
            out += &rest[..p - 1];
            out += HIDDEN;
            let end = rest[p..].find(|c: char| c.is_whitespace() || "'\"（）()「」、,;*?<>|".contains(c)).map_or(rest.len(), |e| p + e);
            rest = &rest[end..];
        } else {
            out += &rest[..=p];
            rest = &rest[p + 1..];
        }
    }
    out + rest
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn md(src: &str, ask: Ask) -> String {
        ask_markdown(src, Path::new(r"C:\会社\案件"), &ask)
    }

    #[test]
    fn 最初の設定では場所も値も渡さない() {
        let src = "LIB a 'C:\\会社\\it''s';\nLIB b \"D:\\秘密\";\nSTREAM a.x;\nRUN;\n";
        let out = md(src, Ask { columns: true, ..Ask::default() });
        assert!(!out.contains("会社") && !out.contains("秘密") && !out.contains("it''s"), "{out}");
        assert!(out.contains("LIB a '（場所は省略）';\nLIB b '（場所は省略）';\nSTREAM a.x;"), "{out}");
        for w in ["統計", "ログ", "パンドラの箱", "データの値"] {
            assert!(out.contains(&format!("- {w}（利用者が渡さない設定にしています）")), "{out}");
        }
        assert!(out.contains("列が分からないもの（まだ作られていない、読めないなど）: a.x"), "{out}");
        // 渡すと決めたら、そのまま
        assert!(md(src, Ask { paths: true, ..Ask::default() }).contains(src));
        // 書きかけで引用符が閉じていない
        let out = md("LIB a 'C:\\秘密\\x;\nSTREAM a.x;\nRUN;\n", Ask::default());
        assert!(!out.contains("秘密") && out.contains("STREAM a.x;"), "{out}");
    }

    #[test]
    fn output_csv_の場所も隠す() {
        let src = "STREAM a.x;\n   IF b = 1 THEN OUTPUT CSV '秘密/案件.csv' encoding=sjis;\nRUN;";
        let out = md(src, Ask { log: Some("OUTPUT CSV '秘密/案件.csv': 3 行書き込み".into()), ..Ask::default() });
        assert!(!out.contains("秘密") && out.contains("OUTPUT CSV '（場所は省略）' encoding=sjis;") && out.contains("OUTPUT CSV '（場所は省略）': 3 行"), "{out}");
        assert!(md(src, Ask { paths: true, ..Ask::default() }).contains(src));
    }

    #[test]
    fn ログの中の場所も隠す() {
        let log = r"エラー: C:\会社\案件\data\x.parquet を開けません。D:\別の所\y.csv（10:30）と https://example.com は 1:2".to_string();
        let out = md("LIB a 'data';", Ask { log: Some(log.clone()), pandora: Some(String::new()), stale: true, ..Ask::default() });
        assert!(out.contains(r"エラー: （場所は省略）\x.parquet を開けません。（場所は省略）（10:30）と https://example.com は 1:2"), "{out}");
        assert!(out.contains("- パンドラの箱（まだ実行していません）") && out.contains("今のスクリプトのものではありません"), "{out}");
        assert!(md("", Ask { log: Some(log.clone()), paths: true, ..Ask::default() }).contains(&log));
    }

    #[test]
    fn 統計の数値を渡す() {
        let out = md("STREAM a.x;\nRUN;", Ask { stats: Some("### ステップ 1\n- 1行目 STREAM a.x\n  - 読込行数: 5 行\n".into()), stale: true, ..Ask::default() });
        assert!(out.contains("\n## 統計\n最後の実行の、文ごとの数値です。"), "{out}");
        assert!(out.contains("\n\n### ステップ 1\n- 1行目 STREAM a.x\n  - 読込行数: 5 行\n\n実行した後に"), "{out}");
        assert!(!out.contains("- 統計（"), "{out}");
    }

    #[test]
    fn 囲みの印が中にあっても壊れない() {
        assert_eq!(fenced("etl", "/* ``` */\n"), "````etl\n/* ``` */\n````");
        assert_eq!(cell("a|b"), "a\\|b");
    }

    /// エディタの説明（syntax_docs）が案内する章・節が、リファレンスにあること
    #[test]
    fn 説明が案内する節はリファレンスにある() {
        use crate::syntax_docs::{FUNCTIONS, KEYWORDS, OPTIONS};
        let heads: Vec<&str> = CHAPTERS.iter().flat_map(|(_, text)| text.lines()).filter(|l| l.starts_with('#')).collect();
        for (word, _, _, places) in KEYWORDS.iter().chain(OPTIONS).chain(FUNCTIONS) {
            for place in places.split('・') {
                let head = if place.contains('.') { format!("## {place} ") } else { format!("# {place}章 ") };
                assert!(heads.iter().any(|h| h.starts_with(&head)), "{word}: リファレンスに {place} がありません");
            }
        }
    }

    #[test]
    fn リファレンスには全部の章が入る() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/リファレンス");
        let mut files: Vec<String> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect();
        let mut chapters: Vec<String> = CHAPTERS.iter().map(|(f, _)| f.to_string()).collect();
        files.sort();
        chapters.sort();
        assert_eq!(files, chapters);
        assert!(reference().contains("# 22章"));
        // 相談の文とリファレンスの1行目に、同じ番号が入る
        let id = reference_id();
        assert!(id.len() == 6 && reference().lines().next().unwrap().contains(&format!("（番号 {id}）")), "{id}");
        assert!(md("", Ask::default()).contains(&format!("「リファレンス（番号 {id}）」")));
    }
}
