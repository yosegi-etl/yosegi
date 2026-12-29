//! 言語の情報（エディタの色分け・補完などに使う「言語サービス」の入口。ui/ のエディタが呼ぶ）。
//! 一覧は構文解析（parser.rs）・関数（expr.rs）と同じ語を並べる。構文解析のキーワードとずれないことはテストで確かめる

/// 文の形を作るキーワード（大文字小文字は区別しない）
pub const KEYWORDS: &[&str] = &[
    "ROOT", "LIB", "STREAM", "RUN", "LIVE", "LOOKUP", "FOREACH", "IN", "OF", "DO", "END", "IF", "THEN", "ELSE", "AND", "OR", "NOT", "IS",
    "NULL", "OUTPUT", "APPEND", "INSERT", "MODIFY", "UPDATE", "DELETE", "ERASE", "GROUPBY", "RECALL", "DATASET", "BIND",
    "LIB_W", "LIB_A", "CSV", "CSV_A", "CSV_W", "ODBC", "ODBC_A", "ODBC_W", "HIVE", "HIVE_A", "HIVE_W", "EXCEL",
    // 短い形（parser::SHORT_KEYWORDS）
    "STRM", "OUTP", "LKUP", "FORE", "APND", "UPDT", "DELT", "ERAS", "RECL", "MDFY", "GPBY",
];

/// 文のオプションの名前（keep= のように = を付けて書く。LIB の anonymous だけは = を付けない）
pub const OPTIONS: &[&str] = &[
    // STREAM・LOOKUP・データセット
    "keep", "drop", "where", "key", "sortkey", "in", "rows", "firstrow", "search", "filename", "rownum", "parallel",
    // RECALL
    "conflict",
    // LIVE
    "interval",
    // LIB（S3）
    "region", "anonymous", "endpoint",
];

/// 型の名前（.vds の DATASET・.ysgio の CSV の列の宣言に書く。英語・日本語のどちらでもよい）
pub const TYPES: &[&str] = &["int", "float", "str", "bool", "date", "datetime", "整数", "実数", "文字列", "真偽値", "日付", "日時"];

/// GROUPBY の集計（GROUPBY 結果 key=月 sum=数量; のように、オプションの形で書く）
pub const AGGREGATES: &[&str] = &["sum", "min", "max", "mean"];

/// 式で使える関数の名前（リファレンス 9章の表の順）
pub fn functions() -> Vec<&'static str> {
    crate::expr::FUNC_NAMES.split(", ").collect()
}

/// エディタに出す誤り（行・桁は 1 から。桁は UTF-16 の単位で数える：Monaco などのエディタの数え方）
#[derive(Debug, Clone, PartialEq)]
pub struct Diagnostic {
    pub line: usize,
    /// 誤りの始まりの桁
    pub col: usize,
    /// 誤りの終わりの桁（この桁の手前まで）
    pub end_col: usize,
    pub message: String,
    /// 注意（実行はできる）なら true、誤り（実行できない）なら false
    pub warning: bool,
}

/// スクリプトを確かめ、構文の誤りと注意を返す（データは開かない。行の順）。
/// - 構文の誤りは、ステップごとに最初の1つ（ほかのステップが書きかけでも、それぞれの誤りを出す）
/// - 注意: このスクリプトの前のステップが書き出さない work のデータセットを読んでいる
pub fn check(src: &str) -> Vec<Diagnostic> {
    use crate::parser::parse_script;
    let mut out: Vec<Diagnostic> = Vec::new();
    let mut add = |d: Diagnostic| {
        if !out.contains(&d) {
            out.push(d);
        }
    };
    // 全体（ステップの外の誤りも見つかる）
    if let Err(e) = parse_script(src) {
        add(diagnostic_at(src, e.line, e.col, e.message));
    }
    // ステップごと。ここまでのステップが書き出す work のデータセット（どれかが書きかけなら、分からないので注意は出さない）
    let mut written: Vec<String> = Vec::new();
    let mut unknown = false;
    for n in 1..=steps(src).len() {
        let Some(one) = step_source(src, n, n) else { continue };
        match crate::parser::parse_script(&one) {
            Err(e) => {
                add(diagnostic_at(src, e.line, e.col, e.message));
                unknown = true;
            }
            Ok(script) => {
                for program in &script.steps {
                    let (reads, writes) = work_use(&program.stream);
                    if !unknown {
                        for (line, name, member) in reads {
                            if !written.contains(&member) {
                                add(work_warning(src, line, &name));
                            }
                        }
                    }
                    written.extend(writes);
                }
            }
        }
    }
    out.sort_by_key(|d| (d.line, d.col));
    out
}

/// work のデータセットなら、そのデータセット名（小文字にそろえる）。1レベルの名前は work
fn work_member(name: &str) -> Option<String> {
    if crate::parser::bind_dataset(name).is_some() || name.eq_ignore_ascii_case("_NULL_") {
        return None;
    }
    match name.split_once('.') {
        Some((lib, member)) => lib.eq_ignore_ascii_case("work").then(|| member.to_lowercase()),
        None => Some(name.to_lowercase()),
    }
}

/// ステップが読む work のデータセット（行, 書いたとおりの名前, そろえた名前）と、書き出す work のデータセット。
/// バインド変数は、何を読むかが決まらないので入れない
fn work_use(stream: &crate::parser::Stream) -> (Vec<(usize, String, String)>, Vec<String>) {
    let (reads, writes) = dataset_use(stream);
    let reads = reads.into_iter().filter(|r| r.exact).filter_map(|r| work_member(&r.name).map(|m| (r.line, r.name, m))).collect();
    (reads, writes.iter().filter_map(|w| work_member(&w.name)).collect())
}

/// ステップがデータセットを読む所1つ
#[derive(Debug, Clone, PartialEq)]
pub struct FlowRead {
    /// 書いたとおりの名前（並びの書き方なら、その指定）
    pub name: String,
    /// stream（入力）/ lookup / foreach
    pub how: &'static str,
    pub line: usize,
    /// 1つのデータセットの名前か（並びの書き方・バインド変数なら false）
    pub exact: bool,
}

/// ステップがデータセットを書く所1つ
#[derive(Debug, Clone, PartialEq)]
pub struct FlowWrite {
    pub name: String,
    pub line: usize,
    /// GROUPBY …（集計）か
    pub group_by: bool,
}

/// ステップが読むデータセットと、書き出すデータセット（書いた順。_NULL_ は入れない）
fn dataset_use(stream: &crate::parser::Stream) -> (Vec<FlowRead>, Vec<FlowWrite>) {
    use crate::parser::{walk_stmts, DatasetItem, Stmt};
    let mut reads = Vec::new();
    let mut writes = Vec::new();
    // 行を足すステップ（APPEND データセット;）は、足す先を読まない（書くだけ）
    for item in stream.datasets.iter().filter(|_| !stream.append) {
        let exact = matches!(item, DatasetItem::Name(n) if crate::parser::bind_dataset(n).is_none());
        reads.push(FlowRead { name: item.text(), how: "stream", line: stream.line, exact });
    }
    let mut stmts = Vec::new();
    walk_stmts(&stream.body, &mut stmts);
    for stmt in stmts {
        match stmt {
            Stmt::Lookup(spec) => reads.push(FlowRead { name: spec.dataset.clone(), how: "lookup", line: spec.line, exact: crate::parser::bind_dataset(&spec.dataset).is_none() }),
            Stmt::ForEach(f) => reads.push(FlowRead { name: f.spec.dataset.clone(), how: "foreach", line: f.spec.line, exact: crate::parser::bind_dataset(&f.spec.dataset).is_none() }),
            Stmt::Output(o) => {
                if let Some(out) = o.out.as_deref().filter(|n| !n.eq_ignore_ascii_case("_NULL_")) {
                    writes.push(FlowWrite { name: out.to_string(), line: o.line, group_by: false });
                }
            }
            Stmt::GroupBy(g) if !g.out.eq_ignore_ascii_case("_NULL_") => writes.push(FlowWrite { name: g.out.clone(), line: g.line, group_by: true }),
            _ => {}
        }
    }
    (reads, writes)
}

/// フローの図のステップ1つ
#[derive(Debug, Clone, PartialEq)]
pub struct FlowStep {
    /// 何番目のステップか（1 から）
    pub number: usize,
    /// STREAM の行
    pub line: usize,
    pub reads: Vec<FlowRead>,
    pub writes: Vec<FlowWrite>,
    /// LIVE; で閉じた（動き続ける）ステップか
    pub live: bool,
    /// 書きかけで読めなかった（読む・書くデータセットは分からない）
    pub broken: bool,
    /// 行を足すステップ（APPEND データセット;）なら、足す先
    pub append: Option<String>,
}

/// スクリプトの、ステップごとの読むデータセットと書くデータセット（フローの図。データは開かない）。
/// 1レベルの名前は work.名前 にそろえる。書きかけのステップは broken にして、ほかのステップは出す
pub fn flow(src: &str) -> Vec<FlowStep> {
    // データセット型のバインド変数も同じ（@対象 は work.@対象）
    let full = |name: String| if name.contains('.') { name } else { format!("work.{name}") };
    let places = steps(src);
    let mut out = Vec::new();
    for (i, place) in places.iter().enumerate() {
        let number = i + 1;
        let parsed = step_source(src, number, number).and_then(|one| crate::parser::parse_script(&one).ok());
        let Some(program) = parsed.as_ref().and_then(|s| s.steps.first()) else {
            out.push(FlowStep { number, line: place.line, reads: Vec::new(), writes: Vec::new(), live: false, broken: true, append: None });
            continue;
        };
        let (mut reads, mut writes) = dataset_use(&program.stream);
        for r in &mut reads {
            r.name = full(std::mem::take(&mut r.name));
        }
        for w in &mut writes {
            w.name = full(std::mem::take(&mut w.name));
        }
        let append = program.stream.append.then(|| program.stream.dataset.clone());
        out.push(FlowStep { number, line: place.line, reads, writes, live: program.stream.live.is_some(), broken: false, append });
    }
    out
}

/// この PC から読むシステム仮想データセット（sys.env・sys.file・sys.process など）の中身が入りうるステップの番号（1 から）。
/// 「AI に相談」で、このステップの結果・記録を渡さないために使う（利用者の決定: sys は外す。決まりはリファレンス 17.4 に書く）。
/// 計算だけで作るもの（日付・時刻と sys.for。SysDs::calculated）は、この PC の中身が入らないので数えない
/// （数えると、sys.for で試しのデータを作るスクリプトは、どのステップも相談できなくなる。私の判断）。sys に無い名前は、数える。
/// データは開かず、スクリプトを読むだけで決める。迷う所は、入りうるほうに倒す:
/// - それを読むステップ（STREAM・LOOKUP・FOREACH）と、そのステップが書いたデータセットを読むステップ（その先も同じ）
/// - 入りうるステップがバインド変数に値を入れたら、その後のステップは全部（値が式に入るため）
/// - スクリプトにそれがあるとき、データセット型のバインド変数（@名前）を読む・書くステップは、指す先が分からないので入りうるとする
pub fn sys_steps(src: &str) -> Vec<usize> {
    let prefix = format!("{}.", crate::sys_ds::SYS);
    let is_sys = |name: &str| name.to_lowercase().starts_with(&prefix) && !matches!(crate::sys_ds::resolve_sys(name), Ok(Some(ds)) if ds.calculated());
    // スクリプトのどこにも無ければ、どれも入らない（sys. に続く名前を拾って確かめる。注釈や文字列の中のものも数える）
    let lower = src.to_lowercase();
    let found = lower.match_indices(&prefix).any(|(at, _)| {
        let boundary = lower[..at].chars().next_back().is_none_or(|c| !(c.is_alphanumeric() || c == '_'));
        let name: String = lower[at + prefix.len()..].chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
        boundary && is_sys(&format!("{prefix}{name}"))
    });
    if !found {
        return Vec::new();
    }
    let mut tainted: Vec<String> = Vec::new(); // 中身が入りうるデータセット（小文字）
    let mut all_after = false; // ここから後のステップは全部
    let mut out = Vec::new();
    for step in flow(src) {
        if step.broken {
            continue; // 書きかけのステップは動かない
        }
        let reads = |name: &str| is_sys(name) || crate::parser::bind_dataset(name).is_some() || tainted.contains(&name.to_lowercase());
        if !(all_after || step.reads.iter().any(|r| reads(&r.name))) {
            continue;
        }
        out.push(step.number);
        for w in &step.writes {
            if crate::parser::bind_dataset(&w.name).is_some() {
                all_after = true; // どこに書いたか分からない
            } else if !tainted.contains(&w.name.to_lowercase()) {
                tainted.push(w.name.to_lowercase());
            }
        }
        // バインド変数に値を入れるステップか
        let parsed = step_source(src, step.number, step.number).and_then(|one| crate::parser::parse_script(&one).ok());
        if let Some(program) = parsed.as_ref().and_then(|s| s.steps.first()) {
            let mut stmts = Vec::new();
            crate::parser::walk_stmts(&program.stream.body, &mut stmts);
            all_after |= stmts.iter().any(|s| matches!(s, crate::parser::Stmt::Output(o) if o.out.as_deref().is_some_and(|out| crate::parser::bind_member(out).is_some())));
        }
    }
    out
}

/// 「前のステップが書き出さない work のデータセットを読んでいる」の注意。波線は、その行のデータセット名に引く
fn work_warning(src: &str, line: usize, name: &str) -> Diagnostic {
    let text = src.strip_prefix('\u{feff}').unwrap_or(src).split('\n').nth(line - 1).unwrap_or("").trim_end_matches('\r');
    let utf16 = |s: &str| s.encode_utf16().count() + 1;
    let (col, end_col) = match text.find(name) {
        Some(at) => (utf16(&text[..at]), utf16(&text[..at + name.len()])),
        None => (utf16(&text[..text.len() - text.trim_start().len()]), utf16(text).max(2)),
    };
    let shown = if name.contains('.') { name.to_string() } else { format!("work.{name}") };
    Diagnostic {
        line,
        col,
        end_col,
        message: format!(
            "{shown} は、このスクリプトの前のステップでは書き出していません。前の実行で work に残ったデータセットを読むことになります（「実行前に work を空にする」のときや、コマンドで実行したときは、見つからずエラーになります）"
        ),
        warning: true,
    }
}

/// 構文解析の位置（行と、文字を1つずつ数えた桁）から、波線を引く範囲を決める。
/// 範囲はその位置の語（空白・記号の手前まで）。行の終わりより後なら、行の終わりの1文字分
fn diagnostic_at(src: &str, line: usize, col: usize, message: String) -> Diagnostic {
    // 構文解析と同じく、先頭の BOM は数えない
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    let text = src.split('\n').nth(line - 1).unwrap_or("").trim_end_matches('\r');
    let chars: Vec<char> = text.chars().collect();
    let utf16 = |n: usize| chars.iter().take(n).map(|c| c.len_utf16()).sum::<usize>() + 1;
    let start = (col - 1).min(chars.len());
    let is_break = |c: char| c.is_whitespace() || ";=,'\"+-*/()<>^|".contains(c);
    let mut end = start;
    while end < chars.len() && !is_break(chars[end]) {
        end += 1;
    }
    // 記号1つ・行の終わりでも、少なくとも1文字分に線を引く
    let (col, end_col) = if end > start { (utf16(start), utf16(end)) } else if start < chars.len() { (utf16(start), utf16(start + 1)) } else { (utf16(start), utf16(start) + 1) };
    Diagnostic { line, col, end_col, message, warning: false }
}

/// 補完の候補の種類
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CompletionKind {
    Keyword,
    Option,
    Function,
    Type,
    /// スクリプトの中に出てくる名前（変数など）
    Name,
    /// ライブラリのデータセット（lib. の後）
    Dataset,
    /// データセットの列
    Column,
}

/// 補完の候補
#[derive(Debug, Clone, PartialEq)]
pub struct Completion {
    /// 候補の一覧に出す文字
    pub label: String,
    pub kind: CompletionKind,
    /// 選んだときに入れる文字。$0 は入れた後のカーソルの位置（Monaco・VS Code のスニペットの書き方）
    pub insert: String,
    /// 候補の横に出す説明
    pub detail: String,
    /// 並べる順（小さいほど上）
    pub order: u8,
}

/// 単語の区切りになる文字（字句解析と同じ。. は lib.member のように単語の中に入る）
pub(crate) fn is_word_break(c: char) -> bool {
    c.is_whitespace() || ";=,'\"+-*/()<>^|".contains(c)
}

/// 行（1から）と桁（1から、UTF-16 の単位）を、文字列の中の位置（バイト）に直す。範囲の外なら端に寄せる
pub(crate) fn offset_of(src: &str, line: usize, col: usize) -> usize {
    let mut offset = 0;
    for (i, text) in src.split_inclusive('\n').enumerate() {
        if i + 1 == line {
            let mut units = 1;
            for (b, c) in text.char_indices() {
                if units >= col || c == '\n' || c == '\r' {
                    return offset + b;
                }
                units += c.len_utf16();
            }
            return offset + text.trim_end_matches(['\n', '\r']).len();
        }
        offset += text.len();
    }
    src.len()
}

/// 書きかけのスクリプトを読むための、ゆるい字句（エラーにしない）
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Lex<'a> {
    Word(&'a str),
    /// 引用符で囲まれた文字列（中身。2つ重ねの引用符は1つに戻す）
    Str(String),
    /// 記号1文字（; = ( など）
    Sym(char),
}

/// until より前を字句に分ける（それぞれの始まりの位置付き）。
/// until が注釈・文字列の中なら、2つ目の値が true（そこまでの字句を返す）
pub(crate) fn lex(src: &str, until: usize) -> (Vec<(usize, Lex<'_>)>, bool) {
    let mut out = Vec::new();
    let bytes = src.as_bytes();
    let mut i = 0;
    let mut start: Option<usize> = None;
    while i < until {
        let c = src[i..].chars().next().unwrap();
        if !is_word_break(c) {
            start.get_or_insert(i);
            i += c.len_utf8();
            continue;
        }
        if let Some(st) = start.take() {
            out.push((st, Lex::Word(&src[st..i])));
        }
        if c == '/' && bytes.get(i + 1) == Some(&b'*') {
            // 注釈: */ まで飛ばす。カーソルまでに閉じていなければ、注釈の中
            match src[i + 2..].find("*/") {
                Some(p) if i + 2 + p + 2 <= until => i = i + 2 + p + 2,
                _ => return (out, true),
            }
            continue;
        }
        if c == '\'' || c == '"' {
            // 文字列: 同じ引用符まで飛ばす（2つ重ねは引用符そのもの）。カーソルまでに閉じていなければ、文字列の中
            let mut j = i + 1;
            loop {
                match src[j..].find(c) {
                    Some(p) => {
                        j += p + 1;
                        if bytes.get(j) == Some(&(c as u8)) {
                            j += 1;
                            continue;
                        }
                        break;
                    }
                    None => return (out, true),
                }
            }
            if j > until {
                return (out, true);
            }
            let q = c.to_string();
            out.push((i, Lex::Str(src[i + 1..j - 1].replace(&q.repeat(2), &q))));
            i = j;
            continue;
        }
        if !c.is_whitespace() {
            out.push((i, Lex::Sym(c)));
        }
        i += c.len_utf8();
    }
    if let Some(st) = start {
        out.push((st, Lex::Word(&src[st..until.max(st)])));
    }
    (out, false)
}

/// 注釈・文字列の外にある単語を、出てくる順に集める（until より前だけ。単語の位置も返す）
fn words(src: &str, until: usize) -> (Vec<(usize, &str)>, bool) {
    let (toks, inside) = lex(src, until);
    (toks.into_iter().filter_map(|(st, t)| if let Lex::Word(w) = t { Some((st, w)) } else { None }).collect(), inside)
}

/// データを探す場所
#[derive(Clone, Copy)]
pub struct Places<'a> {
    /// LIB の相対パスの基準のフォルダ
    pub base: &'a std::path::Path,
    /// 前の実行の work のフォルダ（エディタが残しているもの。無ければ None）
    pub work: Option<&'a std::path::Path>,
}

impl<'a> From<&'a std::path::Path> for Places<'a> {
    fn from(base: &'a std::path::Path) -> Self {
        Places { base, work: None }
    }
}

pub(crate) fn catalog_for(toks: &[(usize, Lex<'_>)], places: Places<'_>) -> crate::catalog::Catalog {
    crate::catalog::Catalog::with_work(&libnames(toks), &csv_libs(toks), &odbc_libs(toks), &hive_libs(toks), places.base, places.work)
}

/// ステップ（STREAM ... RUN;）の場所
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepPlace {
    /// STREAM の行（1 から）
    pub line: usize,
    /// ソースの中の範囲（バイト）。STREAM から、RUN; / LIVE; まで（閉じ忘れなら次のステップの手前まで）
    pub range: std::ops::Range<usize>,
}

/// スクリプトのステップを、書いた順に返す。書きかけで構文に誤りがあっても、文の頭の STREAM を拾う
pub fn steps(src: &str) -> Vec<StepPlace> {
    let (toks, _) = lex(src, src.len());
    let mut out: Vec<StepPlace> = Vec::new();
    let mut open = false; // 閉じていないステップがある
    for (st, end, word) in statements(&toks, src.len()) {
        let is = |k: &str| crate::parser::same_keyword(word, k);
        // ステップの頭: STREAM か、ステップの外に書いた APPEND データセット;（行を足すステップ。ステップの中の APPEND は、出力の文）
        if is("STREAM") || (!open && is("APPEND")) {
            let line = src[..st].matches('\n').count() + 1;
            out.push(StepPlace { line, range: st..end });
            open = true;
        } else if word == LIB_STMT {
            open = false;
        } else if open {
            out.last_mut().unwrap().range.end = end;
            open = !is("RUN") && !is("LIVE");
        }
    }
    out
}

/// statements が、ライブラリの文の「最初の単語」として返す印（単語にはならない形にして、lib という名前の変数への代入と区別する）
const LIB_STMT: &str = "<ライブラリの文>";

/// 文ごとの (始まり, 終わり（; の後ろ。無ければ末尾）, 最初の単語。ライブラリの文は LIB_STMT)
fn statements<'a>(toks: &[(usize, Lex<'a>)], len: usize) -> Vec<(usize, usize, &'a str)> {
    toks.split_inclusive(|(_, t)| *t == Lex::Sym(';'))
        .map(|stmt| {
            // ライブラリの文は、頭がどれ（LIB・LIB_W・CSV・ODBC…）でも、同じ印で返す
            let word = if library_stmt(stmt, 0).is_some() {
                LIB_STMT
            } else if let Lex::Word(w) = stmt[0].1 {
                w
            } else {
                ""
            };
            let end = match stmt[stmt.len() - 1] {
                (st, Lex::Sym(';')) => st + 1,
                _ => len,
            };
            (stmt[0].0, end, word)
        })
        .collect()
}

/// first〜last 番目（1 から）のステップと、それより前の LIB・バインド変数の宣言だけを残したスクリプト。
/// ほかは空白に置き換えるので、行と桁は元のまま（誤りの位置がずれない）。ほかのステップが書きかけでも実行できる。
/// その番号のステップが無ければ None
pub fn step_source(src: &str, first: usize, last: usize) -> Option<String> {
    let steps = steps(src);
    let picked = steps.get(first.checked_sub(1)?..last)?;
    let end = picked.last()?.range.end;
    let (toks, _) = lex(src, src.len());
    // ステップの外の文（LIB と、バインド変数の宣言の BIND）は残す。ステップの中の BIND は、そのステップと一緒に残る
    let outside = |st: usize, w: &str| {
        w.eq_ignore_ascii_case("ROOT") || *w == *LIB_STMT || (w.eq_ignore_ascii_case("BIND") && !steps.iter().any(|s| s.range.contains(&st)))
    };
    let mut keep: Vec<std::ops::Range<usize>> =
        statements(&toks, src.len()).into_iter().filter(|(st, _, w)| *st < end && outside(*st, w)).map(|(st, en, _)| st..en).collect();
    keep.extend(picked.iter().map(|s| s.range.clone()));
    Some(
        src.char_indices()
            .map(|(i, c)| if c == '\n' || c == '\r' || keep.iter().any(|r| r.contains(&i)) { c } else { ' ' })
            .collect(),
    )
}

/// スクリプトの LIB 文の (名前, 場所)。書きかけで構文に誤りがあっても、文の頭の `LIB 名前 '場所'` を拾う
/// スクリプトの最初の ROOT 'フォルダ'; のフォルダ（LIB の相対パスの基準。書いたとおり）。無ければ None
pub fn root(src: &str) -> Option<String> {
    root_of(&lex(src, src.len()).0)
}

/// 並びの頭が OUTPUT CSV 'ファイル' なら、そのファイル（書いたとおり）
pub(crate) fn csv_file_of<'t>(toks: &'t [(usize, Lex<'_>)]) -> Option<&'t str> {
    match (toks.first(), toks.get(1), toks.get(2)) {
        (Some((_, Lex::Word(o))), Some((_, Lex::Word(c))), Some((_, Lex::Str(path)))) if crate::parser::same_keyword(o, "OUTPUT") && c.eq_ignore_ascii_case("CSV") => Some(path),
        _ => None,
    }
}

/// OUTPUT CSV の出力先 target（CSV 'ファイル' オプション…）のファイルの場所（ROOT のフォルダを付けたもの）
pub fn csv_file_path(src: &str, target: &str) -> Option<String> {
    let text = format!("OUTPUT {target}");
    let toks = lex(&text, text.len()).0;
    csv_file_of(&toks).map(|p| crate::parser::under_root(root(src).as_deref(), p.trim()))
}

fn root_of(toks: &[(usize, Lex<'_>)]) -> Option<String> {
    match (toks.first(), toks.get(1)) {
        (Some((_, Lex::Word(w))), Some((_, Lex::Str(path)))) if w.eq_ignore_ascii_case("ROOT") && !path.trim().is_empty() && !path.contains("://") => Some(path.clone()),
        _ => None,
    }
}

/// start から始まる、引用符で囲んだ所の終わり（同じ引用符を2つ続けたものは、中の引用符）
fn quoted_end(src: &str, start: usize) -> usize {
    let quote = src[start..].chars().next().unwrap_or('\'');
    let mut chars = src[start + quote.len_utf8()..].char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        if c == quote {
            if chars.peek().is_some_and(|(_, next)| *next == quote) {
                chars.next();
            } else {
                return start + quote.len_utf8() + i + c.len_utf8();
            }
        }
    }
    src.len()
}

/// スクリプトの ROOT のフォルダを folder にしたスクリプト。ROOT の文があれば、そのフォルダだけを書き換え、無ければ、いちばん最初に足す。
/// フォルダの区切りは / にそろえる（\ でも読めるが、見本と同じ書き方にする）
pub fn with_root(src: &str, folder: &str) -> String {
    let folder = folder.replace('\\', "/");
    let quoted = if folder.contains('\'') { format!("\"{folder}\"") } else { format!("'{folder}'") };
    let (toks, _) = lex(src, src.len());
    if let (Some((_, Lex::Word(w))), Some((start, Lex::Str(_)))) = (toks.first(), toks.get(1)) {
        if w.eq_ignore_ascii_case("ROOT") {
            return format!("{}{quoted}{}", &src[..*start], &src[quoted_end(src, *start)..]);
        }
    }
    let newline = if src.contains("\r\n") { "\r\n" } else { "\n" };
    let (bom, rest) = src.strip_prefix('\u{feff}').map_or(("", src), |rest| ("\u{feff}", rest));
    format!("{bom}ROOT {quoted};{newline}{rest}")
}

/// スクリプトに、ライブラリの文 statement を差し込んだスクリプト（エディタの「インポート設定の追加」）。
/// 差し込む所は、今あるライブラリの文（と ROOT の文）のうち最後のものの、次の行。どちらも無ければ、いちばん最初
pub fn with_library(src: &str, statement: &str) -> String {
    let newline = if src.contains("\r\n") { "\r\n" } else { "\n" };
    let (toks, _) = lex(src, src.len());
    let mut after: Option<usize> = None; // 最後のライブラリの文（か ROOT の文）の、; の次の位置
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(w)) = (at_start, t) else { continue };
        let is_root = w.eq_ignore_ascii_case("ROOT") && matches!(toks.get(i + 1), Some((_, Lex::Str(_))));
        let is_lib = library_stmt(&toks, i).is_some_and(|(at, kind)| lib_place(&toks, at, kind).is_some());
        if is_root || is_lib {
            if let Some((end, _)) = toks[i..].iter().find(|(_, t)| *t == Lex::Sym(';')) {
                after = Some(end + 1);
            }
        }
    }
    match after {
        Some(end) => match src[end..].find('\n') {
            // その行の終わり（後ろのコメントも、その行に残す）の次に入れる
            Some(n) => format!("{}{statement}{newline}{}", &src[..end + n + 1], &src[end + n + 1..]),
            None => format!("{src}{newline}{statement}{newline}"),
        },
        None => {
            let (bom, rest) = src.strip_prefix('\u{feff}').map_or(("", src), |rest| ("\u{feff}", rest));
            format!("{bom}{statement}{newline}{rest}")
        }
    }
}

/// データセット dataset の全部の行を、target（ライブラリ.名前）に書き出すステップ（エディタの「エクスポート…」）
pub fn export_step(dataset: &str, target: &str) -> String {
    format!("STREAM {};\n   OUTPUT {};\nRUN;\n", written_name(dataset), written_name(target))
}

/// スクリプトに、エクスポートのコードを差し込んだスクリプトと、差し込んだステップの行（1 から）。
/// statement（新しく足すライブラリの文。無ければ None）は、今あるライブラリの文の次の行に。ステップは、いちばん最後に
pub fn with_export(src: &str, statement: Option<&str>, dataset: &str, target: &str) -> (String, usize) {
    let newline = if src.contains("\r\n") { "\r\n" } else { "\n" };
    let mut text = match statement {
        Some(s) => with_library(src, s),
        None => src.to_string(),
    };
    // 最後の行の後ろに、空の行を 1 つあけて足す
    let kept = text.trim_end().len();
    text.truncate(kept);
    if !text.is_empty() {
        text += newline;
        text += newline;
    }
    let line = text.matches('\n').count() + 1;
    text += &export_step(dataset, target).replace('\n', newline);
    (text, line)
}

/// ライブラリ lib のデータセットの名前。並べられなければ、その理由（エディタの、DB のインポート設定: つないで、表の一覧を出す）
pub fn members_checked<'a>(src: &str, places: impl Into<Places<'a>>, lib: &str) -> Result<Vec<String>, String> {
    catalog_for(&lex(src, src.len()).0, places.into()).members_checked(lib)
}

/// スクリプトの中の、ライブラリの文 1 つ（エディタの、ライブラリのプロパティ）
#[derive(Debug, Clone, PartialEq)]
pub struct LibraryStatement {
    /// 文の始まりと、; の次の位置（バイト）
    pub start: usize,
    pub end: usize,
    /// 種類（library_stmt と同じ: "csv"・"excel"・"read" など）
    pub kind: &'static str,
    /// 文に書いたままの場所
    pub path: String,
    /// 書いてあるオプション（名前は小文字, 値）
    pub options: Vec<(String, String)>,
}

/// 名前が name のライブラリの文（同じ名前が何個もあれば、最後のもの＝効いているもの）
pub fn library_statement(src: &str, name: &str) -> Option<LibraryStatement> {
    let (toks, _) = lex(src, src.len());
    let mut found = None;
    for (i, (start, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(_), Some((at, kind))) = (at_start, t, library_stmt(&toks, i)) else { continue };
        let (Some((_, Lex::Word(w))), Some((path, mut j))) = (toks.get(at), lib_place(&toks, at, kind)) else { continue };
        if !w.eq_ignore_ascii_case(name) {
            continue;
        }
        let mut options = Vec::new();
        while let (Some((_, Lex::Word(option))), Some((_, Lex::Sym('='))), Some((_, value))) = (toks.get(j), toks.get(j + 1), toks.get(j + 2)) {
            let value = match value {
                Lex::Word(w) => w.to_string(),
                Lex::Str(s) => s.clone(),
                Lex::Sym(_) => break,
            };
            options.push((option.to_ascii_lowercase(), value));
            j += 3;
        }
        let Some((end, _)) = toks[i..].iter().find(|(_, t)| *t == Lex::Sym(';')) else { continue };
        found = Some(LibraryStatement { start: *start, end: end + 1, kind, path, options });
    }
    found
}

/// 名前が name のライブラリの文を、statement に置き換えたスクリプト（その文が無ければ None）
pub fn replace_library(src: &str, name: &str, statement: &str) -> Option<String> {
    let old = library_statement(src, name)?;
    Some(format!("{}{statement}{}", &src[..old.start], &src[old.end..]))
}

/// 文の頭 i が LIB の文（LIB ／ LIB_W ／ LIB_A ／ CSV ／ ODBC ／ ODBC_A ／ ODBC_W。短い形でもよい）なら、
/// (ライブラリ名のトークンの位置, 書いてよいこと "read"・"write"・"append"。CSV は "csv" ＝ CSV を読むだけ。
/// 書ける CSV は "csv-append"・"csv-write"。DB のライブラリは "odbc"（読むだけ）・"odbc-append"・"odbc-write")
pub(crate) fn library_stmt(toks: &[(usize, Lex<'_>)], i: usize) -> Option<(usize, &'static str)> {
    let word = |at: usize| match toks.get(at) {
        Some((_, Lex::Word(w))) => Some(*w),
        _ => None,
    };
    let first = word(i)?;
    // 後ろにライブラリ名が続くものだけ（ステップの中の「csv = 1;」のような代入は、ライブラリの文ではない）
    word(i + 1)?;
    if crate::parser::same_keyword(first, "LIB") {
        Some((i + 1, "read"))
    } else if crate::parser::same_keyword(first, "LIB_W") {
        Some((i + 1, "write"))
    } else if crate::parser::same_keyword(first, "LIB_A") {
        Some((i + 1, "append"))
    } else if crate::parser::same_keyword(first, "CSV") {
        Some((i + 1, "csv"))
    } else if crate::parser::same_keyword(first, "CSV_A") {
        Some((i + 1, "csv-append"))
    } else if crate::parser::same_keyword(first, "CSV_W") {
        Some((i + 1, "csv-write"))
    } else if crate::parser::same_keyword(first, "EXCEL") {
        Some((i + 1, "excel"))
    } else if crate::parser::same_keyword(first, "HIVE") {
        Some((i + 1, "hive"))
    } else if crate::parser::same_keyword(first, "HIVE_A") {
        Some((i + 1, "hive-append"))
    } else if crate::parser::same_keyword(first, "HIVE_W") {
        Some((i + 1, "hive-write"))
    } else if crate::parser::same_keyword(first, "ODBC") {
        Some((i + 1, "odbc"))
    } else if crate::parser::same_keyword(first, "ODBC_A") {
        Some((i + 1, "odbc-append"))
    } else if crate::parser::same_keyword(first, "ODBC_W") {
        Some((i + 1, "odbc-write"))
    } else {
        None
    }
}

/// LIB の文の、ライブラリ名（at）の後ろに書いた場所: (場所, その後ろのトークンの位置)。
/// DB のライブラリ（kind が odbc…）の env='名前' は、「env=名前」。書きかけで場所がまだ無ければ None
fn lib_place(toks: &[(usize, Lex<'_>)], at: usize, kind: &str) -> Option<(String, usize)> {
    let Some((_, Lex::Word(_))) = toks.get(at) else { return None };
    match toks.get(at + 1) {
        Some((_, Lex::Str(place))) => Some((place.clone(), at + 2)),
        Some((_, Lex::Word(w))) if kind.starts_with("odbc") && w.eq_ignore_ascii_case("env") && matches!(toks.get(at + 2), Some((_, Lex::Sym('=')))) => match toks.get(at + 3) {
            Some((_, Lex::Str(name))) => Some((format!("env={name}"), at + 4)),
            Some((_, Lex::Word(name))) => Some((format!("env={name}"), at + 4)),
            _ => None,
        },
        _ => None,
    }
}

/// libnames と同じ並びの、HIVE の文か
pub(crate) fn hive_libs(toks: &[(usize, Lex<'_>)]) -> Vec<bool> {
    let mut out = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(_), Some((at, kind))) = (at_start, t, library_stmt(toks, i)) else { continue };
        if lib_place(toks, at, kind).is_some() {
            out.push(kind.starts_with("hive"));
        }
    }
    out
}

/// libnames と同じ並びの、DB のライブラリのつなぎ方（DB のライブラリでない文は None）
pub(crate) fn odbc_libs(toks: &[(usize, Lex<'_>)]) -> Vec<Option<crate::parser::OdbcLib>> {
    let mut out = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(_), Some((at, kind))) = (at_start, t, library_stmt(toks, i)) else { continue };
        let Some((place, next)) = lib_place(toks, at, kind) else { continue };
        if !kind.starts_with("odbc") {
            out.push(None);
            continue;
        }
        let mut lib = crate::parser::OdbcLib::default();
        match place.strip_prefix("env=").filter(|_| !matches!(toks.get(at + 1), Some((_, Lex::Str(_))))) {
            Some(env) => lib.env = Some(env.to_string()),
            None => lib.connection = Some(place),
        }
        if let (Some((_, Lex::Word(name))), Some((_, Lex::Sym('='))), Some((_, value))) = (toks.get(next), toks.get(next + 1), toks.get(next + 2)) {
            let value = match value {
                Lex::Word(w) => Some(w.to_string()),
                Lex::Str(s) => Some(s.clone()),
                Lex::Sym(_) => None,
            };
            if name.eq_ignore_ascii_case("schema") {
                lib.schema = value.filter(|v| crate::db_out::check_table_name(v).is_ok());
            }
        }
        out.push(Some(lib));
    }
    out
}

/// libnames と同じ並びの、CSV の文の CSV の読み方（CSV でない文は None）。
/// 書きかけで誤りのあるオプションは、無かったものとして読む
pub(crate) fn csv_libs(toks: &[(usize, Lex<'_>)]) -> Vec<Option<crate::parser::CsvDef>> {
    let mut out = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        let (true, Lex::Word(_), Some((at, kind))) = (at_start, t, library_stmt(toks, i)) else { continue };
        if lib_place(toks, at, kind).is_none() {
            continue;
        }
        if !kind.starts_with("csv") && kind != "excel" {
            out.push(None);
            continue;
        }
        // 読むだけの CSV も、書ける CSV_W・CSV_A も、何も書かなければ parser=text（どの列も文字列）
        let mut def = crate::parser::CsvDef::text();
        // EXCEL のライブラリ（Excel のファイルの中のシート・テーブルを読む）
        if kind == "excel" {
            def.excel = Some(Default::default());
        }
        let mut j = at + 2;
        while let (Some((_, Lex::Word(name))), Some((_, Lex::Sym('='))), Some((_, value))) = (toks.get(j), toks.get(j + 1), toks.get(j + 2)) {
            let value = match value {
                Lex::Word(w) => w.to_string(),
                Lex::Str(s) => s.clone(),
                Lex::Sym(_) => break,
            };
            let name = name.to_ascii_lowercase();
            if kind == "excel" && !matches!(name.as_str(), "parser" | "start" | "null") {
                // EXCEL の filter= は、シート・テーブルの名前の形（CSV の「名前の形.拡張子」とは別）
                if name == "filter" && !value.trim().is_empty() {
                    def.filter = Some(value.trim().to_string());
                }
                j += 3;
                continue;
            }
            if kind != "csv-write" && kind != "csv-append" || !matches!(name.as_str(), "parser" | "start" | "encoding" | "filter") {
                let _ = crate::parser::set_csv_option(&mut def, &name, &value);
            }
            j += 3;
        }
        out.push(Some(def));
    }
    out
}

/// 場所は、ROOT があれば、それを基準にしたもの
pub(crate) fn libnames(toks: &[(usize, Lex<'_>)]) -> Vec<(String, String)> {
    let root = root_of(toks);
    let mut out = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        if let (true, Lex::Word(_), Some((at, kind))) = (at_start, t, library_stmt(toks, i)) {
            if let (Some((_, Lex::Word(name))), Some((path, _))) = (toks.get(at), lib_place(toks, at, kind)) {
                // DB のライブラリの場所は、フォルダではない（接続の文字列）
                let path = if kind.starts_with("odbc") { path } else { crate::parser::under_root(root.as_deref(), &path) };
                out.push((name.to_string(), path));
            }
        }
    }
    out
}

/// 文の中のデータセット名（lib.member の形で、lib が目録にあるもの）。大文字小文字だけ違うものは1つ
fn datasets_in<'a>(toks: &[(usize, Lex<'a>)], catalog: &crate::catalog::Catalog) -> Vec<&'a str> {
    let mut out: Vec<&str> = Vec::new();
    for (_, t) in toks {
        if let Lex::Word(w) = t {
            if let Some((lib, member)) = w.split_once('.') {
                if !member.is_empty() && !member.contains('.') && catalog.has_library(lib) && !out.iter().any(|o| o.eq_ignore_ascii_case(w)) {
                    out.push(w);
                }
            }
        }
    }
    out
}

/// データセット型のバインド変数の値（データセットの名前）に、使う所に書いたライブラリ名を付ける（ライブラリ名が無ければ work）
fn bind_member(lib: &str, member: &str) -> String {
    format!("{}.{member}", if lib.is_empty() { "work" } else { lib })
}

/// 宣言してあるバインド変数（エディタの補完・ホバー用）
struct BindInfo<'a> {
    name: &'a str,
    /// 「文字列」「データセット」など（値の型。バインド変数はどれも値の並び）
    kind: String,
    /// 宣言の文（BIND から ; まで）
    text: &'a str,
    /// データセット型の初期値のデータセットの名前（列の手本。ライブラリ名は付いていない）
    datasets: Vec<&'a str>,
}

/// バインド変数の型の名前（BIND 型 名前 の「型」）から、見せる名前
fn bind_kind(word: &str) -> Option<&'static str> {
    Some(match word.to_ascii_lowercase().as_str() {
        "str" => "文字列",
        "int" => "整数",
        "float" => "実数",
        "bool" => "真偽値",
        "date" => "日付",
        "datetime" => "日時",
        "ds" => "データセット",
        _ => return None,
    })
}

/// ステップの外の `BIND 型 名前 [= 初期値] [型 名前 …];` を拾う。ほかの所や、初期値が書きかけでも拾えるように、字句を順にたどるだけにする。
/// 型の名前が正しくなければ、種類は空
fn binds<'a>(src: &'a str, toks: &[(usize, Lex<'a>)]) -> Vec<BindInfo<'a>> {
    let steps = steps(src);
    let mut out: Vec<BindInfo> = Vec::new();
    for stmt in toks.split_inclusive(|(_, t)| *t == Lex::Sym(';')) {
        let Some((st, Lex::Word(w))) = stmt.first() else { continue };
        if !w.eq_ignore_ascii_case("BIND") || steps.iter().any(|s| s.range.contains(st)) {
            continue;
        }
        let end = match stmt[stmt.len() - 1] {
            (at, Lex::Sym(';')) => at + 1,
            _ => src.len(),
        };
        let text = src[*st..end].trim_end();
        // 次の宣言の始まり（型の名前の後ろに、名前が続く所）か
        let starts = |i: usize| matches!((stmt.get(i), stmt.get(i + 1)), (Some((_, Lex::Word(t))), Some((_, Lex::Word(n)))) if bind_kind(t).is_some() && !n.starts_with('@'));
        let mut i = 1;
        while let (Some((_, Lex::Word(ty))), Some((_, Lex::Word(name)))) = (stmt.get(i), stmt.get(i + 1)) {
            if name.starts_with('@') {
                break;
            }
            // 初期値（= の後ろ。次の宣言の始まりか、文の終わりまで）
            let from = i + 2;
            let mut to = from;
            if matches!(stmt.get(from), Some((_, Lex::Sym('=')))) {
                to += 1;
                while to < stmt.len() && !matches!(stmt[to], (_, Lex::Sym(';'))) && !starts(to) {
                    to += 1;
                }
            }
            let kind = bind_kind(ty).unwrap_or_default().to_string();
            // データセット型の値は、ライブラリ名の付かないデータセットの名前（どのライブラリかは、使う所に書く）
            let datasets = if ty.eq_ignore_ascii_case("ds") { stmt[from..to].iter().filter_map(|(_, t)| if let Lex::Word(w) = t { Some(*w) } else { None }).collect() } else { Vec::new() };
            if !out.iter().any(|b| crate::names::same(b.name, name)) {
                out.push(BindInfo { name, kind, text, datasets });
            }
            if to == from {
                // = が無い: 次も宣言でなければ、ここまで
                if !starts(to) {
                    break;
                }
            }
            i = to;
        }
    }
    out
}

fn bind_detail(b: &BindInfo<'_>) -> String {
    if b.kind.is_empty() { "バインド変数".into() } else { format!("バインド変数（{}）", b.kind) }
}

/// データセットの列と型の表（Markdown）
fn columns_table(columns: &[(String, String)]) -> String {
    const MAX: usize = 50;
    let mut md = String::from("| 列 | 型 |\n|---|---|\n");
    for (c, t) in columns.iter().take(MAX) {
        md.push_str(&format!("| {c} | {t} |\n"));
    }
    if columns.len() > MAX {
        md.push_str(&format!("\nほか {} 列", columns.len() - MAX));
    }
    md
}

/// カーソルがどのオプションの中か（文の頭からカーソルの前までで、最後の「名前 =」）を見て、候補に出す列の型を決める。
/// sum= / mean= は数値、min= / max= は比較できる型（数値・文字列・日付・日時）。ほかは全部（リファレンス 5.1）
fn column_filter(stmt: &[(usize, Lex<'_>)], cursor: usize) -> fn(&str) -> bool {
    let before: Vec<&Lex> = stmt.iter().take_while(|(st, _)| *st < cursor).map(|(_, t)| t).collect();
    let option = before.windows(2).rev().find_map(|w| match (w[0], w[1]) {
        (Lex::Word(name), Lex::Sym('=')) => Some(name.to_ascii_lowercase()),
        _ => None,
    });
    match option.as_deref() {
        Some("sum" | "mean") => |t| matches!(t, "整数" | "実数"),
        Some("min" | "max") => |t| matches!(t, "整数" | "実数" | "文字列" | "日付" | "日時"),
        _ => |_| true,
    }
}

/// カーソルの位置（行・桁は 1 から、桁は UTF-16 の単位）で出す補完の候補。
/// places の base は LIB の相対パスの基準のフォルダ（そこからデータセット名・列名を調べる）。
/// 候補の絞り込み（打ちかけの語に合うもの）はエディタがする
pub fn complete<'a>(src: &str, line: usize, col: usize, places: impl Into<Places<'a>>) -> Vec<Completion> {
    let cursor = offset_of(src, line, col);
    let (before, in_comment_or_string) = words(src, cursor);
    if in_comment_or_string {
        return Vec::new();
    }
    let (all_toks, _) = lex(src, src.len());
    let catalog = catalog_for(&all_toks, places.into());
    // 打ちかけの語（カーソルの直前が単語の中なら、その語）
    let typing = before.last().filter(|(st, w)| st + w.len() == cursor && !w.is_empty()).map(|&(st, w)| (st, w));
    let binds = binds(src, &all_toks);
    let bind_item = |b: &BindInfo, order: u8| Completion { label: format!("@{}", b.name), kind: CompletionKind::Name, insert: format!("@{}", b.name), detail: bind_detail(b), order };
    // @ の後は、宣言してあるバインド変数だけ
    if typing.is_some_and(|(_, w)| w.starts_with('@')) {
        return binds.iter().map(|b| bind_item(b, 0)).collect();
    }
    // ライブラリ名.@ の後は、データセット型のバインド変数（STREAM 売上.@対象）
    // 入れるのは @名前 だけ（エディタが差し替えるのは . の後ろ。ライブラリ名も入れると、売上.売上.@対象 と重なる）
    if typing.and_then(|(_, w)| crate::parser::bind_dataset(w)).is_some() {
        return binds.iter().filter(|b| b.kind == "データセット").map(|b| bind_item(b, 0)).collect();
    }
    // lib. の後は、そのライブラリのデータセット名
    if let Some((_, w)) = typing.filter(|(_, w)| w.contains('.')) {
        let (lib, rest) = w.split_once('.').unwrap();
        if rest.contains('.') {
            return Vec::new();
        }
        return catalog
            .members(lib)
            .into_iter()
            .map(|m| {
                // そのままでは書けない名前（空白を含む・数字で始まるなど）は、引用符で囲んで入れる（売上.'1 月'）
                let written = written_name(&format!("{lib}.{m}"));
                let insert = written.split_once('.').map_or(m.clone(), |(_, member)| member.to_string());
                Completion { insert, label: m, kind: CompletionKind::Dataset, detail: format!("データセット（{lib}）"), order: 0 }
            })
            .collect();
    }
    // 文の頭か: 打ちかけの語の前の、空白でない最後の文字が ; か、何も無いか、前の語が THEN / ELSE / DO
    let word_start = typing.map_or(cursor, |(st, _)| st);
    let prev_char = src[..word_start].trim_end().chars().last();
    let prev_word = before.iter().rev().find(|(st, _)| *st < word_start).map(|&(_, w)| w);
    let statement_start = matches!(prev_char, None | Some(';'))
        || (prev_char.is_some_and(|c| !is_word_break(c)) && prev_word.is_some_and(|w| ["THEN", "ELSE", "DO"].iter().any(|k| k.eq_ignore_ascii_case(w))));

    let mut out = Vec::new();
    // 並べる順（小さいほど上）: 文の頭はキーワードが先。文の途中は今の文のデータセットの列が先
    let (kw, stmt_col, name, opt, func, ty) = if statement_start { (0, 1, 1, 3, 3, 4) } else { (4, 0, 1, 2, 3, 5) };
    for &k in KEYWORDS {
        let full = crate::parser::SHORT_KEYWORDS.iter().find(|(short, _)| *short == k).map(|(_, full)| *full);
        let detail = full.map_or("キーワード".to_string(), |f| format!("{f} の短い形"));
        out.push(Completion { label: k.into(), kind: CompletionKind::Keyword, insert: k.into(), detail, order: kw });
    }
    // STREAM の内側の文の頭では、見つからないときの処理まで付いた LOOKUP も出す（Tab で key= → keep= → IF の中へ移る）
    if statement_start && steps(src).iter().any(|s| s.range.start < word_start && word_start <= s.range.end) {
        let columns: Vec<String> = datasets_in(&all_toks, &catalog).iter().flat_map(|d| catalog.columns(d)).map(|(c, _)| c).collect();
        let flag = crate::insert::free_flag(src, word_start, &columns.iter().map(String::as_str).collect::<Vec<_>>());
        out.push(Completion {
            label: "LOOKUP ＋ 見つからないとき".into(),
            kind: CompletionKind::Keyword,
            insert: format!("lookup ${{1:データセット}} in={flag} key=($2) keep=($3);\nif {flag} = 0 then do;\n   $0\nend;"),
            detail: "ひな形".into(),
            order: kw,
        });
    }
    if !statement_start {
        for &o in OPTIONS {
            // anonymous だけは = を付けない
            let insert = if o == "anonymous" { o.to_string() } else { format!("{o}=") };
            out.push(Completion { label: format!("{o}="), kind: CompletionKind::Option, insert, detail: "オプション".into(), order: opt });
        }
        // OUTPUT CSV 'ファイル' の後ろなら、書き方のオプションも
        let stmt = all_toks.iter().rposition(|(st, t)| *st < word_start && *t == Lex::Sym(';')).map_or(0, |i| i + 1);
        if all_toks[stmt..].windows(3).take_while(|w| w[2].0 < word_start).any(|w| csv_file_of(w).is_some()) {
            for &o in crate::parser::CSV_FILE_OPTIONS {
                out.push(Completion { label: format!("{o}="), kind: CompletionKind::Option, insert: format!("{o}="), detail: "オプション（CSV の書き方）".into(), order: opt });
            }
        }
        for f in functions() {
            out.push(Completion { label: f.into(), kind: CompletionKind::Function, insert: format!("{f}($0)"), detail: "関数".into(), order: func });
        }
        for &f in AGGREGATES {
            out.push(Completion { label: format!("{f}="), kind: CompletionKind::Option, insert: format!("{f}="), detail: "集計（GROUPBY …）".into(), order: opt });
        }
        for &t in TYPES {
            out.push(Completion { label: t.into(), kind: CompletionKind::Type, insert: t.into(), detail: "型（.vds・.ysgio の宣言）".into(), order: ty });
        }
    }
    // データセットの列: 今の文（カーソルの前後の ; の間）にあるデータセットを先に、スクリプトのほかのデータセットも出す
    let stmt_begin = all_toks.iter().rposition(|(st, t)| *st < word_start && *t == Lex::Sym(';')).map_or(0, |i| i + 1);
    let stmt_end = all_toks.iter().skip(stmt_begin).position(|(st, t)| *st >= word_start && *t == Lex::Sym(';')).map_or(all_toks.len(), |i| stmt_begin + i);
    let mut here: Vec<String> = datasets_in(&all_toks[stmt_begin..stmt_end], &catalog).iter().map(|d| d.to_string()).collect();
    // 今の文にデータセット型のバインド変数（STREAM 売上.@対象 など）があれば、その手本のデータセットの列も先に出す
    for (_, t) in &all_toks[stmt_begin..stmt_end] {
        if let Lex::Word(w) = t {
            if let Some((lib, b)) = crate::parser::bind_dataset(w).and_then(|(lib, n)| binds.iter().find(|b| crate::names::same(b.name, n)).map(|b| (lib, b))) {
                for d in b.datasets.iter().map(|d| bind_member(lib, d)) {
                    if !here.iter().any(|h| h.eq_ignore_ascii_case(&d)) {
                        here.push(d);
                    }
                }
            }
        }
    }
    // 集計のオプション（sum= など）の中なら、使える型の列だけにする（リファレンス 5.1）
    let usable = column_filter(&all_toks[stmt_begin..], word_start);
    let mut seen: Vec<String> = Vec::new();
    let others: Vec<String> = datasets_in(&all_toks, &catalog).iter().map(|d| d.to_string()).filter(|d| !here.contains(d)).collect();
    for ds in here.iter().chain(others.iter()) {
        let order = if here.contains(ds) { stmt_col } else { name };
        for (c, t) in catalog.columns(ds) {
            let key = c.to_lowercase();
            if !usable(&t) {
                continue;
            }
            if !seen.contains(&key) {
                seen.push(key);
                out.push(Completion { insert: c.clone(), label: c, kind: CompletionKind::Column, detail: format!("{t}（{ds} の列）"), order });
            }
        }
    }
    // バインド変数（文の途中だけ。@ を付けた形で出す。宣言の名前そのものは、下の名前の候補から外す）
    for b in &binds {
        if !statement_start {
            out.push(bind_item(b, name));
        }
        seen.push(b.name.to_lowercase());
    }
    // スクリプトの中の名前（キーワード・数値・lib.member・@名前・打ちかけの語そのもの・列として出したものは除く。大文字小文字だけ違うものは最初の書き方）
    let (all, _) = words(src, src.len());
    for (st, w) in all {
        if Some(st) == typing.map(|(s, _)| s)
            || w.starts_with('@')
            || w.contains('.')
            || w.starts_with(|c: char| c.is_ascii_digit())
            || KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(w))
            || src[st + w.len()..].trim_start().starts_with('=') && OPTIONS.contains(&w.to_ascii_lowercase().as_str())
        {
            continue;
        }
        let key = w.to_lowercase();
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);
        out.push(Completion { label: w.into(), kind: CompletionKind::Name, insert: w.into(), detail: "スクリプトの中の名前".into(), order: name });
    }
    out
}

/// ホバーに出す説明（範囲は 1 から、桁は UTF-16。markdown は Markdown の文）
#[derive(Debug, Clone, PartialEq)]
pub struct Hover {
    pub line: usize,
    pub col: usize,
    pub end_col: usize,
    pub markdown: String,
}

/// 説明の表の1つを Markdown にする
fn doc_markdown(&(_, signature, text, chapter): &crate::syntax_docs::Doc) -> String {
    format!("```etl\n{signature}\n```\n{text}\n\nリファレンス {chapter}")
}

/// カーソルの位置（行・桁は 1 から、桁は UTF-16）の語の説明。
/// キーワード・オプション（= が続く語）・関数（( が続く語）は書き方と説明、データセット名は列と型の一覧、列名は型。
/// places の base は LIB の相対パスの基準のフォルダ
pub fn hover<'a>(src: &str, line: usize, col: usize, places: impl Into<Places<'a>>) -> Option<Hover> {
    use crate::syntax_docs;
    let cursor = offset_of(src, line, col);
    if lex(src, cursor).1 {
        return None; // 注釈・文字列の中
    }
    // カーソルの下の語（前後に単語の文字が続く限り）
    let start = src[..cursor].char_indices().rev().take_while(|&(_, c)| !is_word_break(c)).last().map_or(cursor, |(i, _)| i);
    let end = cursor + src[cursor..].char_indices().find(|&(_, c)| is_word_break(c)).map_or(src.len() - cursor, |(i, _)| i);
    if start == end {
        return None;
    }
    let word = &src[start..end];
    let line_start = src[..start].rfind('\n').map_or(0, |i| i + 1);
    let col_of = |at: usize| src[line_start..at].encode_utf16().count() + 1;
    let at = |markdown: String| Some(Hover { line, col: col_of(start), end_col: col_of(end), markdown });
    let next = src[end..].trim_start().chars().next();

    let (all_toks, _) = lex(src, src.len());
    let catalog = catalog_for(&all_toks, places.into());
    // バインド変数（@名前）: 宣言の文と種類。データセット型なら、手本のデータセットの列
    if let Some((lib, n)) = crate::parser::bind_dataset(word) {
        let binds = binds(src, &all_toks);
        let Some(b) = binds.iter().find(|b| crate::names::same(b.name, n)) else {
            return at(format!("**{word}**\n\nこの名前のバインド変数は宣言されていません（ステップの外に BIND 型 {n} = 初期値; と書きます）\n\nリファレンス 8"));
        };
        let mut md = format!("```etl\n{}\n```\n{}\n\n", b.text, bind_detail(b));
        if let Some(d) = b.datasets.first().map(|d| bind_member(lib, d)) {
            let columns = catalog.columns(&d);
            if !columns.is_empty() {
                md.push_str(&format!("列の手本: {d}（{} 列）\n\n{}\n", columns.len(), columns_table(&columns)));
            }
        }
        md.push_str("リファレンス 8");
        return at(md);
    }
    // データセット名: 列と型の一覧
    if let Some((lib, member)) = word.split_once('.') {
        if !catalog.has_library(lib) || member.is_empty() {
            return None;
        }
        let columns = catalog.columns(word);
        if columns.is_empty() {
            let found = catalog.members(lib).iter().any(|m| crate::names::same(m, member));
            return at(if found { format!("**{word}**（データセット）\n\n列を読めませんでした") } else { format!("**{word}**\n\nライブラリ {lib} にこのデータセットはありません") });
        }
        return at(format!("**{word}**（データセット・{} 列）\n\n{}", columns.len(), columns_table(&columns)));
    }
    let find = |docs: &'static [syntax_docs::Doc]| docs.iter().find(|d| d.0.eq_ignore_ascii_case(word));
    if next == Some('=') {
        if let Some(d) = find(syntax_docs::OPTIONS) {
            return at(doc_markdown(d));
        }
    }
    if next == Some('(') {
        if let Some(d) = find(syntax_docs::FUNCTIONS) {
            return at(doc_markdown(d));
        }
    }
    if let Some(d) = find(syntax_docs::KEYWORDS) {
        return at(doc_markdown(d));
    }
    // 列名: スクリプトで使っているデータセットのうち、その列があるもの
    let owners: Vec<String> = datasets_in(&all_toks, &catalog)
        .into_iter()
        .filter_map(|ds| catalog.columns(ds).into_iter().find(|(c, _)| crate::names::same(c, word)).map(|(c, t)| format!("**{c}**: {t}（{ds} の列）")))
        .collect();
    if !owners.is_empty() {
        return at(owners.join("\n\n"));
    }
    // 文の名前の短い形は、元の名前の説明を出す。
    // out・del などは列の名前にもよくあるので、列が見つからなかったときだけ
    let full = crate::parser::SHORT_KEYWORDS.iter().find(|(short, _)| short.eq_ignore_ascii_case(word)).map(|(_, full)| *full)?;
    let d = syntax_docs::KEYWORDS.iter().find(|d| d.0.eq_ignore_ascii_case(full))?;
    at(format!("`{}` は `{full}` の短い形です。\n\n{}", word.to_ascii_uppercase(), doc_markdown(d)))
}

/// 左のペインのツリーに出すライブラリ1つ
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LibraryInfo {
    pub name: String,
    /// LIB に書いたとおりの場所（sys は空）
    pub path: String,
    /// 中身を出せない理由（出せるなら None）
    pub note: Option<String>,
    /// LIB の文に書いたままの場所（ROOT を足す前。ツリーには、こちらを出す。work・sys は空）
    pub written: String,
    /// 書いてよいこと: "read"（読むだけ。ただの LIB）・"write"・"append"。work は "write"、sys は "read"
    pub access: &'static str,
}

/// LIB の文ごとの (名前, 書いたままの場所, 書いてよいこと)。libnames と同じ並び
fn library_decls(toks: &[(usize, Lex<'_>)]) -> Vec<(String, String, &'static str)> {
    let mut out = Vec::new();
    for (i, (_, t)) in toks.iter().enumerate() {
        let at_start = i == 0 || toks[i - 1].1 == Lex::Sym(';');
        if let (true, Lex::Word(_), Some((at, access))) = (at_start, t, library_stmt(toks, i)) {
            if let (Some((_, Lex::Word(name))), Some((path, _))) = (toks.get(at), lib_place(toks, at, access)) {
                out.push((name.to_string(), path, access));
            }
        }
    }
    out
}

/// スクリプトの LIB のライブラリ（書いた順。同じ名前は後のものが有効）と、最後に work と組み込みの sys。
/// 打つたびに呼ばれるので、フォルダの中身は読まない（開いたときに members で読む）
pub fn libraries<'a>(src: &str, places: impl Into<Places<'a>>) -> Vec<LibraryInfo> {
    let toks = lex(src, src.len()).0;
    let names = libnames(&toks);
    let decls = library_decls(&toks);
    let places = places.into();
    let catalog = catalog_for(&toks, places);
    let mut out: Vec<LibraryInfo> = Vec::new();
    for ((name, path), (_, written, access)) in names.into_iter().zip(decls) {
        let reserved = crate::sys_ds::is_builtin_library(&name) || name.eq_ignore_ascii_case(crate::library::WORK) || name.eq_ignore_ascii_case(crate::parser::BIND_LIB);
        let note = if reserved {
            Some("この名前は組み込みのライブラリ用です".to_string())
        } else if path.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("s3://")) {
            Some("S3 の中身はここには出しません".to_string())
        } else if !catalog.has_library(&name) {
            Some("フォルダが見つかりません".to_string())
        } else {
            None
        };
        out.retain(|l| !l.name.eq_ignore_ascii_case(&name));
        out.push(LibraryInfo { name, path, note, written, access });
    }
    out.retain(|l| !crate::sys_ds::is_builtin_library(&l.name) && !l.name.eq_ignore_ascii_case(crate::library::WORK) && !l.name.eq_ignore_ascii_case(crate::parser::BIND_LIB));
    let note = places.work.is_none().then(|| "実行すると、work に書いたデータが出ます".to_string());
    out.push(LibraryInfo { name: crate::library::WORK.to_string(), path: String::new(), note, written: String::new(), access: "write" });
    // バインド変数の置き場（work の下の bind フォルダ）。バインド変数と同じ名前のデータセットが入る（リファレンス 10章）
    let has_binds = places.work.is_some_and(|w| w.join(crate::parser::BIND_LIB).is_dir());
    let note = (!has_binds).then(|| "BIND 型 名前 = 初期値; と書くと、同じ名前のデータセットが出ます".to_string());
    out.push(LibraryInfo { name: crate::parser::BIND_LIB.to_string(), path: String::new(), note, written: String::new(), access: "write" });
    out.push(LibraryInfo { name: crate::sys_ds::SYS.to_string(), path: String::new(), note: None, written: String::new(), access: "read" });
    out
}

/// ライブラリにあるデータセットの名前（ツリーでライブラリを開いたとき）
pub fn members<'a>(src: &str, places: impl Into<Places<'a>>, lib: &str) -> Vec<String> {
    catalog_for(&lex(src, src.len()).0, places.into()).members(lib)
}

/// データセット（lib.member）の列の名前と型（ツリーでデータセットを開いたとき。読めなければ空）
pub fn columns<'a>(src: &str, places: impl Into<Places<'a>>, dataset: &str) -> Vec<crate::catalog::ColumnInfo> {
    catalog_for(&lex(src, src.len()).0, places.into()).columns(dataset)
}

/// システム仮想データセット（sys）の区分と、その名前（ツリーで、sys の下を区分で分ける）
pub fn sys_groups() -> Vec<(String, Vec<String>)> {
    crate::sys_ds::groups()
}

/// データセット（lib.member）のプロパティ（プロパティの画面）
pub fn properties<'a>(src: &str, places: impl Into<Places<'a>>, dataset: &str) -> Result<crate::properties::Properties, String> {
    crate::properties::of(&catalog_for(&lex(src, src.len()).0, places.into()), dataset)
}

/// ライブラリの Parquet のデータセットの、Row Group の数と行数（ツリーに出す）
pub fn sizes<'a>(src: &str, places: impl Into<Places<'a>>, lib: &str) -> Vec<crate::catalog::SizeInfo> {
    catalog_for(&lex(src, src.len()).0, places.into()).sizes(lib)
}

/// ユーザ仮想データセット（.vds）と、仮想データセットになる定義（.ysgio）の、ファイルの名前（拡張子つき。ツリーで、名前に拡張子を付けて見分ける）
pub fn virtual_members<'a>(src: &str, places: impl Into<Places<'a>>, lib: &str) -> Vec<String> {
    catalog_for(&lex(src, src.len()).0, places.into()).virtual_members(lib)
}


/// データセット（lib.member）の実体（ツリーから開いたとき）
pub fn locate<'a>(src: &str, places: impl Into<Places<'a>>, dataset: &str) -> Result<crate::library::Member, String> {
    catalog_for(&lex(src, src.len()).0, places.into()).member(dataset)
}

/// 仮想データセット（sys.* と .vds）の、key= の引数（名前, 型の名前, 省略できないか）と、行の数が決まっているか（rows= が要らないか）。
/// 3つ目は、引数のほかに作る列の名前。
/// 仮想データセットでなければ None（エディタで、引数を入れて中身を見る欄に使う）
#[allow(clippy::type_complexity)]
pub fn virtual_info<'a>(src: &str, places: impl Into<Places<'a>>, dataset: &str) -> Option<(Vec<(String, String, bool)>, bool, Vec<String>)> {
    let catalog = catalog_for(&lex(src, src.len()).0, places.into());
    let args = catalog.virtual_args(dataset)?;
    Some((args.into_iter().map(|a| (a.name, a.ty, a.required)).collect(), catalog.is_finite(dataset), catalog.virtual_columns(dataset)?))
}

/// ツリーのデータセットを、エディタの行に落としたときにすること
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DropPlan {
    /// STREAM の外: 範囲（行・桁は 1 から、桁は UTF-16。始まりと終わりが同じなら挿入）を、テンプレートで置き換える
    Insert { start: (usize, usize), end: (usize, usize), snippet: String },
    /// STREAM の内側（何番目のステップか。1 から）
    Inside { step: usize },
}

/// データセット（lib.member）を line 行目に落としたとき。line の手前に入れる（行の数より大きければ末尾）。
/// テンプレートは Monaco のスニペットの書き方（${1:値} は書き換える所、$0 は最後にカーソルを置く所）。
/// keep は STREAM の keep= に書く列（空なら書かない）
pub fn drop_dataset<'a>(src: &str, line: usize, dataset: &str, keep: &[String], places: impl Into<Places<'a>>) -> DropPlan {
    drop_stream(src, line, dataset, keep, "", places)
}

/// drop_dataset と同じ。condition は STREAM の where= に書く条件（空なら書かない）
pub fn drop_stream<'a>(src: &str, line: usize, dataset: &str, keep: &[String], condition: &str, places: impl Into<Places<'a>>) -> DropPlan {
    let lines: Vec<&str> = src.split('\n').map(|l| l.trim_end_matches('\r')).collect();
    let starts: Vec<usize> = std::iter::once(0).chain(src.match_indices('\n').map(|(i, _)| i + 1)).collect();
    let steps = steps(src);
    let in_step = |at: usize| steps.iter().position(|s| s.range.start < at && at < s.range.end);
    let mut line = line.max(1);
    if let Some(step) = starts.get(line - 1).and_then(|&at| in_step(at)) {
        return DropPlan::Inside { step: step + 1 };
    }

    // 注釈や LIB 文の途中、使うライブラリの LIB より前なら、その後ろまで下げる
    let (toks, _) = lex(src, src.len());
    let statements = statements(&toks, src.len());
    let lib = dataset.split('.').next().unwrap_or("");
    let libname_end = (0..toks.len()).find_map(|i| {
        let (at, _) = library_stmt(&toks, i)?;
        match toks.get(at) {
            Some((_, Lex::Word(name))) if name.eq_ignore_ascii_case(lib) => statements.iter().find(|s| s.0 == toks[i].0).map(|s| s.1),
            _ => None,
        }
    });
    while let Some(&at) = starts.get(line - 1) {
        let inside_statement = statements.iter().any(|(st, end, _)| *st < at && at < *end);
        if in_step(at).is_none() && !inside_statement && !lex(src, at).1 && libname_end.is_none_or(|end| end <= at) {
            break;
        }
        line += 1;
    }

    // 何番目のステップになるか（入れる場所より前にあるステップの数 + 1）。頭のコメントに書く
    let number = starts.get(line - 1).map_or(steps.len(), |&at| steps.iter().filter(|s| s.range.start < at).count()) + 1;
    let body = stream_snippet(dataset, keep, condition, places.into(), &toks, number);
    let blank = |n: usize| lines.get(n - 1).is_none_or(|l| l.trim().is_empty());
    let end_col = |n: usize| lines[n - 1].encode_utf16().count() + 1;
    // 前後の文との間は1行あける
    let gap_before = if line > 1 && !blank(line - 1) { "\n" } else { "" };
    if line > lines.len() {
        let last = lines.len();
        if blank(last) {
            let gap = if last > 1 && !blank(last - 1) { "\n" } else { "" };
            return DropPlan::Insert { start: (last, 1), end: (last, end_col(last)), snippet: format!("{gap}{body}\n") };
        }
        let at = (last, end_col(last));
        return DropPlan::Insert { start: at, end: at, snippet: format!("\n\n{body}\n") };
    }
    if blank(line) {
        // 空の行は、その行と置き換える
        let gap_after = if blank(line + 1) { "" } else { "\n" };
        return DropPlan::Insert { start: (line, 1), end: (line, end_col(line)), snippet: format!("{gap_before}{body}{gap_after}") };
    }
    DropPlan::Insert { start: (line, 1), end: (line, 1), snippet: format!("{gap_before}{body}\n\n") }
}

/// 読むデータセットの名前（STREAM・LOOKUP・FOREACH のすぐ後ろ）の場所: 始まりと終わりの (行, 桁)。書きかけのスクリプトでも拾う。
/// ツリーのデータセットをこの上に落とすと、名前だけを入れ替える。書き込む先（OUTPUT・APPEND）は入れない
pub fn read_names(src: &str) -> Vec<((usize, usize), (usize, usize))> {
    let (toks, _) = lex(src, src.len());
    let place = |at: usize| {
        let head = src[..at].rfind('\n').map_or(0, |n| n + 1);
        (src[..at].matches('\n').count() + 1, src[head..at].encode_utf16().count() + 1)
    };
    let end_of = |i: usize| match &toks[i] {
        (at, Lex::Word(w)) => at + w.len(),
        (at, Lex::Str(_)) => quoted_end(src, *at),
        (at, Lex::Sym(c)) => at + c.len_utf8(),
    };
    let mut out = Vec::new();
    for (i, (_, tok)) in toks.iter().enumerate() {
        let Lex::Word(word) = tok else { continue };
        // 文の頭か、IF … THEN・ELSE の後ろ
        let head = match i.checked_sub(1).map(|p| &toks[p].1) {
            None | Some(Lex::Sym(';')) => true,
            Some(Lex::Word(w)) => ["THEN", "ELSE"].iter().any(|k| w.eq_ignore_ascii_case(k)),
            _ => false,
        };
        if !head || !["STREAM", "LOOKUP", "FOREACH"].iter().any(|k| crate::parser::same_keyword(word, k)) {
            continue;
        }
        let Some((start, Lex::Word(_))) = toks.get(i + 1) else { continue };
        // 名前は、間を空けずに続く所まで（ライブラリ名.'空白を含む 名前'・名前の頭 明細_:・- を含む名前）
        let mut last = i + 1;
        while let Some((at, next)) = toks.get(last + 1) {
            let dot = matches!(toks[last].1, Lex::Word(w) if w.ends_with('.'));
            if *at != end_of(last) || !(matches!(next, Lex::Word(_) | Lex::Sym('-' | '*' | ':')) || (dot && matches!(next, Lex::Str(_)))) {
                break;
            }
            last += 1;
        }
        // LOOKUP key=(…) のように、名前がまだ無くて、オプションが続いている
        if matches!(toks.get(last + 1), Some((_, Lex::Sym('=')))) {
            continue;
        }
        out.push((place(*start), place(end_of(last))));
    }
    out
}

/// Monaco のスニペットとして、そのままの文字で入るようにする
pub(crate) fn escape_snippet(s: &str) -> String {
    s.replace('\\', "\\\\").replace('$', "\\$").replace('}', "\\}")
}

/// STREAM のテンプレート。仮想データセットなら、必要な key= と rows= も付ける。結果は、work の同じ名前のデータセットに書く
fn stream_snippet(dataset: &str, keep: &[String], condition: &str, places: Places<'_>, toks: &[(usize, Lex<'_>)], number: usize) -> String {
    let mut options = String::new();
    if !keep.is_empty() {
        options = format!(" keep={}", escape_snippet(&crate::names::option_value(keep)));
    }
    // 日付・時刻のシステム仮想データセットは、keep= に細かさの列を 1 つ書かないと読めない
    if keep.is_empty() {
        if let Some(column) = crate::sys_ds::resolve_sys(dataset).ok().flatten().and_then(|ds| ds.required_keep()) {
            options = format!(" keep={column}");
        }
    }
    let catalog = catalog_for(toks, places);
    if let Some(args) = catalog.virtual_args(dataset) {
        let today = chrono::Local::now().format("%Y-%m-%d");
        let args: Vec<String> = args
            .iter()
            .filter(|a| a.required)
            .enumerate()
            .map(|(i, a)| {
                let n = i + 1;
                let value = match a.ty.as_str() {
                    "日付" => format!("'${{{n}:{today}}}'d"),
                    "日時" => format!("'${{{n}:{today} 00:00:00}}'dt"),
                    "文字列" => format!("'${{{n}:値}}'"),
                    "真偽値" => format!("${{{n}:true}}"),
                    _ => format!("${{{n}:1}}"),
                };
                format!("{value} -> {}", escape_snippet(&a.name))
            })
            .collect();
        if !args.is_empty() {
            options += &format!(" key=({})", args.join(" "));
        }
        // 行の数が決まっているもの（sys.args・文の埋め込みなど）は、rows= が要らない
        if !catalog.is_finite(dataset) {
            options += &format!(" rows=${{{}:10}}", args.len() + 1);
        }
    }
    if !condition.trim().is_empty() {
        options += &format!(" where=({})", escape_snippet(condition.trim()));
    }
    // work の中でもう使っている名前は、後ろに番号を付けて避ける（読むデータや、前のステップの結果を上書きしないように）
    let member = dataset.split_once('.').map_or(dataset, |(_, m)| m);
    let used = |name: &str| {
        let full = format!("work.{name}");
        crate::names::same(dataset, &full)
            || toks.windows(2).any(|w| match (&w[0].1, &w[1].1) {
                // 引用符で書いた名前: work.'2024 年'
                (Lex::Word(lib), Lex::Str(m)) if lib.eq_ignore_ascii_case("work.") => crate::names::same(m, name),
                // 1レベルの名前は、データセットを書く所だけで見る（同じ名前の変数があってもよい）
                (Lex::Word(k), Lex::Word(d)) if ["STREAM", "OUTPUT", "APPEND", "MODIFY", "ERASE", "LOOKUP", "FOREACH", "GROUPBY"].iter().any(|s| crate::parser::same_keyword(k, s)) && crate::names::same(d, name) => true,
                (_, Lex::Word(d)) => crate::names::same(d, &full),
                _ => false,
            })
    };
    let output = std::iter::once(member.to_string()).chain((2..).map(|n| format!("{member}{n}"))).find(|n| !used(n)).expect("空いている名前");
    // 頭に、何番目のステップで、何を読むかのコメントの行を付ける（書き換えて使う）
    let (name, out) = (escape_snippet(&written_name(dataset)), escape_snippet(&written_name(&format!("work.{output}"))));
    format!("/* STEP{number} {name}の読込 */\nstream {name}{options};\n   $0\n   output {out};\nrun;")
}

/// スクリプトに書くときのデータセット名。そのままでは読めない名前（数字で始まる・空白を含むなど）は引用符で囲む
pub fn written_name(dataset: &str) -> String {
    // OUTPUT CSV 'ファイル' の出力先は、そのまま書ける形
    if crate::parser::is_csv_file_name(dataset) {
        return dataset.to_string();
    }
    let same = |p: crate::parser::Program| p.stream.datasets == [crate::parser::DatasetItem::Name(dataset.to_string())];
    match dataset.split_once('.') {
        Some((lib, member)) if !crate::parser::parse(&format!("STREAM {dataset}; RUN;")).is_ok_and(same) => {
            format!("{lib}.'{}'", member.replace('\'', "''"))
        }
        _ => dataset.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn エクスポートのコードを差し込む() {
        // 今あるライブラリに書く: ステップを、最後に足す
        let (text, line) = with_export("LIB_W 出 'out';\nSTREAM a.b;\n   OUTPUT work.c;\nRUN;\n\n\n", None, "work.c", "出.c");
        assert_eq!(text, "LIB_W 出 'out';\nSTREAM a.b;\n   OUTPUT work.c;\nRUN;\n\nSTREAM work.c;\n   OUTPUT 出.c;\nRUN;\n");
        assert_eq!(line, 6);
        // 新しい出力先: ライブラリの文は、今あるライブラリの文の次の行に
        let (text, line) = with_export("LIB a 'in';\nSTREAM a.b;\n   OUTPUT work.c;\nRUN;", Some("CSV_W 出力 'データ/出力';"), "work.c", "出力.月次 集計");
        assert_eq!(text, "LIB a 'in';\nCSV_W 出力 'データ/出力';\nSTREAM a.b;\n   OUTPUT work.c;\nRUN;\n\nSTREAM work.c;\n   OUTPUT 出力.'月次 集計';\nRUN;\n");
        assert_eq!(line, 7);
        assert!(check(&text).iter().all(|d| d.warning), "{:?}", check(&text));
        // 空のスクリプト、改行が CRLF のスクリプト
        assert_eq!(with_export("", Some("LIB_W 出力 'out';"), "見本.顧客", "出力.顧客"), ("LIB_W 出力 'out';\n\nSTREAM 見本.顧客;\n   OUTPUT 出力.顧客;\nRUN;\n".to_string(), 3));
        assert_eq!(with_export("STREAM a.b;\r\nRUN;\r\n", None, "a.b", "w.b").0, "STREAM a.b;\r\nRUN;\r\n\r\nSTREAM a.b;\r\n   OUTPUT w.b;\r\nRUN;\r\n");
    }

    /// 部分実行でも、バインド変数の宣言（ステップの外の BIND）は残る
    #[test]
    fn live_のステップの検査() {
        // 前方一致で読む LIVE; のステップ。フロー図には、書いたとおりの「売上.明細_:」が 1 つの入力として出る
        let src = "STREAM 売上.明細_:;\n   OUTPUT work.x;\nLIVE;\n";
        assert_eq!(check(src), []);
        let steps = flow(src);
        assert!(steps.iter().all(|s| !s.broken && s.live));
        assert!(steps[0].reads.iter().any(|r| r.name == "売上.明細_:" && !r.exact), "{}", steps[0].reads.len());
        // APPEND で始めたステップは、LIVE; では閉じられない
        let bad = "BIND ds 対象 = (a);\nAPPEND bind.対象;\n   dataset = 'b';\n   INSERT;\nLIVE;\n";
        assert!(check(bad)[0].message.contains("APPEND で始めたステップは、RUN; で閉じます"));
    }

    /// ツリーのデータセットを落とすと、入れ替わる名前の場所
    #[test]
    fn 読むデータセットの名前の場所() {
        let names = |src: &str| -> Vec<String> { read_names(src).into_iter().map(|(a, b)| src[offset_of(src, a.0, a.1)..offset_of(src, b.0, b.1)].to_string()).collect() };
        let src = "LIB 売上 'data';\nSTREAM 売上.明細 keep=(a) where=(stream = 1);\n  /* lookup 注釈.x */ lookup 😀.'it''s 1 月' key=(id);\n  fore 売上.明細_:; end;\n  if a = 1 then LKUP 売上.@対象 key=a; else lookup b-c;\n  stream = 2;\n  OUTPUT work.出力;\nRUN;\nAPPEND 売上.足す; INSERT; RUN;";
        assert_eq!(names(src), ["売上.明細", "😀.'it''s 1 月'", "売上.明細_:", "売上.@対象", "b-c"]);
        // 書きかけ
        assert_eq!(names("STREAM 売上.\n"), ["売上."]);
        assert_eq!(names("STREAM ;\nSTREAM a.b;\n lookup key=(id);\n foreach"), ["a.b"]);
        // 桁は UTF-16 で数える
        assert_eq!(read_names("/*😀*/STREAM a.b;"), [((1, 14), (1, 17))]);
    }

    /// エディタの「名前をコピー」: スクリプトにそのまま貼れる形
    #[test]
    fn 名前をスクリプトに書く形にする() {
        for (name, written) in [
            ("売上.明細", "売上.明細"),
            ("Sky.Sky_1 1_41 PM", "Sky.'Sky_1 1_41 PM'"),
            ("a.it's", "a.'it''s'"),
            ("a.1月", "a.1月"), // 引用符が無くても読める
            ("sys.dfor", "sys.dfor"),
            ("bind.test", "bind.test"),
        ] {
            assert_eq!(written_name(name), written);
        }
    }

    #[test]
    fn step_source_keeps_bind_declarations() {
        let src = "BIND int a = (0);\nAPPEND bind.a; value = 1; INSERT; RUN;\nBIND int b = 1;\nSTREAM y where=(i in (@a)); OUTPUT work.o; RUN;\n";
        let second = step_source(src, 2, 2).unwrap();
        assert!(second.contains("BIND int a = (0);") && second.contains("BIND int b = 1;") && second.contains("STREAM y"), "{second}");
        assert!(!second.contains("APPEND bind.a"), "{second}");
        assert!(crate::parser::parse_script(&second).is_ok());
        let first = step_source(src, 1, 1).unwrap();
        assert!(first.contains("APPEND bind.a; value = 1; INSERT; RUN;") && !first.contains("BIND b"), "{first}");
    }

    /// 構文解析が is_keyword / expect_keyword で調べるキーワードが、すべて KEYWORDS にあること
    #[test]
    fn keywords_cover_parser() {
        let src = include_str!("parser.rs");
        for pat in ["is_keyword(\"", "expect_keyword(\""] {
            for piece in src.split(pat).skip(1) {
                let kw = &piece[..piece.find('"').unwrap()];
                if kw == "GROUP" {
                    continue; // 書き間違い（GROUP BY と分けて書いた）を案内するためだけに調べる
                }
                assert!(KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(kw)), "parser.rs のキーワード {kw} が language::KEYWORDS にありません");
            }
        }
    }

    #[test]
    fn functions_listed() {
        let f = functions();
        assert!(f.contains(&"coalesce") && f.contains(&"today"));
        assert!(f.iter().all(|n| !n.is_empty() && !n.contains(' ')));
    }

    #[test]
    fn with_root_は_root_の文を足すか書き換える() {
        // 無ければ、いちばん最初に足す（区切りは / にそろえる）
        let src = "/* 注釈 */\nLIB_W a '売上';\nSTREAM a.x;\nRUN;\n";
        let made = with_root(src, "C:\\データ\\月次");
        assert_eq!(made, format!("ROOT 'C:/データ/月次';\n{src}"));
        assert_eq!(root(&made).as_deref(), Some("C:/データ/月次"));
        // あれば、フォルダだけを書き換える（前の注釈や、後ろの文はそのまま）
        let src = "/* 注釈 */ root  \"D:/古い ''場所\" ;\nLIB_W a '売上';\n";
        assert_eq!(with_root(src, "C:/新しい"), "/* 注釈 */ root  'C:/新しい' ;\nLIB_W a '売上';\n");
        // フォルダの名前に ' があれば、\" で囲む
        assert_eq!(with_root("", "C:/it's"), "ROOT \"C:/it's\";\n");
    }

    #[test]
    fn sys_steps_は_sys_の中身が入りうるステップ() {
        // この PC から読む sys.* が無ければ、どれも入らない（計算だけで作る sys.for・sys.dfor は数えない）
        assert!(sys_steps("STREAM work.a;\n   OUTPUT b;\nRUN;\n").is_empty());
        assert!(sys_steps("STREAM sys.for keep=i rows=3;\n   LOOKUP sys.dfor key=(日 -> 基準日) keep=日付;\n   OUTPUT b;\nRUN;\nSTREAM @入力;\n   OUTPUT c;\nRUN;\n").is_empty());
        // この PC から読むものは、どれでも入る（大文字でも。内側の FOREACH・LOOKUP でも。sys に無い名前も）
        let src = "STREAM SYS.args;\n   OUTPUT a;\nRUN;\nSTREAM work.b;\n   FOREACH sys.dir key=(場所 -> dir) keep=name;\n   END;\n   OUTPUT c;\nRUN;\nSTREAM work.b;\n   LOOKUP sys.file key=(場所 -> ログ) keep=line;\n   OUTPUT d;\nRUN;\nSTREAM work.b;\n   OUTPUT e;\nRUN;\nSTREAM sys.process;\n   OUTPUT f;\nRUN;\nSTREAM sys.disk;\n   OUTPUT g;\nRUN;\nSTREAM sys.ds;\n   OUTPUT h;\nRUN;\nSTREAM sys.無い;\n   OUTPUT i;\nRUN;\nSTREAM sys.for keep=i rows=1;\n   OUTPUT j;\nRUN;\n";
        assert_eq!(sys_steps(src), [1, 2, 3, 5, 6, 7, 8]);
        // 読むステップ・その結果を読むステップ（LOOKUP でも）。関係ないステップは入らない
        let src = "STREAM work.元;\n   OUTPUT 数;\nRUN;\nSTREAM sys.env;\n   OUTPUT 環境;\nRUN;\nSTREAM work.数;\n   OUTPUT 数2;\nRUN;\nSTREAM work.数;\n   LOOKUP 環境 key=(name) keep=value;\n   OUTPUT 付き;\nRUN;\nSTREAM 付き;\n   OUTPUT 先;\nRUN;\n";
        assert_eq!(sys_steps(src), [2, 4, 5]);
        // バインド変数の値を変えたら、その後は全部
        let src = "BIND str 場所 = '';\nAPPEND bind.場所;\n   FOREACH sys.env keep=value;\n      INSERT;\n   END;\nRUN;\nSTREAM work.元;\n   x = @場所;\n   OUTPUT o;\nRUN;\n";
        assert_eq!(sys_steps(src), [1, 2]);
        // データセット型のバインド変数は、指す先が分からないので入りうるとする
        let src = "BIND ds 入力 = env;\nSTREAM work.元;\n   OUTPUT a;\nRUN;\nSTREAM sys.@入力;\n   OUTPUT b;\nRUN;\n";
        assert_eq!(sys_steps(src), [2]);
    }

    #[test]
    fn flow_は_ステップごとの読み書きを返す() {
        let src = "LIB_W a 'data';\nSTREAM a.売上;\n   LOOKUP a.顧客 key=k keep=v;\n   FOREACH sys.for keep=i rows=2;\n   END;\n   OUTPUT 明細;\n   GROUPBY work.集計 key=k sum=v;\n   OUTPUT _NULL_;\nRUN;\nSTREAM work.明細;\n   x = ;\nRUN;\nBIND ds 月 = (m1 m2); STREAM a.@月;\n   OUTPUT a.結果;\nLIVE;\n";
        let f = flow(src);
        assert_eq!(f.iter().map(|s| (s.number, s.line, s.live, s.broken)).collect::<Vec<_>>(), [(1, 2, false, false), (2, 10, false, true), (3, 13, true, false)]);
        let reads: Vec<_> = f[0].reads.iter().map(|r| (r.name.as_str(), r.how, r.line, r.exact)).collect();
        assert_eq!(reads, [("a.売上", "stream", 2, true), ("a.顧客", "lookup", 3, true), ("sys.for", "foreach", 4, true)]);
        let writes: Vec<_> = f[0].writes.iter().map(|w| (w.name.as_str(), w.line, w.group_by)).collect();
        assert_eq!(writes, [("work.明細", 6, false), ("work.集計", 7, true)]);
        assert!(f[1].reads.is_empty() && f[1].writes.is_empty());
        assert_eq!((f[2].reads[0].name.as_str(), f[2].reads[0].exact, f[2].writes[0].name.as_str()), ("a.@月", false, "a.結果"));
        // work のデータセットを指すバインド変数（@名前）は、work.@名前 にそろえる
        let f = flow("BIND ds 作業 = (w1);\nSTREAM @作業;\n   OUTPUT @作業;\nRUN;\n");
        assert_eq!((f[0].reads[0].name.as_str(), f[0].reads[0].exact, f[0].writes[0].name.as_str()), ("work.@作業", false, "work.@作業"));
    }

    #[test]
    fn check_は_ステップごとの誤りと_work_の注意を返す() {
        // 誤りは、ステップごとに最初の1つ
        let d = check("STREAM a.b;\n   x = 1\nRUN;\nSTREAM a.c;\n   y = ;\nRUN;\n");
        assert_eq!(d.iter().map(|d| (d.line, d.warning)).collect::<Vec<_>>(), [(2, false), (5, false)], "{d:?}");
        // 前のステップが書き出さない work のデータセットを読むと注意（1レベルの名前も work。LOOKUP・FOREACH も見る）
        let src = "STREAM a.b;\n   OUTPUT work.x;\n   GROUPBY 集計 key=k sum=v;\nRUN;\nSTREAM work.x;\n   LOOKUP WORK.集計 key=k keep=v;\n   LOOKUP work.無い key=k keep=(v -> w);\n   FOREACH 別 keep=z;\n   END;\n   OUTPUT work.y;\nRUN;\nSTREAM work.昔;\n   OUTPUT _NULL_;\nRUN;\n";
        let d = check(src);
        assert!(d.iter().all(|d| d.warning), "{d:?}");
        assert_eq!(d.iter().map(|d| (d.line, d.col, d.end_col)).collect::<Vec<_>>(), [(7, 11, 18), (8, 12, 13), (12, 8, 14)], "{d:?}");
        assert!(d[0].message.starts_with("work.無い は、このスクリプトの前のステップでは書き出していません"), "{}", d[0].message);
        assert!(d[1].message.starts_with("work.別 は、"), "{}", d[1].message);
        // 同じステップで書き出すものは、読む時点ではまだ無い
        assert_eq!(check("STREAM work.a;\n   OUTPUT work.a;\nRUN;\n").len(), 1);
        // バインド変数・ほかのライブラリは見ない。前のステップが書きかけなら、注意は出さない
        assert!(check("BIND ds 元 = b;\nSTREAM a.@元;\n   OUTPUT work.z;\nRUN;\nSTREAM @元;\n   OUTPUT work.z2;\nRUN;\n").is_empty());
        let d = check("STREAM a.b;\n   x = ;\nRUN;\nSTREAM work.x;\n   OUTPUT work.y;\nRUN;\n");
        assert_eq!(d.iter().map(|d| (d.line, d.warning)).collect::<Vec<_>>(), [(2, false)], "{d:?}");
    }

    #[test]
    fn check_ok_and_error() {
        assert!(check("LIB_W a 'data';\nSTREAM a.b;\n   x = 1;\nRUN;\n").is_empty());
        // ; の抜け: 忘れた行の、最後の語に線を引く
        let d = check("STREAM a.b;\n   x = 1\nRUN;\n");
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].line, d[0].col, d[0].end_col), (2, 8, 9), "{:?}", d[0]);
        assert!(!d[0].message.contains("行目"), "位置はメッセージに入れない: {}", d[0].message);
    }

    #[test]
    fn check_columns_in_utf16() {
        // 😀 は UTF-16 で2つ分。その後ろの語の桁がずれないこと
        let src = "STREAM a.b;\n   x = '😀' 合計;\nRUN;\n";
        let d = check(src);
        assert_eq!(d.len(), 1, "{d:?}");
        assert_eq!((d[0].line, d[0].col, d[0].end_col), (2, 13, 15), "{:?}", d[0]);
    }

    #[test]
    fn check_error_at_end() {
        // 行の終わりより後（ファイルの終わり）でも、1文字分の範囲になる
        let d = diagnostic_at("abc", 1, 4, "x".into());
        assert_eq!((d.col, d.end_col), (4, 5));
    }

    fn labels(src: &str, line: usize, col: usize) -> Vec<(String, CompletionKind, u8)> {
        complete(src, line, col, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"))).into_iter().map(|c| (c.label, c.kind, c.order)).collect()
    }

    fn has(list: &[(String, CompletionKind, u8)], label: &str, kind: CompletionKind) -> bool {
        list.iter().any(|(l, k, _)| l == label && *k == kind)
    }

    #[test]
    fn complete_statement_start_and_middle() {
        let src = "LIB_W 売上 'data';\nSTREAM 売上.明細 ;\n   合計 += 売上;\n   \nRUN;\n";
        // 4行目の頭（文の頭）: キーワードが先、オプション・関数は出さない、名前は出す
        let l = labels(src, 4, 4);
        assert!(has(&l, "LOOKUP", CompletionKind::Keyword));
        assert!(!l.iter().any(|(_, k, _)| *k == CompletionKind::Option));
        assert!(has(&l, "合計", CompletionKind::Name));
        assert!(!has(&l, "売上.明細", CompletionKind::Name), "lib.member は名前に入れない");
        let kw = l.iter().find(|(l, ..)| l == "LOOKUP").unwrap().2;
        let nm = l.iter().find(|(l, ..)| l == "合計").unwrap().2;
        assert!(kw < nm, "文の頭はキーワードが先");
        // 文の途中（STREAM 売上.明細 の後）: オプション・関数も出す
        let l = labels(src, 2, 14);
        assert!(has(&l, "where=", CompletionKind::Option));
        assert!(has(&l, "round", CompletionKind::Function));
        let c = complete(src, 2, 14, std::path::Path::new(""));
        assert_eq!(c.iter().find(|c| c.label == "round").unwrap().insert, "round($0)");
        assert_eq!(c.iter().find(|c| c.label == "where=").unwrap().insert, "where=");
    }

    #[test]
    fn complete_binds() {
        let src = "LIB_W 売上 'data';\nBIND str 対象 = ('東京' '大阪');\nBIND ds 元 = 顧客マスタ;\n\nSTREAM 売上.@元 where=(x in (@));\n   y = 1;\nRUN;\n";
        // @ の後は、宣言してあるバインド変数だけ
        let c = complete(src, 5, 28, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")));
        let names: Vec<(&str, &str)> = c.iter().map(|c| (c.label.as_str(), c.detail.as_str())).collect();
        assert_eq!(names, [("@対象", "バインド変数（文字列）"), ("@元", "バインド変数（データセット）")]);
        // 文の途中: @ を付けた形で出す。宣言の名前そのもの・@元 は、名前の候補に入れない
        let l = labels(src, 5, 15);
        assert!(has(&l, "@対象", CompletionKind::Name) && !has(&l, "対象", CompletionKind::Name) && !has(&l, "元", CompletionKind::Name));
        // ライブラリ名.@ の後: 入れるのは @名前 だけ（ライブラリ名は、もう書いてある）
        let src2 = "LIB_W 売上 'data';\nBIND ds 元 = 顧客マスタ;\nSTREAM 売上.@\n";
        let found = complete(src2, 3, 12, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")));
        assert_eq!(found.iter().map(|c| c.insert.as_str()).collect::<Vec<_>>(), ["@元"]);
        // STREAM 売上.@元 の文では、手本のデータセット（売上.顧客マスタ）の列が先に出る
        let col = l.iter().find(|(l, ..)| l == "顧客名").unwrap();
        assert_eq!((col.1, col.2), (CompletionKind::Column, 0));
        // 文の頭では出さない
        assert!(!has(&labels(src, 6, 4), "@対象", CompletionKind::Name));
    }

    #[test]
    fn hover_binds() {
        let src = "LIB_W 売上 'data';\nBIND str 対象 = ('東京' '大阪');\nBIND ds 元 = 顧客マスタ;\nSTREAM 売上.@元 where=(x in (@対象) or x = @無い);\nRUN;\n";
        let h = hover_at(src, 4, 10).unwrap();
        assert!(h.markdown.contains("BIND ds 元 = 顧客マスタ;") && h.markdown.contains("| 顧客名 | 文字列 |"), "{}", h.markdown);
        assert_eq!((h.col, h.end_col), (8, 13));
        let h = hover_at(src, 4, 29).unwrap();
        assert!(h.markdown.contains("バインド変数（文字列）") && h.markdown.contains("BIND str 対象 = ('東京' '大阪');"), "{}", h.markdown);
        assert!(hover_at(src, 4, 40).unwrap().markdown.contains("宣言されていません"));
    }

    #[test]
    fn complete_lookup_template() {
        let template = |src: &str, line: usize, col: usize| complete(src, line, col, std::path::Path::new(".")).into_iter().find(|c| c.label.starts_with("LOOKUP ＋")).map(|c| c.insert);
        let src = "STREAM a.b;\n   a = 1;\n   LO\nRUN;\n";
        let text = template(src, 3, 6).unwrap();
        assert_eq!(text, "lookup ${1:データセット} in=b key=($2) keep=($3);\nif b = 0 then do;\n   $0\nend;");
        // 書き終えた形が読める
        let filled = text.replace("${1:データセット}", "a.c").replace("$2", "k").replace("$3", "v").replace("$0", "x = 1;");
        assert!(crate::parser::parse(&src.replace("LO\n", &(filled + "\n"))).is_ok());
        // 文の途中・STREAM の外では出さない
        assert!(template(src, 2, 8).is_none() && template("\nSTREAM a.b;\nRUN;\n", 1, 1).is_none() && template(src, 5, 1).is_none());
    }

    #[test]
    fn complete_nothing_in_comment_string_or_after_dot() {
        let src = "/* 注釈 */ STREAM a.b; x = 'abc'; RUN;";
        assert!(complete(src, 1, 6, std::path::Path::new("")).is_empty(), "注釈の中");
        assert!(complete(src, 1, 28, std::path::Path::new("")).is_empty(), "文字列の中");
        assert!(!complete(src, 1, 31, std::path::Path::new("")).is_empty(), "文字列の後");
        assert!(!complete(src, 1, 12, std::path::Path::new("")).is_empty(), "注釈の後");
        assert!(complete(src, 1, 19, std::path::Path::new("")).is_empty(), "定義されていないライブラリ a. の後");
    }

    #[test]
    fn complete_names_skip_typing_word_and_options() {
        // 打ちかけの語そのもの・オプション名（keep=）・キーワードは名前に入れない。大文字小文字だけ違う名前は1つ
        let src = "STREAM a.b keep=x;\n   Total = 1;\n   TOTAL = 2;\n   To\nRUN;";
        let l = labels(src, 4, 6);
        let names: Vec<_> = l.iter().filter(|(_, k, _)| *k == CompletionKind::Name).map(|(l, ..)| l.as_str()).collect();
        assert_eq!(names, ["x", "Total"]);
    }

    #[test]
    fn offset_of_utf16() {
        let src = "a😀b\ncd";
        assert_eq!(&src[offset_of(src, 1, 4)..], "b\ncd");
        assert_eq!(&src[offset_of(src, 2, 2)..], "d");
        assert_eq!(offset_of(src, 9, 1), src.len());
    }

    #[test]
    fn complete_datasets_after_dot() {
        // 構文の誤りがあっても LIB を拾い、lib. の後にそのライブラリのデータセットを出す
        let src = "LIB_W 売上 'data';\nSTREAM 売上.顧\n   x = = ;\n";
        let l = labels(src, 2, 14);
        assert!(has(&l, "顧客マスタ", CompletionKind::Dataset), "{l:?}");
        assert!(l.iter().all(|(_, k, _)| *k == CompletionKind::Dataset), "lib. の後はデータセットだけ");
        // sys. の後はシステム仮想データセット
        let l = labels("STREAM sys.", 1, 12);
        assert!(has(&l, "dfor", CompletionKind::Dataset));
    }

    #[test]
    fn complete_columns_of_statement_first() {
        // 今の文（LOOKUP）のデータセットの列が一番上。STREAM のデータセットの列も出す
        let src = "LIB_W 売上 'data';\nSTREAM 売上.売上明細;\n   LOOKUP 売上.顧客マスタ keep= ;\nRUN;\n";
        let l = labels(src, 3, 24);
        let cust = l.iter().find(|(l, ..)| l == "顧客名").expect("顧客マスタの列");
        assert_eq!(cust.1, CompletionKind::Column);
        assert_eq!(cust.2, 0, "今の文のデータセットの列が先");
        let c = complete(src, 3, 24, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")));
        let d = &c.iter().find(|c| c.label == "顧客名").unwrap().detail;
        assert!(d.contains("文字列") && d.contains("売上.顧客マスタ"), "{d}");
        // 列は名前として二重に出さない
        assert_eq!(l.iter().filter(|(l, ..)| l == "顧客名").count(), 1);
    }

    /// 一覧の語（キーワード・オプション・集計・関数）に、すべて説明があること
    #[test]
    fn docs_cover_all_words() {
        use crate::syntax_docs;
        let has = |docs: &[syntax_docs::Doc], w: &str| docs.iter().any(|d| d.0.eq_ignore_ascii_case(w));
        for k in KEYWORDS {
            // 短い形は、元の名前の説明を出す（hover）
            let k = crate::parser::SHORT_KEYWORDS.iter().find(|(short, _)| short == k).map_or(*k, |(_, full)| *full);
            assert!(has(syntax_docs::KEYWORDS, k), "キーワード {k} の説明がありません（syntax_docs.rs）");
        }
        for o in OPTIONS.iter().chain(AGGREGATES) {
            assert!(has(syntax_docs::OPTIONS, o), "オプション {o} の説明がありません（syntax_docs.rs）");
        }
        for f in functions() {
            assert!(has(syntax_docs::FUNCTIONS, f), "関数 {f} の説明がありません（syntax_docs.rs）");
        }
    }

    #[test]
    fn steps_of_script() {
        let src = "LIB_W a 'x';\nSTREAM a.あ; /* STREAM b; */\n  y = ;\nRUN;\nLIB b 'y';\nstream b.p;\n  s = 'STREAM c;';\nRUN;\nSTREAM b.q;\n  x = 1;\nSTREAM b.r; OUTPUT z; LIVE interval=3;\n";
        let found = steps(src);
        assert_eq!(found.iter().map(|s| s.line).collect::<Vec<_>>(), [2, 6, 9, 11]);
        assert!(src[found[1].range.clone()].starts_with("stream b.p;") && src[found[1].range.clone()].ends_with("RUN;"));
        assert!(src[found[3].range.clone()].ends_with("LIVE interval=3;"));
        // 1つだけ: 前の LIB は残り、書きかけのほかのステップは消える。行は変わらない
        let one = step_source(src, 2, 2).unwrap();
        let script = crate::parser::parse_script(&one).unwrap();
        assert_eq!((script.steps.len(), script.steps[0].stream.line, script.steps[0].libnames.len()), (1, 6, 2));
        assert_eq!(one.lines().count(), src.lines().count());
        // 閉じ忘れたステップは、そのステップの誤りとして出る
        assert!(crate::parser::parse_script(&step_source(src, 3, 3).unwrap()).is_err());
        // ここまで: 1〜2 番目。1番目の誤りは元の行・桁で出る
        let e = crate::parser::parse_script(&step_source(src, 1, 2).unwrap()).unwrap_err();
        assert_eq!((e.line, e.col), (3, 7));
        assert!(step_source(src, 5, 5).is_none() && step_source(src, 0, 1).is_none());
        assert!(steps("").is_empty());
    }

    /// 落とした結果のスクリプト（書き換える所は値だけにし、$0 は | にする）
    fn dropped(src: &str, line: usize, dataset: &str) -> String {
        let base = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"));
        let DropPlan::Insert { start, end, snippet } = drop_dataset(src, line, dataset, &[], base) else { panic!("STREAM の内側と見なした") };
        // 頭のコメントの行は、別に確かめる（drop_outside_stream）。ここでは外して、文だけを見る
        let is_comment = |l: &&str| l.starts_with("/* STEP") && l.ends_with("の読込 */");
        assert_eq!(snippet.split('\n').filter(is_comment).count(), 1, "{snippet}");
        let mut text = snippet.split('\n').filter(|l| !is_comment(l)).collect::<Vec<_>>().join("\n").replace("$0", "|");
        while let Some(i) = text.find("${") {
            let close = i + text[i..].find('}').unwrap();
            let value = text[i..close].split_once(':').unwrap().1.to_string();
            text.replace_range(i..=close, &value);
        }
        format!("{}{text}{}", &src[..offset_of(src, start.0, start.1)], &src[offset_of(src, end.0, end.1)..])
    }

    #[test]
    fn drop_outside_stream() {
        // 頭に、何をするステップかのコメントの行が付く
        let DropPlan::Insert { snippet, .. } = drop_dataset("", 1, "売上.明細", &[], std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"))) else { panic!() };
        assert_eq!(snippet, "/* STEP1 売上.明細の読込 */\nstream 売上.明細;\n   $0\n   output work.明細;\nrun;");
        // 番号は、入れる場所より前にあるステップの数 + 1
        let numbered = |src: &str, line| match drop_dataset(src, line, "売上.明細", &[], std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"))) {
            DropPlan::Insert { snippet, .. } => snippet.trim_start().split(' ').nth(1).unwrap().to_string(),
            p => panic!("{p:?}"),
        };
        let two = "STREAM a.b;\nRUN;\n\nSTREAM a.c;\nRUN;\n\n";
        assert_eq!([numbered(two, 1), numbered(two, 3), numbered(two, 6)], ["STEP1", "STEP2", "STEP3"]);
        let new = "stream 売上.明細;\n   |\n   output work.明細;\nrun;";
        let lib = "LIB_W 売上 'data';";
        assert_eq!(dropped("", 1, "売上.明細"), new);
        // 空の行は置き換え、前後は1行あける
        assert_eq!(dropped(&format!("{lib}\n\n"), 2, "売上.明細"), format!("{lib}\n\n{new}\n"));
        assert_eq!(dropped(&format!("{lib}\n\nSTREAM a.b;\nRUN;"), 2, "売上.明細"), format!("{lib}\n\n{new}\n\nSTREAM a.b;\nRUN;"));
        // 文字のある行は、その手前。末尾より後ろは最後
        assert_eq!(dropped(&format!("{lib}\nSTREAM a.b;\nRUN;"), 2, "売上.明細"), format!("{lib}\n\n{new}\n\nSTREAM a.b;\nRUN;"));
        assert_eq!(dropped(lib, 2, "売上.明細"), format!("{lib}\n\n{new}\n"));
        assert_eq!(dropped(&format!("{lib}\n"), 3, "売上.明細"), format!("{lib}\n\n{new}\n"));
        // LIB より前・注釈の途中に落としたら、その後ろに下げる
        assert_eq!(dropped(&format!("\n{lib}\n"), 1, "売上.明細"), format!("\n{lib}\n\n{new}"));
        assert_eq!(dropped("/* a\n b\n*/\n", 2, "work.x"), "/* a\n b\n*/\n\nstream work.x;\n   |\n   output work.x2;\nrun;");
        // Windows の改行・絵文字のある行でも位置がずれない
        assert_eq!(dropped("/* 😀 */", 2, "work.x"), "/* 😀 */\n\nstream work.x;\n   |\n   output work.x2;\nrun;\n");
        assert_eq!(dropped("LIB_W a 'x';\r\n\r\n", 2, "work.x"), "LIB_W a 'x';\r\n\nstream work.x;\n   |\n   output work.x2;\nrun;\r\n");
    }

    #[test]
    fn drop_output_name() {
        let output = |src: &str, dataset: &str| {
            let text = dropped(src, 99, dataset);
            assert!(crate::parser::parse_script(&text.replace('|', "")).is_ok(), "{text}");
            text.rsplit_once("output ").unwrap().1.split_once(';').unwrap().0.to_string()
        };
        assert_eq!(output("", "売上.明細"), "work.明細");
        assert_eq!(output("STREAM a.b; 明細 = 1; RUN;", "売上.明細"), "work.明細");
        assert_eq!(output("STREAM a.b; OUTPUT WORK.明細; RUN;", "売上.明細"), "work.明細2");
        assert_eq!(output("STREAM a.b; OUTPUT 明細; OUTPUT work.明細2; RUN;", "売上.明細"), "work.明細3");
        assert_eq!(output("", "sys.for"), "work.for");
        // 選んだ列
        let base = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"));
        let snippet = |dataset: &str, keep: &[&str]| match drop_dataset("", 1, dataset, &keep.iter().map(|k| k.to_string()).collect::<Vec<_>>(), base) {
            DropPlan::Insert { snippet, .. } => snippet.lines().nth(1).unwrap().to_string(),
            p => panic!("{p:?}"),
        };
        assert_eq!(snippet("売上.明細", &["顧客ID"]), "stream 売上.明細 keep=顧客ID;");
        assert_eq!(snippet("売上.明細", &["顧客ID", "売上"]), "stream 売上.明細 keep=(顧客ID 売上);");
        assert_eq!(snippet("sys.for", &["i"]), "stream sys.for keep=i rows=${1:10};");
        // 読む行の範囲（where=）
        let ranged = |condition: &str| match drop_stream("", 1, "売上.明細", &[], condition, base) {
            DropPlan::Insert { snippet, .. } => snippet.lines().nth(1).unwrap().to_string(),
            p => panic!("{p:?}"),
        };
        assert_eq!(ranged(" 売上 >= 100 "), "stream 売上.明細 where=(売上 >= 100);");
        assert_eq!(ranged(""), "stream 売上.明細;");
        // そのままでは書けない名前
        assert_eq!(output("", "売上.2024 年"), "work.'2024 年'");
        assert_eq!(output("STREAM a.b; OUTPUT work.'2024 年'; RUN;", "売上.2024 年"), "work.'2024 年2'");
    }

    #[test]
    fn drop_inside_stream_and_special_names() {
        let base = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"));
        let src = "STREAM a.b;\n   x = 1;\nRUN;\n\nSTREAM a.c;\n\nRUN;\n";
        let step = |line| match drop_dataset(src, line, "a.z", &[], base) {
            DropPlan::Inside { step } => Some(step),
            _ => None,
        };
        // STREAM の行そのものは手前に入るので外。RUN; の行の手前は内側
        assert_eq!([1, 2, 3, 4, 5, 6, 7, 8].map(step), [None, Some(1), Some(1), None, None, Some(2), Some(2), None]);
        // 仮想データセットは key= と rows= 付き。そのまま構文が通る
        assert!(dropped("", 1, "sys.for").starts_with("stream sys.for rows=10;"));
        // 行の数が決まっているものには、rows= を付けない
        assert!(dropped("", 1, "sys.args").starts_with("stream sys.args;"), "{}", dropped("", 1, "sys.args"));
        let day = dropped("", 1, "sys.dfor");
        assert!(day.starts_with("stream sys.dfor keep=日付 key=('20") && day.contains("'d -> 基準日) rows=10;"), "{day}");
        assert!(crate::parser::parse(&day.replace('|', "")).is_ok(), "{day}");
        assert!(crate::parser::parse(&dropped("", 1, "sys.tfor").replace('|', "")).is_ok());
        // - は名前の一部なので、そのまま書ける。引用符が要るのは、空白などを含む名前
        assert!(dropped("", 1, "速度.t2024-01-01_a").starts_with("stream 速度.t2024-01-01_a;"));
        assert!(dropped("", 1, "速度.a b").starts_with("stream 速度.'a b';"));
    }

    #[test]
    fn libraries_for_tree() {
        let base = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base"));
        // 書きかけで構文に誤りがあっても出す。同じ名前は後のもの、注釈の中は拾わない
        let src = "LIB_W a 'no_such';\nLIB_W 売上 'x';\nLIB_W 売上 'data';\nLIB s 's3://b/x';\n/* LIB c 'data'; */\nSTREAM 売上.";
        let libs = libraries(src, base);
        let got: Vec<(&str, &str, bool)> = libs.iter().map(|l| (l.name.as_str(), l.path.as_str(), l.note.is_some())).collect();
        assert_eq!(got, [("a", "no_such", true), ("売上", "data", false), ("s", "s3://b/x", true), ("work", "", true), ("bind", "", true), ("sys", "", false)]);
        // 前の実行の work があれば、その中も見られる
        let places = Places { base, work: Some(&base.join("data")) };
        assert!(libraries(src, places).iter().any(|l| l.name == "work" && l.note.is_none()));
        assert!(members(src, places, "WORK").contains(&"顧客マスタ".to_string()));
        assert!(!columns(src, places, "work.顧客マスタ").is_empty());
        assert!(members(src, base, "売上").contains(&"顧客マスタ".to_string()));
        assert!(members(src, base, "a").is_empty());
        assert!(columns(src, base, "売上.顧客マスタ").contains(&("顧客名".to_string(), "文字列".to_string())));
        assert!(!columns(src, base, "sys.dfor").is_empty());
    }

    fn hover_at(src: &str, line: usize, col: usize) -> Option<Hover> {
        hover(src, line, col, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")))
    }

    /// ライブラリの文を差し込む所: 最後のライブラリの文（か ROOT）の次の行。無ければ、いちばん最初
    #[test]
    fn 補完は書けない名前を引用符で囲む() {
        let dir = crate::library::WorkDir::create(None).unwrap();
        for name in ["売上.csv", "sky 1_28 PM.csv", "2026.csv", "it's.csv"] {
            std::fs::write(dir.path().join(name), "a\n1\n").unwrap();
        }
        let src = format!("CSV 取込 '{}';\nSTREAM 取込.", dir.path().display().to_string().replace('\\', "/"));
        let mut got: Vec<(String, String)> = complete(&src, 2, 11, std::path::Path::new("")).into_iter().map(|c| (c.label, c.insert)).collect();
        got.sort();
        let want = [("2026", "2026"), ("it's", "'it''s'"), ("sky 1_28 PM", "'sky 1_28 PM'"), ("売上", "売上")];
        assert_eq!(got, want.map(|(l, i)| (l.to_string(), i.to_string())));
        // 入れた形のまま、読める
        assert!(crate::parser::parse("CSV 取込 'x';\nSTREAM 取込.'sky 1_28 PM';\n OUTPUT work.a;\nRUN;").is_ok());
    }

    #[test]
    fn ライブラリの文を読んで置き換える() {
        let src = "ROOT 'r';\nCSV 取込 'a' start=2;\ncsv 取込 'データ/b' Parser=auto delimiter=tab null='-'; /* 後ろ */\nEXCEL 帳票 'x.xlsx';\nSTREAM 取込.a;\nRUN;\n";
        let s = library_statement(src, "取込").unwrap();
        assert_eq!((s.kind, s.path.as_str()), ("csv", "データ/b"));
        assert_eq!(s.options, [("parser".to_string(), "auto".to_string()), ("delimiter".into(), "tab".into()), ("null".into(), "-".into())]);
        assert_eq!(&src[s.start..s.end], "csv 取込 'データ/b' Parser=auto delimiter=tab null='-';");
        assert_eq!(library_statement(src, "帳票").unwrap().kind, "excel");
        assert_eq!(library_statement(src, "無い"), None);
        let new = replace_library(src, "取込", "CSV 取込 'c';").unwrap();
        assert_eq!(new, "ROOT 'r';\nCSV 取込 'a' start=2;\nCSV 取込 'c'; /* 後ろ */\nEXCEL 帳票 'x.xlsx';\nSTREAM 取込.a;\nRUN;\n");
        assert_eq!(replace_library(src, "無い", "x"), None);
    }

    #[test]
    fn ライブラリの文を差し込む() {
        let add = "EXCEL 帳票 'a.xlsx';";
        assert_eq!(with_library("", add), "EXCEL 帳票 'a.xlsx';\n");
        assert_eq!(with_library("STREAM a;\nRUN;\n", add), "EXCEL 帳票 'a.xlsx';\nSTREAM a;\nRUN;\n");
        assert_eq!(with_library("ROOT 'C:/x';\nSTREAM a;\nRUN;\n", add), "ROOT 'C:/x';\nEXCEL 帳票 'a.xlsx';\nSTREAM a;\nRUN;\n");
        assert_eq!(
            with_library("ROOT 'C:/x';\r\nLIB 売上 'data'; /* 元 */\r\nCSV 取込\r\n  'csv' delimiter=tab;\r\n\r\nSTREAM a;\r\n   csv = 1;\r\nRUN;\r\n", add),
            "ROOT 'C:/x';\r\nLIB 売上 'data'; /* 元 */\r\nCSV 取込\r\n  'csv' delimiter=tab;\r\nEXCEL 帳票 'a.xlsx';\r\n\r\nSTREAM a;\r\n   csv = 1;\r\nRUN;\r\n"
        );
        assert_eq!(with_library("LIB 売上 'data';", add), "LIB 売上 'data';\nEXCEL 帳票 'a.xlsx';\n");
    }

    /// ステップの中の「csv = 1;」は、ライブラリの文ではない（ステップの範囲が、そこで切れない）
    #[test]
    fn 文の名前と同じ名前の変数() {
        let src = "CSV 取込 'data';\nSTREAM 取込.a;\n   csv = 1;\n   lib = csv;\n   odbc = lib;\n   OUTPUT work.r;\nRUN;\n";
        let found = steps(src);
        assert_eq!(found.len(), 1);
        assert!(src[found[0].range.clone()].trim_end().ends_with("RUN;"), "{:?}", &src[found[0].range.clone()]);
        assert_eq!(libnames(&lex(src, src.len()).0).len(), 1);
    }

    #[test]
    fn hover_words() {
        let src = "LIB_W 売上 'data';\nSTREAM 売上.顧客マスタ where=(round(x, 1) > 0);\n   y = 顧客名; /* LOOKUP */\nRUN;\n";
        // キーワード（小文字でも）
        let h = hover_at(src, 1, 3).unwrap();
        assert!(h.markdown.contains("LIB_W 名前 'フォルダ'"), "{}", h.markdown);
        assert_eq!((h.line, h.col, h.end_col), (1, 1, 6));
        // オプション（= が続く）・関数（( が続く）
        assert!(hover_at(src, 2, 20).unwrap().markdown.contains("where=(条件)"));
        assert!(hover_at(src, 2, 28).unwrap().markdown.contains("単位の倍数"));
        // データセット名: 列と型の一覧。範囲は lib.member 全体
        let h = hover_at(src, 2, 12).unwrap();
        assert!(h.markdown.contains("| 顧客名 | 文字列 |"), "{}", h.markdown);
        assert_eq!((h.col, h.end_col), (8, 16));
        // 列名
        let h = hover_at(src, 3, 9).unwrap();
        assert!(h.markdown.contains("**顧客名**: 文字列（売上.顧客マスタ の列）"), "{}", h.markdown);
        // 注釈の中・ただの名前・空白は出さない
        assert!(hover_at(src, 3, 19).is_none());
        assert!(hover_at(src, 3, 4).is_none());
        assert!(hover_at(src, 3, 2).is_none());
        // 無いデータセット
        let h = hover_at("LIB_W 売上 'data';\nSTREAM 売上.無い;", 2, 10).unwrap();
        assert!(h.markdown.contains("このデータセットはありません"));
    }

    #[test]
    fn complete_aggregate_columns_by_type() {
        // sum= の中は数値の列だけ、min= は文字列なども出す
        let src = "LIB_W 売上 'data';\nSTREAM 売上.売上明細;\n   GROUPBY 売上.x key=顧客ID sum=   min= ;\nRUN;\n";
        let cols = |col: usize| -> Vec<(String, String)> {
            complete(src, 3, col, std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")))
                .into_iter()
                .filter(|c| c.kind == CompletionKind::Column)
                .map(|c| (c.label, c.detail))
                .collect()
        };
        let all = cols(37);
        assert!(all.iter().any(|(_, d)| d.starts_with("文字列")), "min= は文字列の列も出す: {all:?}");
        let sum = cols(30);
        assert!(!sum.is_empty() && sum.iter().all(|(_, d)| d.starts_with("整数") || d.starts_with("実数")), "sum= は数値の列だけ: {sum:?}");
    }

    #[test]
    fn output_csv_の補完と図と差し込み() {
        let src = "STREAM a.b;\n   OUTPUT CSV 'out/売上.csv' ;\nRUN;";
        let labels = |col: usize| complete(src, 2, col, std::path::Path::new(".")).into_iter().map(|c| c.label).collect::<Vec<_>>();
        assert!(labels(28).contains(&"encoding=".to_string()));
        assert!(!labels(11).contains(&"encoding=".to_string()));
        assert_eq!(flow(src)[0].writes[0].name, "CSV 'out/売上.csv'");
        let (text, _) = with_export("LIB a 'in';\n", None, "a.b", "CSV 'out/売上.csv' encoding=utf8_bom");
        assert_eq!(text, "LIB a 'in';\n\nSTREAM a.b;\n   OUTPUT CSV 'out/売上.csv' encoding=utf8_bom;\nRUN;\n");
        assert_eq!(check(&text).iter().filter(|d| !d.warning).count(), 0);
    }
}
