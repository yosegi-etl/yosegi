//! ツリーのデータセットを STREAM の内側に落としたときの、LOOKUP / FOREACH の挿入（ui/ のエディタが使う）。
//! ウインドウに出す列と変数を lookup_form が調べ、選んだ結果を lookup_text が文にする。
//! 書きかけのスクリプトでも使えるように、構文解析ではなく language::lex の字句で調べる

use crate::catalog::{Catalog, ColumnInfo};
use crate::language::{catalog_for, escape_snippet, lex, offset_of, steps, written_name, DropPlan, Lex, Places};
use crate::names::same;

/// ウインドウに出す参照データの列
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormColumn {
    pub name: String,
    pub ty: String,
    /// 仮想データセットの引数（key= で渡す）
    pub arg: bool,
    /// 省略できない引数
    pub required: bool,
    /// key= の相手として最初から選んでおく変数
    pub variable: Option<String>,
    /// 同じ名前の変数が、もう PDV にある（keep= で受け取ると上書きになる）
    pub exists: bool,
    /// スクリプトに書ける名前か（空白・記号を含む列名は、まだ書けない）
    pub writable: bool,
}

/// ウインドウに出すもの
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupForm {
    pub is_virtual: bool,
    /// どんな入力にも1行を返すデータセット（文の埋め込み）。見つからないときの処理（in= と IF）は勧めない
    pub always_found: bool,
    pub columns: Vec<FormColumn>,
    /// 落とした所で使える変数（名前と型。型が分からなければ空）
    pub variables: Vec<ColumnInfo>,
    /// in= に使う、まだ使っていない名前（a, b, ...）
    pub flag: String,
}

/// ウインドウで選んだもの
#[derive(Debug, Clone, Default)]
pub struct LookupChoice {
    /// true なら FOREACH、false なら LOOKUP
    pub foreach: bool,
    /// key= の (列, 変数や定数)
    pub keys: Vec<(String, String)>,
    /// keep= の (列, 受け取る変数)
    pub vars: Vec<(String, String)>,
    /// sortkey= の列（FOREACH で、行を回す順番）
    pub order: Option<String>,
    /// rows=（仮想データセットの FOREACH）
    pub rows: Option<String>,
    /// in= の変数。LOOKUP で、見つからないときの処理（IF 変数 = 0 THEN do; ... END;）も入れる
    pub flag: Option<String>,
}

type Tok<'a> = (usize, Lex<'a>);

/// 1つの文（始まり, 終わり（; の後ろ）, 字句）
struct Stmt<'t, 'a> {
    start: usize,
    end: usize,
    toks: &'t [Tok<'a>],
}

impl Stmt<'_, '_> {
    fn first_is(&self, word: &str) -> bool {
        matches!(self.toks[0].1, Lex::Word(w) if crate::parser::same_keyword(w, word))
    }

    /// 中のブロックを始める文（FOREACH ...; / ... do;）
    fn opens(&self) -> bool {
        let last_word = self.toks.iter().rev().find(|(_, t)| *t != Lex::Sym(';'));
        self.first_is("FOREACH") || matches!(last_word, Some((_, Lex::Word(w))) if w.eq_ignore_ascii_case("do"))
    }
}

/// line 行目を含むステップの文
fn step_stmts<'t, 'a>(src: &str, toks: &'t [Tok<'a>], line: usize) -> Option<(std::ops::Range<usize>, Vec<Stmt<'t, 'a>>)> {
    let at = offset_of(src, line, 1);
    let range = steps(src).into_iter().map(|s| s.range).find(|r| r.start < at && at < r.end)?;
    let stmts = toks
        .split_inclusive(|(_, t)| *t == Lex::Sym(';'))
        .map(|t| Stmt { start: t[0].0, end: if t[t.len() - 1].1 == Lex::Sym(';') { t[t.len() - 1].0 + 1 } else { src.len() }, toks: t })
        .filter(|s| range.contains(&s.start))
        .collect();
    Some((range, stmts))
}

/// データセット（lib.member）を line 行目（STREAM の内側）に落としたときに、ウインドウに出すもの
pub fn lookup_form<'a>(src: &str, line: usize, dataset: &str, places: impl Into<Places<'a>>) -> LookupForm {
    let (toks, _) = lex(src, src.len());
    let catalog = catalog_for(&toks, places.into());
    let at = offset_of(src, line, 1);
    let variables = match step_stmts(src, &toks, line) {
        Some((_, stmts)) => variables_of(stmts.iter().filter(|s| s.start < at).map(|s| s.toks), &catalog),
        None => Vec::new(),
    };
    let args = catalog.virtual_args(dataset);
    let is_virtual = args.is_some();
    let args = args.unwrap_or_default();
    let columns: Vec<FormColumn> = catalog
        .choosable_columns(dataset)
        .into_iter()
        .map(|(name, ty)| {
            let arg = args.iter().find(|a| a.name == name);
            let found = variables.iter().find(|(v, _)| same(v, &name));
            let variable = match (found, arg) {
                (Some((v, _)), _) => Some(v.clone()),
                // 引数: 同じ名前が無くても、同じ型の変数が1つだけならそれ
                (None, Some(_)) => {
                    let mut candidates = variables.iter().filter(|(_, t)| *t == ty);
                    candidates.next().filter(|_| candidates.next().is_none()).map(|(v, _)| v.clone())
                }
                _ => None,
            };
            let writable = writable(&name);
            FormColumn { arg: arg.is_some(), required: arg.is_some_and(|a| a.required), exists: found.is_some(), variable, writable, name, ty }
        })
        .collect();
    let taken = columns.iter().map(|c| c.name.as_str()).chain(variables.iter().map(|(n, _)| n.as_str()));
    let flag = free_flag(src, at, &taken.collect::<Vec<_>>());
    LookupForm { is_virtual, always_found: catalog.is_embedding(dataset), columns, variables, flag }
}

/// STREAM で読む列を選ぶウインドウに出す列: (名前, 型, スクリプトに書ける名前か)
pub fn stream_columns<'a>(src: &str, dataset: &str, places: impl Into<Places<'a>>) -> Vec<(String, String, bool)> {
    let (toks, _) = lex(src, src.len());
    let columns = catalog_for(&toks, places.into()).columns(dataset);
    columns.into_iter().map(|(name, ty)| (name.clone(), ty, writable(&name))).collect()
}

/// ステップの右クリック →「エクスポート設定…」のウインドウに出すもの
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepExport {
    /// ステップの終わり（RUN; の前）で使える変数: (名前, 型。分からなければ空, スクリプトに書ける名前か)
    pub variables: Vec<(String, String, bool)>,
    /// 変数を全部調べられたか（まだ実行していない work のデータセットなどを読むステップは、false）
    pub complete: bool,
    /// GROUPBY のあるステップか（足す OUTPUT は、集計する前の行を書く）
    pub grouped: bool,
    /// もう読み書きしているデータセット（同じ名前には書かせない。2 回書くと、行が重なる）
    pub taken: Vec<String>,
    /// STREAM で読むデータセットの名前（ライブラリ名なし。出力の名前の初めの値）
    pub name: String,
}

/// line 行目を含む STREAM のステップの、文と、RUN; / LIVE; の位置。ステップの外・閉じていないステップなら None
fn closed_step<'t, 'a>(src: &str, toks: &'t [Tok<'a>], line: usize) -> Option<(Vec<Stmt<'t, 'a>>, usize)> {
    let end_line = |at: usize| src[..at].matches('\n').count() + 1;
    let step = steps(src).into_iter().find(|s| s.line <= line && line <= end_line(s.range.end))?;
    let stmts: Vec<Stmt> = toks
        .split_inclusive(|(_, t)| *t == Lex::Sym(';'))
        .map(|t| Stmt { start: t[0].0, end: 0, toks: t })
        .filter(|s| step.range.contains(&s.start))
        .collect();
    let last = stmts.last().filter(|s| s.first_is("RUN") || s.first_is("LIVE"))?.start;
    stmts[0].first_is("STREAM").then_some((stmts, last))
}

/// line 行目は、「エクスポート設定…」を使えるステップの中か
pub fn in_closed_step(src: &str, line: usize) -> bool {
    closed_step(src, &lex(src, src.len()).0, line).is_some()
}

/// line 行目を含むステップの、「エクスポート設定…」のウインドウに出すもの
pub fn step_export<'a>(src: &str, line: usize, places: impl Into<Places<'a>>) -> Option<StepExport> {
    let (toks, _) = lex(src, src.len());
    let catalog = catalog_for(&toks, places.into());
    let (stmts, _) = closed_step(src, &toks, line)?;
    let variables = variables_of(stmts.iter().map(|s| s.toks), &catalog).into_iter().map(|(name, ty)| (name.clone(), ty, writable(&name))).collect();
    let (mut complete, mut taken) = (true, Vec::new());
    for s in &stmts {
        let reads = s.first_is("STREAM") || s.first_is("LOOKUP") || s.first_is("FOREACH");
        let writes = s.first_is("OUTPUT") || s.first_is("GROUPBY");
        let values = s.first_is("FOREACH") && matches!(s.toks.get(2), Some((_, Lex::Word(w))) if w.eq_ignore_ascii_case("in"));
        if let (true, Some(dataset)) = ((reads && !values) || writes, dataset_of(s.toks)) {
            // keep= の無い読み込みで列が分からなければ、変数はほかにもあるかもしれない
            complete &= !reads || pairs_of(s.toks, "keep").is_some() || !catalog.columns(&dataset).is_empty();
            taken.push(dataset);
        }
    }
    let name = taken.first().map(|d| d.split_once('.').map_or(d.as_str(), |(_, m)| m).trim_end_matches(':').to_string()).unwrap_or_default();
    let grouped = stmts.iter().any(|s| s.first_is("GROUPBY"));
    Some(StepExport { variables, complete, grouped, taken, name })
}

/// ステップの RUN; の前に OUTPUT を足したスクリプトと、OUTPUT の行（1 から）、足した文。
/// statement は、新しく足すライブラリの文。names は、drop が false なら書き出す変数、true なら除く変数（空なら、どちらも書かない＝全部）
pub fn with_step_output(src: &str, line: usize, statement: Option<&str>, target: &str, names: &[String], drop: bool) -> Option<(String, usize, String)> {
    let (toks, _) = lex(src, src.len());
    let (_, at) = closed_step(src, &toks, line)?;
    let option = match names {
        [] => String::new(),
        [one] => format!(" {}={one}", if drop { "drop" } else { "keep" }),
        _ => format!(" {}=({})", if drop { "drop" } else { "keep" }, names.join(" ")),
    };
    let output = format!("OUTPUT {}{option};", written_name(target));
    let newline = if src.contains("\r\n") { "\r\n" } else { "\n" };
    let head = src[..at].rfind('\n').map_or(0, |n| n + 1);
    let indent = &src[head..at];
    // RUN; が行の頭にあれば、その前の行に。同じ行にほかの文があれば、行を分けて入れる
    let (cut, added) = if indent.trim().is_empty() {
        (head, format!("{indent}   {output}{newline}"))
    } else {
        (at, format!("{newline}   {output}{newline}"))
    };
    let before = src[..cut].matches('\n').count() + 1 + usize::from(cut == at && cut != head);
    let text = format!("{}{added}{}", &src[..cut], &src[cut..]);
    let Some(statement) = statement else { return Some((text, before, output)) };
    // ライブラリの文を足すと、それより下の OUTPUT は 1 行下がる
    let whole = crate::language::with_library(&text, statement);
    let same = text.bytes().zip(whole.bytes()).take_while(|(a, b)| a == b).count();
    let moved = usize::from(same < cut + added.len());
    Some((whole, before + moved, output))
}

/// スクリプトに書ける名前か
pub(crate) fn writable(name: &str) -> bool {
    crate::parser::parse(&format!("STREAM a.b keep={name}; RUN;")).is_ok_and(|p| p.stream.var == [name])
}

/// in= に使う名前: at を含むステップの中の語にも taken にも無い、a 〜 z の最初のもの（全部使っていたら a1, a2, ...）
pub(crate) fn free_flag(src: &str, at: usize, taken: &[&str]) -> String {
    let range = steps(src).into_iter().map(|s| s.range).find(|r| r.start < at && at <= r.end).unwrap_or(0..src.len());
    let (toks, _) = lex(src, src.len());
    let words: Vec<&str> = toks.iter().filter(|(st, _)| range.contains(st)).filter_map(|(_, t)| if let Lex::Word(w) = t { Some(*w) } else { None }).collect();
    let used = |n: &str| words.iter().chain(taken).any(|w| same(w, n));
    ('a'..='z').map(String::from).chain((1..).map(|i| format!("a{i}"))).find(|n| !used(n)).expect("空いている名前")
}

/// 文を順に見て、PDV にある変数（名前と型。型が分からなければ空）を集める
fn variables_of<'t, 'a: 't>(stmts: impl Iterator<Item = &'t [Tok<'a>]>, catalog: &Catalog) -> Vec<ColumnInfo> {
    let mut out: Vec<ColumnInfo> = Vec::new();
    let mut add = |name: &str, ty: &str| {
        if !out.iter().any(|(n, _)| same(n, name)) {
            out.push((name.to_string(), ty.to_string()));
        }
    };
    for stmt in stmts {
        let Lex::Word(first) = stmt[0].1 else { continue };
        let is = |k: &str| crate::parser::same_keyword(first, k);
        if is("FOREACH") {
            // 値の繰り返し: FOREACH 変数 in (...)
            if let (Some((_, Lex::Word(name))), Some((_, Lex::Word(w)))) = (stmt.get(1), stmt.get(2)) {
                if w.eq_ignore_ascii_case("in") {
                    add(name, "");
                    continue;
                }
            }
        }
        if is("STREAM") || is("LOOKUP") || is("FOREACH") {
            let columns = dataset_of(stmt).map(|d| catalog.columns(&d)).unwrap_or_default();
            match pairs_of(stmt, "keep") {
                Some(pairs) => {
                    let columns = dataset_of(stmt).map(|d| catalog.choosable_columns(&d)).unwrap_or_default();
                    for (column, name) in pairs {
                        let ty = columns.iter().find(|(c, _)| same(c, &column)).map_or("", |(_, t)| t);
                        add(&name, ty);
                    }
                }
                None => {
                    let dropped = pairs_of(stmt, "drop").unwrap_or_default();
                    columns.iter().filter(|(c, _)| !dropped.iter().any(|(d, _)| same(d, c))).for_each(|(c, t)| add(c, t));
                }
            }
        } else if is("RECALL") {
            pairs_of(stmt, "keep").unwrap_or_default().iter().for_each(|(_, name)| add(name, ""));
        } else {
            // 代入・加算（文の頭と、THEN / ELSE の後）
            for (i, (_, t)) in stmt.iter().enumerate() {
                let head = i == 0 || matches!(stmt[i - 1].1, Lex::Word(w) if w.eq_ignore_ascii_case("then") || w.eq_ignore_ascii_case("else"));
                if let (true, Lex::Word(name), Some((_, Lex::Sym('=' | '+')))) = (head, t, stmt.get(i + 1)) {
                    add(name, "");
                }
            }
        }
    }
    out
}

/// 文が読むデータセットの名前（並びなら最初の1つ）
fn dataset_of(stmt: &[Tok<'_>]) -> Option<String> {
    if let Some(path) = crate::language::csv_file_of(stmt) {
        return Some(crate::parser::csv_file_name(path));
    }
    match (stmt.get(1), stmt.get(2)) {
        // 引用符で書いた名前: 速度.'2024-01-01'
        (Some((_, Lex::Word(lib))), Some((_, Lex::Str(member)))) if lib.ends_with('.') => Some(format!("{lib}{member}")),
        (Some((_, Lex::Word(name))), _) => Some(name.to_string()),
        _ => None,
    }
}

/// keep=（option が drop なら drop=）の (列, 受け取る変数)。書いていなければ None
fn pairs_of(stmt: &[Tok<'_>], option: &str) -> Option<Vec<(String, String)>> {
    let at = stmt.windows(2).position(|w| matches!(w[0].1, Lex::Word(k) if k.eq_ignore_ascii_case(option)) && w[1].1 == Lex::Sym('='))? + 2;
    let rest = &stmt[at..];
    let mut out: Vec<(String, String)> = Vec::new();
    let paren = matches!(rest.first(), Some((_, Lex::Sym('('))));
    let mut i = usize::from(paren);
    while let Some((_, t)) = rest.get(i) {
        match t {
            // かっこが無ければ、1つだけ
            Lex::Word(_) if !paren && (!out.is_empty() || matches!(rest.get(i + 1), Some((_, Lex::Sym('='))))) => break,
            Lex::Word(w) => out.push((w.to_string(), w.to_string())),
            Lex::Sym('-') if paren && matches!(rest.get(i + 1), Some((_, Lex::Sym('>')))) => {
                if let (Some(last), Some((_, Lex::Word(name)))) = (out.last_mut(), rest.get(i + 2)) {
                    last.1 = name.to_string();
                }
                i += 2;
            }
            _ if paren && *t != Lex::Sym(')') => {}
            _ => break,
        }
        i += 1;
    }
    Some(out)
}

/// 選んだ結果を、line 行目（STREAM の内側）に入れる文にする。STREAM の内側でなければ None
pub fn lookup_text(src: &str, line: usize, dataset: &str, choice: &LookupChoice) -> Option<DropPlan> {
    let (toks, _) = lex(src, src.len());
    let (range, stmts) = step_stmts(src, &toks, line)?;
    let at = position(src, &range, &stmts, offset_of(src, line, 1));
    let line_start = src[..at].rfind('\n').map_or(0, |i| i + 1);
    let line_end = src[at..].find('\n').map_or(src.len(), |i| at + i);
    let line_text = src[line_start..line_end].trim_end_matches('\r');

    let indent = indent(src, &stmts, at);
    let mut text = format!("{indent}{} {}", if choice.foreach { "foreach" } else { "lookup" }, written_name(dataset));
    // 見つからないときの処理は、LOOKUP だけ（FOREACH は、無ければ中の文を実行しない）
    let flag = choice.flag.as_deref().filter(|_| !choice.foreach);
    if let Some(flag) = flag {
        text += &format!(" in={flag}");
    }
    text += &list("key", &choice.keys);
    text += &list("keep", &choice.vars);
    if let (Some(column), true) = (&choice.order, choice.foreach) {
        text += &format!(" sortkey={column}");
    }
    if let Some(rows) = choice.rows.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
        // 式は ( ) で囲む
        let simple = rows.chars().all(|c| !crate::language::is_word_break(c)) || rows.starts_with('(');
        text += &if simple { format!(" rows={rows}") } else { format!(" rows=({rows})") };
    }
    // 頭に、どのキーから、どの列を取るかのコメントの行を付ける（書き換えて使う）。キーは渡す変数の名前、取る列はデータセットの列の名前
    let names = |pairs: &[(String, String)], variable: bool| pairs.iter().map(|p| if variable && !p.1.trim().is_empty() { p.1.trim() } else { p.0.as_str() }).collect::<Vec<_>>().join("・");
    let from = if choice.keys.is_empty() { written_name(dataset) } else { names(&choice.keys, true) };
    let what = if choice.vars.is_empty() { "全部の列".to_string() } else { names(&choice.vars, false) };
    let comment = format!("{indent}/* {from} から {what} を取得 */\n");
    let mut snippet = escape_snippet(&comment) + &escape_snippet(&text) + ";";
    snippet += &match flag {
        Some(flag) => format!("\n{indent}if {flag} = 0 then do; /* 取得できなかった場合 */\n{indent}   $0\n{indent}end;"),
        None if choice.foreach => format!("\n{indent}   $0\n{indent}end;"),
        None => "$0".to_string(),
    };

    let place = |offset: usize| {
        let start = src[..offset].rfind('\n').map_or(0, |i| i + 1);
        (src[..offset].matches('\n').count() + 1, src[start..offset].encode_utf16().count() + 1)
    };
    let (start, end) = if at == line_start && line_text.trim().is_empty() && at < src.len() {
        (at, at + line_text.len()) // 空の行は置き換える
    } else if at == line_start {
        snippet += "\n";
        (at, at)
    } else {
        snippet = format!("\n{snippet}\n"); // 行の途中（RUN; が前の文と同じ行にあるときなど）
        (at, at)
    };
    Some(DropPlan::Insert { start: place(start), end: place(end), snippet })
}

/// 入れる場所: at から、注釈・文の途中と ELSE の手前（IF と離れてしまう）を避けて下げる。遅くとも RUN; / LIVE; の手前
fn position(src: &str, range: &std::ops::Range<usize>, stmts: &[Stmt<'_, '_>], mut at: usize) -> usize {
    let limit = stmts.last().filter(|s| s.first_is("RUN") || s.first_is("LIVE")).map_or(range.end, |s| s.start);
    let next_line = |from: usize| src[from..].find('\n').map_or(src.len(), |i| from + i + 1);
    while at < limit {
        if lex(src, at).1 || stmts.iter().any(|s| s.start < at && at < s.end) {
            at = next_line(at);
            continue;
        }
        match stmts.iter().position(|s| s.start >= at) {
            Some(i) if stmts[i].first_is("ELSE") => {
                // ELSE の文の後ろまで（ELSE do; ならその END; まで）
                let mut depth = 0i32;
                let mut end = stmts[i].end;
                for s in &stmts[i..] {
                    depth += i32::from(s.opens()) - i32::from(s.first_is("END"));
                    end = s.end;
                    if depth <= 0 {
                        break;
                    }
                }
                at = next_line(end);
            }
            _ => return at,
        }
    }
    limit
}

/// 字下げ: すぐ下の文と同じ。ブロックの終わりなら、すぐ上の文に合わせる（ブロックを始める文なら1段深く）
fn indent(src: &str, stmts: &[Stmt<'_, '_>], at: usize) -> String {
    let leading = |offset: usize| {
        let start = src[..offset].rfind('\n').map_or(0, |i| i + 1);
        src[start..].chars().take_while(|c| *c == ' ' || *c == '\t' || *c == '\u{3000}').collect::<String>()
    };
    let next = stmts.iter().find(|s| s.start >= at);
    let prev = stmts.iter().rev().find(|s| s.end <= at);
    match (prev, next) {
        (Some(p), _) if p.opens() || p.first_is("STREAM") => leading(p.start) + "   ",
        (Some(p), _) => leading(p.start),
        (None, Some(n)) => leading(n.start),
        (None, None) => "   ".to_string(),
    }
}

/// ` keep=a` / ` keep=(a -> x b)` の形にする（1つだけなら ( ) を付けない。無ければ空）
/// オプション1つ分（key= / keep=）を書く。pairs は (データの列, PDV の変数)。key= は「変数 -> 列」、keep= は「列 -> 変数」の向き
pub(crate) fn list(option: &str, pairs: &[(String, String)]) -> String {
    if pairs.is_empty() {
        return String::new();
    }
    let plain = |(column, name): &(String, String)| name.trim().is_empty() || column == name.trim();
    let items: Vec<String> = pairs.iter().map(|p| if plain(p) { p.0.clone() } else if option == "key" { format!("{} -> {}", p.1.trim(), p.0) } else { format!("{} -> {}", p.0, p.1.trim()) }).collect();
    let items = items.join(" ");
    if pairs.len() == 1 && plain(&pairs[0]) { format!(" {option}={items}") } else { format!(" {option}=({items})") }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn form(src: &str, line: usize, dataset: &str) -> LookupForm {
        lookup_form(src, line, dataset, Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/base")))
    }

    fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
        p.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    /// 入れた結果のスクリプト（$0 は | にする）
    fn inserted(src: &str, line: usize, dataset: &str, choice: &LookupChoice) -> String {
        let Some(DropPlan::Insert { start, end, snippet }) = lookup_text(src, line, dataset, choice) else { panic!("内側でない") };
        let (s, e) = (offset_of(src, start.0, start.1), offset_of(src, end.0, end.1));
        // 頭のコメントの行は、別に確かめる（comment_line）。ここでは外して、文だけを見る
        let body: Vec<&str> = snippet.split('\n').filter(|l| !(l.trim_start().starts_with("/* ") && l.ends_with(" を取得 */"))).collect();
        assert_eq!(body.len() + 1, snippet.split('\n').count(), "{snippet}");
        format!("{}{}{}", &src[..s], body.join("\n").replace("$0", "|"), &src[e..])
    }

    #[test]
    fn comment_line() {
        // 文の頭に、字下げをそろえて、「キー から 取る列 を取得」のコメントの行が付く（キーは渡す変数の名前、取る列はデータセットの列の名前）
        let snippet = |choice: LookupChoice| match lookup_text("STREAM a.b;\n  x = 1;\nRUN;", 3, "売上.顧客マスタ", &choice) {
            Some(DropPlan::Insert { snippet, .. }) => snippet,
            _ => panic!("内側でない"),
        };
        let s = snippet(LookupChoice { keys: pairs(&[("顧客ID", "得意先")]), vars: pairs(&[("顧客名", "名前"), ("住所", "")]), ..Default::default() });
        assert!(s.starts_with("  /* 得意先 から 顧客名・住所 を取得 */\n  lookup 売上.顧客マスタ "), "{s}");
        let s = snippet(LookupChoice { foreach: true, keys: pairs(&[("顧客ID", "顧客ID")]), ..Default::default() });
        assert!(s.starts_with("  /* 顧客ID から 全部の列 を取得 */\n  foreach 売上.顧客マスタ "), "{s}");
        let s = snippet(LookupChoice { foreach: true, vars: pairs(&[("顧客名", "")]), ..Default::default() });
        assert!(s.starts_with("  /* 売上.顧客マスタ から 顧客名 を取得 */\n  foreach 売上.顧客マスタ "), "{s}");
    }

    #[test]
    fn ステップに_output_を足す() {
        let src = "LIB 売上 'data';\nSTREAM 売上.売上明細;\n   倍 = 売上 * 2;\n   GROUPBY work.計 key=顧客ID sum=倍;\nRUN;\n\nSTREAM work.計;\nRUN;\n";
        let base = Path::new(env!("CARGO_MANIFEST_DIR"));
        let f = step_export(src, 2, base).unwrap();
        let names: Vec<&str> = f.variables.iter().map(|(n, ..)| n.as_str()).collect();
        assert!(["顧客ID", "売上", "倍"].iter().all(|n| names.contains(n)), "{names:?}");
        assert_eq!((f.grouped, f.name.as_str(), f.taken), (true, "売上明細", vec!["売上.売上明細".to_string(), "work.計".to_string()]));
        // STREAM の行から RUN; の行まで。間の空の行・ライブラリの文は、ステップの外
        assert_eq!((1..=8).map(|l| in_closed_step(src, l)).collect::<Vec<_>>(), [false, true, true, true, true, false, true, true]);
        // まだ作っていない work を読むなら、変数が全部は分からない
        assert!(!step_export(src, 7, base).unwrap().complete);

        let names = ["顧客ID".to_string(), "倍".to_string()];
        let (text, line, _) = with_step_output(src, 3, Some("CSV_W 出 'out';"), "出.明細", &names, false).unwrap();
        assert_eq!(text.lines().nth(line - 1), Some("   OUTPUT 出.明細 keep=(顧客ID 倍);"));
        assert_eq!((text.lines().nth(1), text.lines().nth(line)), (Some("CSV_W 出 'out';"), Some("RUN;")));
        let (text, line, _) = with_step_output(src, 8, None, "出.月次 集計", &[], false).unwrap();
        assert_eq!((line, text.lines().nth(7)), (8, Some("   OUTPUT 出.'月次 集計';")));
        // RUN; の前に文があるとき・改行が CRLF のとき・閉じていないとき
        assert_eq!(with_step_output("STREAM a.b; RUN;", 1, None, "w.c", &names[..1], true).unwrap(), ("STREAM a.b; \n   OUTPUT w.c drop=顧客ID;\nRUN;".to_string(), 2, "OUTPUT w.c drop=顧客ID;".to_string()));
        assert_eq!(with_step_output("STREAM a.b;\r\nRUN;\r\n", 1, None, "w.c", &[], false).unwrap().0, "STREAM a.b;\r\n   OUTPUT w.c;\r\nRUN;\r\n");
        assert_eq!(with_step_output("STREAM a.b;\n x = 1;\n", 1, None, "w.c", &[], false), None);
    }

    #[test]
    fn form_of_master() {
        let src = "LIB 売上 'data';\nSTREAM 売上.売上明細;\n   区分 = 'A';\n   IF 区分 = 'A' THEN 数 ++;\n\n   後 = 1;\nRUN;\n";
        let f = form(src, 5, "売上.顧客マスタ");
        assert!(!f.is_virtual);
        let col = |n: &str| f.columns.iter().find(|c| c.name == n).unwrap().clone();
        assert_eq!((col("顧客ID").variable.as_deref(), col("顧客ID").exists), (Some("顧客ID"), true));
        assert_eq!((col("顧客名").variable, col("顧客名").exists, col("顧客名").writable), (None, false, true));
        let names: Vec<&str> = f.variables.iter().map(|(n, _)| n.as_str()).collect();
        assert!(["顧客ID", "売上", "区分", "数"].iter().all(|n| names.contains(n)) && !names.contains(&"後"), "{names:?}");
    }

    #[test]
    fn variables_with_rename_and_lookup() {
        let src = "LIB 売上 'data';\nSTREAM 売上.売上明細 keep=(顧客ID -> 客 売上) where=(売上 > 0);\n   LOOKUP 売上.顧客マスタ keep=顧客名 key=(客 -> 顧客ID);\n   FOREACH j in (1 .. 3);\n\n   END;\nRUN;\n";
        let f = form(src, 5, "売上.顧客マスタ");
        let got: Vec<(&str, &str)> = f.variables.iter().map(|(n, t)| (n.as_str(), t.as_str())).collect();
        assert_eq!(got, [("客", "文字列"), ("売上", "整数"), ("顧客名", "文字列"), ("j", "")]);
        // 顧客ID という変数はもう無い
        assert_eq!(f.columns.iter().find(|c| c.name == "顧客ID").unwrap().variable, None);
    }

    #[test]
    fn form_of_virtual() {
        let src = "STREAM sys.dfor keep=date key=('2026-01-01'd -> start_date) rows=3;\n\nRUN;\n";
        let f = form(src, 2, "sys.dfor");
        assert!(f.is_virtual);
        let arg = &f.columns[0];
        // 同じ名前は無いが、日付の変数が1つだけなのでそれを選ぶ
        assert_eq!((arg.name.as_str(), arg.arg, arg.required, arg.variable.as_deref()), ("start_date", true, true, Some("date")));
        assert!(f.columns[1..].iter().all(|c| !c.arg));
    }

    #[test]
    fn text_and_place() {
        let choice = LookupChoice { keys: pairs(&[("顧客ID", "顧客ID")]), vars: pairs(&[("顧客名", "顧客名"), ("住所", "")]), ..Default::default() };
        let lookup = "lookup 売上.顧客マスタ key=顧客ID keep=(顧客名 住所);|";
        let ins = |src: &str, line: usize| inserted(src, line, "売上.顧客マスタ", &choice);
        // 空の行は置き換え、文のある行はその手前。字下げはまわりに合わせる
        assert_eq!(ins("STREAM a.b;\n\nRUN;", 2), format!("STREAM a.b;\n   {lookup}\nRUN;"));
        assert_eq!(ins("STREAM a.b;\n  x = 1;\nRUN;", 3), format!("STREAM a.b;\n  x = 1;\n  {lookup}\nRUN;"));
        assert_eq!(ins("STREAM a.b;\n   IF x THEN do;\n   END;\nRUN;", 3), format!("STREAM a.b;\n   IF x THEN do;\n      {lookup}\n   END;\nRUN;"));
        // ELSE の手前・文や注釈の途中には入れない
        assert_eq!(ins("STREAM a.b;\n   IF x THEN y = 1;\n   ELSE do;\n      y = 2;\n   END;\n   z = 1;\nRUN;", 3), format!("STREAM a.b;\n   IF x THEN y = 1;\n   ELSE do;\n      y = 2;\n   END;\n   {lookup}\n   z = 1;\nRUN;"));
        assert_eq!(ins("STREAM a.b;\n   x = 1\n     + 2;\nRUN;", 3), format!("STREAM a.b;\n   x = 1\n     + 2;\n   {lookup}\nRUN;"));
        assert_eq!(ins("STREAM a.b;\n/* あ\n い */\nRUN;", 3), format!("STREAM a.b;\n/* あ\n い */\n   {lookup}\nRUN;"));
        // 下げる先が無ければ RUN; の手前
        assert_eq!(ins("STREAM a.b;\n   x = 1\n + 2; RUN;", 3), format!("STREAM a.b;\n   x = 1\n + 2; \n   {lookup}\nRUN;"));
        // 閉じ忘れ
        assert_eq!(ins("STREAM a.b;\n   x = 1;\n", 2), format!("STREAM a.b;\n   {lookup}\n   x = 1;\n"));
        assert!(lookup_text("STREAM a.b;\nRUN;\n", 1, "a.c", &choice).is_none());
    }

    #[test]
    fn text_with_flag() {
        let choice = LookupChoice { keys: pairs(&[("顧客ID", "顧客ID")]), vars: pairs(&[("顧客名", "")]), flag: Some("b".into()), ..Default::default() };
        let out = inserted("STREAM a.b;\n  x = 1;\nRUN;", 3, "売上.顧客マスタ", &choice);
        assert_eq!(out, "STREAM a.b;\n  x = 1;\n  lookup 売上.顧客マスタ in=b key=顧客ID keep=顧客名;\n  if b = 0 then do; /* 取得できなかった場合 */\n     |\n  end;\nRUN;");
        assert!(crate::parser::parse(&out.replace('|', "")).is_ok(), "{out}");
    }

    #[test]
    fn free_flag_names() {
        // 同じステップの後ろの文・列の名前も避ける。ほかのステップ・注釈・文字列の中は見ない
        let src = "STREAM a.a;\n  A = 1;\n\n  LOOKUP x.y in=c key=k keep=v; /* d */ s = 'd';\nRUN;\nSTREAM a.b;\n\n  d = 1;\nRUN;\n";
        assert_eq!(free_flag(src, offset_of(src, 3, 1), &["B"]), "d");
        assert_eq!(free_flag(src, offset_of(src, 7, 1), &[]), "a");
        let all: String = ('a'..='z').map(|c| format!("{c} = 1; ")).collect();
        assert_eq!(free_flag(&format!("STREAM t.t;\n{all}\nRUN;"), 13, &[]), "a1");
        assert_eq!(form("LIB 売上 'data';\nSTREAM 売上.売上明細;\n\nRUN;", 3, "売上.顧客マスタ").flag, "a");
    }

    #[test]
    fn sort_は_foreach_にだけ入る() {
        for (foreach, want) in [(true, "\n   foreach 売上.履歴 key=id keep=状態 sortkey=枝番;\n"), (false, "\n   lookup 売上.履歴 key=id keep=状態;")] {
            let choice = LookupChoice { foreach, keys: pairs(&[("id", "id")]), vars: pairs(&[("状態", "状態")]), order: Some("枝番".into()), ..Default::default() };
            let out = inserted("STREAM a.b;\n   x = 1;\nRUN;", 3, "売上.履歴", &choice);
            assert!(out.contains(want), "{out}");
        }
    }

    #[test]
    fn text_of_foreach_and_arrows() {
        let choice = LookupChoice { foreach: true, keys: pairs(&[("start_date", "date")]), vars: pairs(&[("年月", "月"), ("四半期", "四半期")]), rows: Some("n + 1".into()), order: None, flag: Some("a".into()) };
        let src = "STREAM sys.dfor keep=date key=('2026-01-01'd -> start_date) rows=3;\n   n = 1;\nRUN;";
        let out = inserted(src, 3, "sys.dfor", &choice);
        assert!(out.contains("\n   foreach sys.dfor key=(date -> start_date) keep=(年月 -> 月 四半期) rows=(n + 1);\n      |\n   end;\nRUN;"), "{out}");
        assert!(crate::parser::parse(&out.replace('|', "")).is_ok(), "{out}");
    }
}
