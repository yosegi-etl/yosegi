//! スクリプトの構文解析。
//!
//! 現在対応している構文:
//!
//! ```text
//! LIB ライブラリ名 'フォルダ名';   （0個以上）
//! STREAM データセット名 [keep=列 | drop=列] [where=(条件)] [key=(定数 -> 列 ...)];   （key= は仮想データセットだけ）
//!    LOOKUP データセット名 keep=列 [where=(条件)] [in=フラグ名] [key=列];
//!    OUTPUT データセット名 [keep=変数 | drop=変数];
//!    GROUPBY データセット名 key=変数 [sum=変数] [min=...] [max=...] [mean=...];
//!    変数 = 式;
//!    変数 ++;
//!    変数 += 式;
//!    IF 条件 THEN 文;
//!    IF 条件 THEN do; 文... END;
//!    IF 条件 THEN 文または do;...END;  ELSE 文または do;...END;   （ELSE IF ... も可）
//!    FOREACH データセット名 keep=列 [where=(条件)] [in=フラグ名] [key=列];
//!       文...
//!    END;
//!    FOREACH 変数 in (開始 .. 終了);  FOREACH 変数 in (値, 値, ...);  FOREACH 別名 in (of 変数1-変数N ...);   （繰り返し。リファレンス 23.2）
//!       文...
//!    END;
//!    ...（上記の文を0個以上、書いた順に実行）
//! RUN;
//! ```
//!
//! ステップ（STREAM）は RUN; で、中のブロック（FOREACH・do;）は END; で閉じる。
//! STREAM は一番外側にだけ、FOREACH は STREAM の中にだけ書けるので、閉じ忘れは RUN; か
//! 次の STREAM の行で見つかり、開いた行を示せる（spec §3.1）。
//!
//! 式: 数値（1, 1.5）、文字列（'...' / "..."）、日付の定数（'2026-01-01'd）、変数名、
//!     関数の呼び出し（year(日付)、ymd(年, 月, 日) など。名前の直後に ( があれば関数）、
//!     + - * /、単項マイナス、( )、比較 = ^= < <= > >=、x is [not] null、論理 and / or / not、null（代入の右辺だけ）
//! 優先順位（低い順）: or → and → not → 比較 → + - → * / → 単項マイナス
//!
//! オプション（keep= / where= / in= / key= など）はすべて文のオプションで、順不同（リファレンス 23.5）。
//! key= は Parquet の参照データでは必須、仮想データセットでは省略できる（コンパイル時に確かめる）。
//! key= は「key=列」のほか、「key=(変数 -> 列  列 ...)」で参照データの列と名前の違う PDV の変数を対応づけられる。
//!
//! - キーワード（STREAM / RUN / FOREACH / LOOKUP / END / asc / desc）とオプション名（in= など）は大文字小文字を区別しない
//! - 列名・データセット名は書いたとおりに扱う

use std::fmt;

use crate::date;

// ---------------------------------------------------------------------------
// 構文木（スクリプトを構造化したもの）
// ---------------------------------------------------------------------------

/// スクリプト全体
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub libnames: Vec<Libname>,
    /// このステップより上で宣言したバインド変数（LIB と同じく、書いた所より下で使える）
    pub binds: Vec<BindDecl>,
    pub stream: Stream,
}

/// バインド変数の宣言（ステップの外の BIND 型 名前 [= 初期値];。型は宣言で決まる。初期値は省ける。spec の「値のバインド変数の決まり」）
#[derive(Debug, Clone, PartialEq)]
pub struct BindDecl {
    pub name: String,
    pub ty: CsvType,
    /// データセット型（初期値にデータセット名を書いた。値は「ライブラリ名.データセット名」の文字列で持ち、ty は Str）
    pub dataset: bool,
    /// 初期値（定数。省いたら空）
    pub init: Vec<Expr>,
    pub line: usize,
}

/// バインド変数の置き場のライブラリの名前（work の下の bind フォルダ。バインド変数 1 つが、同じ名前の Parquet 1 つ）
pub const BIND_LIB: &str = "bind";
/// バインド変数の Parquet の、値の列の名前（データセット型は BIND_DATASET_COLUMN）
pub const BIND_VALUE_COLUMN: &str = "value";
pub const BIND_DATASET_COLUMN: &str = "dataset";
/// 宣言に書く型の名前
pub const BIND_TYPES: &str = "str・int・float・bool・date・datetime・ds";

/// bind.名前（バインド変数のデータセット）なら、その名前
pub fn bind_member(dataset: &str) -> Option<&str> {
    let (lib, member) = dataset.split_once('.')?;
    lib.eq_ignore_ascii_case(BIND_LIB).then_some(member)
}

/// bind.名前 に、置き換える文を書こうとしたときの文
const BIND_APPEND_ONLY: &str = "は、バインド変数のデータセットなので、置き換えられません（足すのは APPEND bind.名前 keep=(value);、直す・消すのは STREAM bind.名前; のステップの UPDATE; ／ DELETE; です）";

/// in ( ) の外で、値が2個以上あるバインド変数を使った所（使うのは1番目の値だけ。実行の後に、パンドラの箱で知らせる）
#[derive(Debug, Clone, PartialEq)]
pub struct BindNote {
    /// 文の行と、文の名前（STREAM・IF・代入 など）
    pub line: usize,
    pub stmt: String,
    /// バインド変数の名前（@ は付かない）と、入っている値の数と、1番目の値
    pub name: String,
    pub count: usize,
    pub first: String,
    /// データセット名の所（OUTPUT @名前 など）で使ったか。false なら式の中
    pub dataset: bool,
}

/// バインド変数の今の中身（replace_binds に渡す。1つの値なら values は 0〜1 個）
pub struct Bound {
    pub ty: CsvType,
    pub values: std::sync::Arc<crate::bind_set::BindSet>,
    /// データセット型の手本（最後に入っていた、最初のデータセット名。1 度も入っていなければ None）
    pub template: Option<String>,
}

/// データセット名の所に書いたバインド変数（@名前）なら、その名前
/// データセット名の所に書いたバインド変数（@名前 ＝ work のデータセット、ライブラリ名.@名前 ＝ そのライブラリのデータセット）なら、(ライブラリ名（work は空）, バインド変数の名前)
pub fn bind_dataset(name: &str) -> Option<(&str, &str)> {
    match name.split_once('.') {
        Some((lib, member)) => member.strip_prefix('@').map(|bind| (lib, bind)),
        None => name.strip_prefix('@').map(|bind| ("", bind)),
    }
}

/// バインド変数に入っているデータセットの名前（ライブラリ名は付いていない）に、使う所に書いたライブラリ名を付ける
fn qualify(lib: &str, member: String) -> String {
    if lib.is_empty() { member } else { format!("{lib}.{member}") }
}

/// バインド変数に入れる文字列が、データセット名として使えるか（ライブラリ名の付かない、データセットの名前。
/// どのライブラリのデータセットかは、使う所に STREAM ライブラリ名.@名前; と書く。2026-12-27 の利用者の決め）
pub fn check_bind_dataset(name: &str) -> std::result::Result<(), String> {
    // 空白は、名前の中にだけ書ける（CSV のファイルの名前など。前後の空白・タブ・改行は、使えない）
    let bad = name.is_empty()
        || name.trim() != name
        || name.contains(|c: char| c.is_control() || ";=,'\"()*?:/\\".contains(c))
        || name.contains('.');
    if bad {
        return Err(format!("「{name}」はデータセット名として使えません（ライブラリ名を付けずに、データセットの名前だけを入れます。どのライブラリのデータセットかは、使う所に STREAM ライブラリ名.@名前; と書きます）"));
    }
    Ok(())
}

/// 式の中のバインド変数（@名前）を、今の値の定数に置き換える。
/// in ( ) の中の配列は、その場に値を並べる。値が1つも無くなった in は、どの行も合わない条件（not in は全部合う）にする。
/// in ( ) の外で、値が2個以上あるバインド変数を使った所は、many に（名前, 値の数, 1番目の値）を入れる（使うのは1番目だけ）
pub fn replace_binds_expr(e: &mut Expr, get: &dyn Fn(&str) -> Bound, many: &mut Vec<(String, usize, String)>) {
    match e {
        Expr::Bind(name) => {
            let b = get(name);
            if b.values.len() > 1 {
                many.push((name.clone(), b.values.len(), b.values.exprs().next().map(|v| v.to_string()).unwrap_or_default()));
            }
            *e = b.values.exprs().next().unwrap_or(Expr::BindNull(b.ty));
        }
        Expr::In(x, values, not) => {
            replace_binds_expr(x, get, many);
            let mut list = Vec::with_capacity(values.len());
            for v in values.drain(..) {
                match v {
                    // 値が多ければ、並べずに、共有の表への参照を置く（エンジンの中で、ハッシュテーブルで引く）
                    Expr::Bind(name) => match get(&name).values {
                        set if set.len() > crate::bind_set::EXPAND_LIMIT => list.push(Expr::BindSet(set)),
                        set => list.extend(set.exprs()),
                    },
                    v => list.push(v),
                }
            }
            if list.is_empty() {
                *e = Expr::Binary(BinOp::Eq, Box::new(Expr::Int(1)), Box::new(Expr::Int(i64::from(*not))));
            } else {
                *values = list;
            }
        }
        Expr::Call(_, args) => args.iter_mut().for_each(|a| replace_binds_expr(a, get, many)),
        Expr::Neg(x) | Expr::Not(x) | Expr::IsNull(x, _) => replace_binds_expr(x, get, many),
        Expr::Binary(_, l, r) => {
            replace_binds_expr(l, get, many);
            replace_binds_expr(r, get, many);
        }
        _ => {}
    }
}

/// ステップの中のバインド変数（@名前）を、今の値に置き換える（ステップを始めるときに呼ぶ）。
/// 式の中のものは定数に、データセット名の所のものはその名前にする。データセット型が空のとき:
/// STREAM は並びから外す（何も残らなければ datasets が空になる。呼んだ側がステップを飛ばす）、OUTPUT は _NULL_、
/// LOOKUP・内側 FOREACH は手本のデータセットを「どの行も合わない条件」で引く（1件も見つからない）、GROUPBY の出力先はエラー
pub fn replace_binds(program: &mut Program, get: &dyn Fn(&str) -> Bound) -> std::result::Result<Vec<BindNote>, String> {
    #[derive(Default)]
    struct Found {
        errs: Vec<String>,
        notes: Vec<BindNote>,
    }
    /// 式を置き換える。値が2個以上あるバインド変数を1つの値として使っていたら、文の行と名前を付けて覚える
    fn expr(e: &mut Expr, get: &dyn Fn(&str) -> Bound, found: &mut Found, line: usize, stmt: &str) {
        let mut many = Vec::new();
        replace_binds_expr(e, get, &mut many);
        for (name, count, first) in many {
            if !found.notes.iter().any(|n| n.line == line && n.name == name) {
                found.notes.push(BindNote { line, stmt: stmt.to_string(), name, count, first, dataset: false });
            }
        }
    }
    fn first(b: &Bound) -> Option<String> {
        match b.values.exprs().next() {
            Some(Expr::Str(s)) => Some(s),
            _ => None,
        }
    }
    /// 出力先の @名前 に、データセットが2個以上入っていたら覚える（書き出す先は1番目だけ）
    fn many_outputs(b: &Bound, name: &str, line: usize, stmt: &str, found: &mut Found) {
        if let (true, Some(first)) = (b.values.len() > 1, first(b)) {
            found.notes.push(BindNote { line, stmt: stmt.to_string(), name: name.to_string(), count: b.values.len(), first, dataset: true });
        }
    }
    fn spec(s: &mut Lookup, what: &str, get: &dyn Fn(&str) -> Bound, found: &mut Found) {
        if let Some((lib, name)) = bind_dataset(&s.dataset) {
            let lib = lib.to_string();
            let b = get(name);
            // 参照の表は、1つのデータセットから作る。2個以上入っていたら、どれを引くか決められないのでエラー（利用者の決め。何個も読むのは STREAM だけ）
            if b.values.len() > 1 {
                found.errs.push(format!(
                    "{}行目: {what} @{name}: バインド変数 @{name} に、データセットが {} 個入っています（{what} で読めるデータセットは 1 つです。何個も続けて読めるのは、STREAM ライブラリ名.@{name}; です）",
                    s.line,
                    b.values.len()
                ));
            }
            match first(&b) {
                Some(found) => s.dataset = qualify(&lib, found),
                None => match b.template {
                    Some(template) => {
                        s.dataset = qualify(&lib, template);
                        s.where_ = Some(Expr::Binary(BinOp::Eq, Box::new(Expr::Int(1)), Box::new(Expr::Int(0))));
                    }
                    // 1 度もデータセットが入っていない: 列の形が分からないので、引けない
                    None => found.errs.push(format!(
                        "{}行目: {what} @{name}: バインド変数 @{name} が空で、まだ 1 度もデータセットが入っていないので、読む列の形が分かりません（先に、データセットの名前を入れます。宣言の初期値か、bind.{name} の UPDATE で）",
                        s.line
                    )),
                },
            }
        }
        let line = s.line;
        if let Some(w) = &mut s.where_ {
            expr(w, get, found, line, what);
        }
        for k in &mut s.key {
            if let KeyValue::Const(c) = &mut k.value {
                expr(c, get, found, line, what);
            }
        }
    }
    fn stmts(list: &mut [Stmt], get: &dyn Fn(&str) -> Bound, found: &mut Found) {
        for s in list {
            match s {
                Stmt::Assign(a) | Stmt::AddAssign(a) => expr(&mut a.expr, get, found, a.line, "代入"),
                Stmt::If(i) => {
                    expr(&mut i.cond, get, found, i.line, "IF");
                    stmts(&mut i.then, get, found);
                    stmts(&mut i.else_, get, found);
                }
                Stmt::Lookup(l) => spec(l, "LOOKUP", get, found),
                Stmt::ForEach(f) => {
                    spec(&mut f.spec, "FOREACH", get, found);
                    stmts(&mut f.body, get, found);
                }
                Stmt::Output(o) => {
                    if let Some((lib, name)) = o.out.as_deref().filter(|_| o.file.is_none()).and_then(bind_dataset) {
                        let lib = lib.to_string();
                        let b = get(name);
                        let stmt = if o.erase { "ERASE" } else if !o.modify_key.is_empty() { "MODIFY" } else if o.append { "INSERT" } else { "OUTPUT" };
                        many_outputs(&b, name, o.line, stmt, found);
                        o.out = Some(first(&b).map_or_else(|| "_NULL_".to_string(), |found| qualify(&lib, found)));
                    }
                }
                Stmt::GroupBy(g) => {
                    if let Some((lib, name)) = bind_dataset(&g.out) {
                        let lib = lib.to_string();
                        let b = get(name);
                        many_outputs(&b, name, g.line, "GROUPBY", found);
                        match first(&b) {
                            Some(found) => g.out = qualify(&lib, found),
                            None => found.errs.push(format!(
                                "{}行目: GROUPBY @{name}: バインド変数 @{name} が空です（集計の出力先は、書き出さないことにできません）",
                                g.line
                            )),
                        }
                    }
                }
                Stmt::Iterate(it) => {
                    match &mut it.source {
                        IterSource::Range(a, b) => {
                            expr(a, get, found, it.line, "FOREACH");
                            expr(b, get, found, it.line, "FOREACH");
                        }
                        IterSource::List(values) => values.iter_mut().for_each(|v| expr(v, get, found, it.line, "FOREACH")),
                        IterSource::Vars(_) => {}
                    }
                    stmts(&mut it.body, get, found);
                }
                Stmt::Increment(_) | Stmt::Recall(_) => {}
            }
        }
    }
    let mut found = Found::default();
    let fe = &mut program.stream;
    if fe.datasets.iter().any(|d| matches!(d, DatasetItem::Name(n) if bind_dataset(n).is_some())) {
        let mut items = Vec::new();
        for item in fe.datasets.drain(..) {
            match item {
                DatasetItem::Name(n) if bind_dataset(&n).is_some() => {
                    let (lib, bind) = bind_dataset(&n).unwrap_or_default();
                    for v in get(bind).values.exprs() {
                        if let Expr::Str(s) = v {
                            items.push(DatasetItem::Bound { name: qualify(lib, s), bind: bind.to_string() });
                        }
                    }
                }
                other => items.push(other),
            }
        }
        if !items.is_empty() {
            fe.dataset = items.iter().map(DatasetItem::text).collect::<Vec<_>>().join(" ");
        }
        fe.datasets = items;
    }
    let line = fe.line;
    if let Some(w) = &mut fe.where_ {
        expr(w, get, &mut found, line, "STREAM");
    }
    for k in &mut fe.key {
        if let KeyValue::Const(c) = &mut k.value {
            expr(c, get, &mut found, line, "STREAM");
        }
    }
    stmts(&mut fe.body, get, &mut found);
    match found.errs.into_iter().next() {
        Some(e) => Err(e),
        None => Ok(found.notes),
    }
}

/// スクリプト全体（1つ以上のステップを上から並べたもの。spec §3.1）
#[derive(Debug, Clone, PartialEq)]
pub struct Script {
    pub steps: Vec<Program>,
}

/// ライブラリに書いてよいこと（LIB_W。ただの LIB は読むだけ。リファレンス 4章）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Access {
    /// 読むだけ
    #[default]
    Read,
    /// OUTPUT で書ける・APPEND で足せる
    Write,
}

/// LIB 文（ライブラリ名とフォルダ）
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Libname {
    pub name: String,
    /// フォルダ、または S3 の場所（'s3://バケット/フォルダ'）
    pub path: String,
    /// S3: 認証なしで読む（公開バケット。LIB … anonymous;）
    pub anonymous: bool,
    /// S3: リージョン（region=。書かなければバケットから調べる）
    pub region: Option<String>,
    /// 書いてよいこと（write / append。書かなければ読むだけ）
    pub access: Access,
    /// S3: 接続先（endpoint='http://…'。S3 互換のサーバー。書かなければ AWS）
    pub endpoint: Option<String>,
    /// CSV: フォルダの CSV をデータセットとして読むライブラリの、CSV の読み方（列は書かない。全部の列を文字列として読む）
    pub csv: Option<CsvDef>,
    /// CSV_W: 書くときの文字コード（encoding=。書かなければ UTF-8）
    pub csv_encoding: Option<CsvOutEncoding>,
    /// ODBC ／ ODBC_W: DB の表をデータセットとして読み書きするライブラリの、つなぎ方（path は、表示用に、接続の文字列か「env=名前」）
    pub odbc: Option<OdbcLib>,
    /// HIVE: フォルダの下の「名前」のフォルダ（中は 列=値 のフォルダに分けた Parquet）を、データセットとして読むライブラリ
    pub hive: bool,
}

/// DB のライブラリ（ODBC）のつなぎ方（リファレンス 16章）
#[derive(Debug, Clone, PartialEq, Default)]
pub struct OdbcLib {
    /// ODBC の接続の文字列（'DSN=名前' など）
    pub connection: Option<String>,
    /// env=（接続の文字列を入れた環境変数の名前）
    pub env: Option<String>,
    /// schema=（表の名前の前に付けるスキーマ）
    pub schema: Option<String>,
}

/// ステップ（STREAM データセット; 文... RUN;）
#[derive(Debug, Clone, PartialEq)]
pub struct Stream {
    /// データセットの指定（表示用。並びの場合は書いた指定を空白でつないだもの）
    pub dataset: String,
    /// データセットの並び（spec §4.1）。1つの名前だけなら [Name(dataset)]
    pub datasets: Vec<DatasetItem>,
    /// filename=（読んでいるデータセットの名前を入れる変数。spec §4.1）
    pub filename: Option<String>,
    /// rownum=（読んでいる行が、そのデータセットの何行目かを入れる変数。Excel は Excel の行番号。リファレンス 1.7）
    pub rownum: Option<String>,
    /// parallel=file / parallel=rowgroup（並列に処理する。spec §4）
    pub parallel: bool,
    /// parallel=rowgroup（Row Group ごとに並列に処理する。spec §4。true なら parallel も true）
    pub rowgroup: bool,
    /// 読み込む列（PDV に入れる列、この順に並ぶ）。空なら全列
    pub var: Vec<String>,
    /// keep= の各列を入れる PDV の変数名（var と同じ長さ。keep=(列 -> 変数) で付け替えたもの。リファレンス 2章）
    pub var_names: Vec<String>,
    /// drop=（PDV に入れない列）。列名を直すとき（compile::resolve_columns）に、残りの列を var に入れて空にする
    pub drop: Vec<String>,
    /// 読み込んだ行を絞り込む条件（入力データの列だけを使える。keep= / drop= で外した列も可）
    pub where_: Option<Expr>,
    /// key=（仮想データセットでだけ使える。右側は定数）
    pub key: Vec<KeyPair>,
    /// rows=（仮想データセットでだけ使える。必須。spec §3A）
    pub rows: Option<Expr>,
    /// row=（仮想データセットでだけ使える。spec §3A）
    pub firstrow: Option<Expr>,
    /// rows=2..10 の終わり（10）。始まり（2）は firstrow に入れる
    pub rows_to: Option<Expr>,
    /// version=（UPDATE で更新した Parquet の、どの版の姿を読むか。None なら最新。リファレンス 7章）
    pub version: Option<u32>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
    /// APPEND データセット; で始めたステップ（行を足すステップ。PDV は、足す先と同じ列の、空の 1 行から始まり、1 回だけ回る。
    /// dataset・datasets は、足す先。リファレンス 6章）
    pub append: bool,
    /// 閉じる RUN; / LIVE; の行番号（デバッガが、1行の処理の終わりとして示す）
    pub end_line: usize,
    pub body: Vec<Stmt>,
    /// LIVE; で閉じた（動き続ける。spec §3.10）。RUN; なら None
    pub live: Option<Live>,
}

/// LIVE [interval=秒];（STREAM を閉じ、動き続ける。spec §3.10）
#[derive(Debug, Clone, PartialEq)]
pub struct Live {
    /// 置き場を見に行く間隔（秒）
    pub interval: u64,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// LIVE の、置き場を見に行く間隔の既定（秒）
pub const LIVE_INTERVAL: u64 = 5;

/// STREAM のデータセットの指定1つ（spec §4.1）。何個も読むときは、名前を空白で区切って並べるか、データセット型のバインド変数に入れるか、
/// 名前の頭で選ぶ（前方一致 data:。2026-12-27 に戻した）。番号の範囲 data01-data12・ワイルドカード data* は、無い（2026-12-26 に無くした）
#[derive(Debug, Clone, PartialEq)]
pub enum DatasetItem {
    /// 名前（ライブラリ名.データセット名、または1レベル名。置き換える前のバインド変数 @名前 も、この形）
    Name(String),
    /// データセット型のバインド変数（bind）の値から来た名前。無いデータセットは、エラーにせず飛ばす（パンドラの箱に入れる）
    Bound { name: String, bind: String },
    /// 前方一致（ライブラリ名.名前の頭:）。prefix は、最後の : を除いたもの。名前が prefix で始まるデータセット（Parquet のライブラリ・CSV のライブラリ）を、名前の順に読む。
    /// 1つも無くても、エラーにしない（LIVE; では、置かれるのを待つ）
    Prefix { prefix: String },
}

impl DatasetItem {
    /// データセット名（表示用）
    pub fn text(&self) -> String {
        match self {
            DatasetItem::Name(n) => n.clone(),
            DatasetItem::Bound { name, .. } => name.clone(),
            DatasetItem::Prefix { prefix } => format!("{prefix}:"),
        }
    }
}

/// データセットの指定1つ（空白をはさまずに続く部分）を、名前か、前方一致（最後が :）に分ける（* ? と、途中の : は書けない）
fn classify_dataset(text: &str) -> Result<DatasetItem, String> {
    let (body, prefix) = match text.strip_suffix(':') {
        Some(body) => (body, true),
        None => (text, false),
    };
    if body.contains(['*', '?', ':']) {
        return Err(format!(
            "データセット名「{text}」に * ? は書けません（名前の頭で選ぶときは、最後に : を付けて STREAM ライブラリ.名前の頭:; と書きます。: は、名前の最後にだけ書けます）"
        ));
    }
    if !prefix {
        return Ok(DatasetItem::Name(text.to_string()));
    }
    // 名前の頭は、1文字以上（ライブラリ全部を読む「売上.:」は、書けない）
    let member = body.split_once('.').map_or(body, |(_, m)| m);
    if member.is_empty() {
        return Err(format!("「{text}」: : の前に、データセットの名前の頭を書きます（例: STREAM 売上.明細_:;）"));
    }
    Ok(DatasetItem::Prefix { prefix: body.to_string() })
}

/// 書き出さない出力先（OUTPUT _NULL_;）の名前か（大文字小文字は区別しない）
pub fn is_null_output(name: &str) -> bool {
    name.eq_ignore_ascii_case("_NULL_")
}

/// FOREACH の中に書ける文
#[derive(Debug, Clone, PartialEq)]
pub enum Stmt {
    Lookup(Lookup),
    Output(Output),
    /// 変数 = 式;
    Assign(Assign),
    /// 変数 ++;
    Increment(Increment),
    /// 変数 += 式;（加算文。NULL は 0 とみなす）
    AddAssign(Assign),
    /// IF 条件 THEN ...
    If(If),
    /// 内側の FOREACH
    ForEach(InnerForEach),
    /// 繰り返し（FOREACH 変数 in (...)。リファレンス 23.1）
    Iterate(Iterate),
    /// GROUPBY（集計）
    GroupBy(GroupBy),
    /// RECALL（キーごとに、最後に覚えた値を思い出す。spec §3.8）
    Recall(Recall),
}

/// 内側の FOREACH（キーに該当するレコードを順に PDV に入れて本体を繰り返す）
#[derive(Debug, Clone, PartialEq)]
pub struct InnerForEach {
    /// データセット名と in= / key= / keep=（LOOKUP と同じ形）
    pub spec: Lookup,
    pub body: Vec<Stmt>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// 繰り返し（FOREACH 変数 in (...); 文... END;。リファレンス 23.1）
#[derive(Debug, Clone, PartialEq)]
pub struct Iterate {
    /// 繰り返す変数
    pub var: String,
    pub source: IterSource,
    pub body: Vec<Stmt>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// 繰り返す値の並び
#[derive(Debug, Clone, PartialEq)]
pub enum IterSource {
    /// 開始 .. 終了（両端を含む）
    Range(Expr, Expr),
    /// 値, 値, ...
    List(Vec<Expr>),
    /// of 変数...（変数の並び。名前N-名前M は展開済み）。繰り返す変数はその回の変数の別名になる
    Vars(Vec<String>),
}

/// 条件の式だけを読む（デバッガの、条件付きの止める点）。書き方は IF の条件と同じ
pub fn parse_condition(src: &str) -> Result<Expr, ParseError> {
    let mut p = Parser { tokens: tokenize(src)?, pos: 0, root: None, in_csv_file: false, vds: false, depth: 0, else_ifs: 0, ops: 0, live: None, update_stmt: None, append_target: None, row_outputs: Vec::new(), group_outputs: 0, in_output: false, suspects: Vec::new(), binds: Vec::new(), stream_single: None };
    let e = p.parse_expr()?;
    let t = p.peek();
    if t.kind != TokenKind::Eof {
        return Err(p.error_at(t, format!("条件の後に余分なものがあります（{}）", describe(t))));
    }
    Ok(e)
}

/// 式の中の today() を、日付の定数に置き換える。置き換えたものがあれば true
pub fn replace_today_expr(e: &mut Expr, today: i32) -> bool {
    match e {
        Expr::Call(name, args) if name == "today" && args.is_empty() => {
            *e = Expr::Date(today);
            true
        }
        Expr::Call(_, args) => args.iter_mut().fold(false, |found, a| replace_today_expr(a, today) | found),
        Expr::Neg(x) | Expr::Not(x) | Expr::IsNull(x, _) | Expr::In(x, _, _) => replace_today_expr(x, today),
        Expr::Binary(_, l, r) => replace_today_expr(l, today) | replace_today_expr(r, today),
        _ => false,
    }
}

/// スクリプトの中の today() を、日付の定数に置き換える（実行を始めたときの日付で固定する。リファレンス 9章）。
/// 置き換えたものがあれば true
pub fn replace_today(program: &mut Program, today: i32) -> bool {
    use replace_today_expr as expr;
    fn spec(s: &mut Lookup, today: i32) -> bool {
        let mut found = s.where_.as_mut().is_some_and(|w| expr(w, today));
        for k in &mut s.key {
            if let KeyValue::Const(c) = &mut k.value {
                found |= expr(c, today);
            }
        }
        found
    }
    fn stmts(list: &mut [Stmt], today: i32) -> bool {
        let mut found = false;
        for s in list {
            found |= match s {
                Stmt::Assign(a) | Stmt::AddAssign(a) => expr(&mut a.expr, today),
                Stmt::If(i) => expr(&mut i.cond, today) | stmts(&mut i.then, today) | stmts(&mut i.else_, today),
                Stmt::Lookup(l) => spec(l, today),
                Stmt::ForEach(f) => spec(&mut f.spec, today) | stmts(&mut f.body, today),
                Stmt::Iterate(it) => {
                    let in_source = match &mut it.source {
                        IterSource::Range(a, b) => expr(a, today) | expr(b, today),
                        IterSource::List(values) => values.iter_mut().fold(false, |found, v| expr(v, today) | found),
                        IterSource::Vars(_) => false,
                    };
                    in_source | stmts(&mut it.body, today)
                }
                Stmt::Output(_) | Stmt::Increment(_) | Stmt::GroupBy(_) | Stmt::Recall(_) => false,
            };
        }
        found
    }
    let fe = &mut program.stream;
    let mut found = fe.where_.as_mut().is_some_and(|w| expr(w, today));
    for k in &mut fe.key {
        if let KeyValue::Const(c) = &mut k.value {
            found |= expr(c, today);
        }
    }
    found | stmts(&mut fe.body, today)
}

/// 「名前N-名前M」を名前の並びに展開する（末尾の番号で範囲を作る。SAS と同じ）。
/// 番号の桁数が同じなら、その桁数でそろえる（例: 月01-月12）。
fn expand_numbered(from: &str, to: &str) -> Result<Vec<String>, String> {
    let split = |s: &str| {
        let digits = s.chars().rev().take_while(|c| c.is_ascii_digit()).count();
        let (prefix, num) = s.split_at(s.len() - digits);
        (prefix.to_string(), num.to_string())
    };
    let ((p1, n1), (p2, n2)) = (split(from), split(to));
    if n1.is_empty() || n2.is_empty() || p1 != p2 {
        return Err(format!(
            "「{from}-{to}」は変数の範囲として読めません（同じ名前の後ろに番号を付けた形で書きます。例: 売上1-売上12）"
        ));
    }
    let (a, b): (u64, u64) = match (n1.parse(), n2.parse()) {
        (Ok(a), Ok(b)) if a <= b && b - a < 100_000 => (a, b),
        _ => return Err(format!("「{from}-{to}」の番号の範囲が正しくありません（小さい番号から大きい番号へ書きます）")),
    };
    let width = if n1.len() == n2.len() { n1.len() } else { 0 };
    Ok((a..=b).map(|n| format!("{p1}{n:0width$}")).collect())
}

/// 文の並びを、入れ子（IF・内側 FOREACH・繰り返しの中）も含めて書かれた順（前順）にたどる。
/// 参照データ（LOOKUP / 内側 FOREACH）と OUTPUT の番号付けは、コンパイルと実行の両方でこの順に従う。
/// 文の並びのどこかで変数 name を使っているか（式・key=・GROUPBY の key=・RECALL の key=）。
/// 並列でないときに _PARALLEL_ID_ を PDV に加えるかを決めるのに使う（spec §4）
pub fn mentions_var(list: &[Stmt], name: &str) -> bool {
    fn expr(e: &Expr, name: &str) -> bool {
        match e {
            Expr::Var(v) => crate::names::same(v, name),
            Expr::Call(_, args) => args.iter().any(|a| expr(a, name)),
            Expr::Neg(x) | Expr::Not(x) | Expr::IsNull(x, _) | Expr::In(x, _, _) => expr(x, name),
            Expr::Binary(_, l, r) => expr(l, name) || expr(r, name),
            _ => false,
        }
    }
    fn spec(s: &Lookup, name: &str) -> bool {
        s.where_.as_ref().is_some_and(|w| expr(w, name))
            || s.key.iter().any(|k| match &k.value {
                KeyValue::Var(v) => crate::names::same(v, name),
                KeyValue::Const(c) => expr(c, name),
            })
    }
    list.iter().any(|s| match s {
        Stmt::Assign(a) | Stmt::AddAssign(a) => expr(&a.expr, name),
        Stmt::If(i) => expr(&i.cond, name) || mentions_var(&i.then, name) || mentions_var(&i.else_, name),
        Stmt::Lookup(l) => spec(l, name),
        Stmt::ForEach(f) => spec(&f.spec, name) || mentions_var(&f.body, name),
        Stmt::Iterate(it) => {
            let in_source = match &it.source {
                IterSource::Range(a, b) => expr(a, name) || expr(b, name),
                IterSource::List(values) => values.iter().any(|v| expr(v, name)),
                IterSource::Vars(vars) => vars.iter().any(|v| crate::names::same(v, name)),
            };
            in_source || mentions_var(&it.body, name)
        }
        Stmt::GroupBy(g) => g.key.iter().any(|k| crate::names::same(k, name)),
        Stmt::Recall(r) => r.key.iter().any(|k| crate::names::same(k, name)),
        Stmt::Output(_) | Stmt::Increment(_) => false,
    })
}

pub fn walk_stmts<'a>(stmts: &'a [Stmt], out: &mut Vec<&'a Stmt>) {
    for s in stmts {
        out.push(s);
        match s {
            Stmt::If(i) => {
                walk_stmts(&i.then, out);
                walk_stmts(&i.else_, out);
            }
            Stmt::ForEach(f) => walk_stmts(&f.body, out),
            Stmt::Iterate(it) => walk_stmts(&it.body, out),
            _ => {}
        }
    }
}

/// 代入文
#[derive(Debug, Clone, PartialEq)]
pub struct Assign {
    pub target: String,
    pub expr: Expr,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// 加算文（変数 ++;）
#[derive(Debug, Clone, PartialEq)]
pub struct Increment {
    pub target: String,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// 式
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Int(i64),
    Float(f64),
    Str(String),
    /// null（NULL の代入 `x = null;` にだけ使う。spec §3.2）
    Null,
    /// 日付の定数（1970-01-01 からの日数）
    Date(i32),
    /// 日時の定数（1970-01-01 00:00:00 からのマイクロ秒。spec §3.9）
    DateTime(i64),
    Var(String),
    /// バインド変数（@名前。名前は @ を除いたもの）。ステップを始めるときに、今の値の定数に置き換える（replace_binds）
    Bind(String),
    /// in ( ) の中の、値の多いバインド変数（置き換えた後の形。値を並べずに、共有の表を引く）
    BindSet(std::sync::Arc<crate::bind_set::BindSet>),
    /// まだ値が入っていないバインド変数（置き換えた後の形。型の付いた NULL）
    BindNull(CsvType),
    /// 関数の呼び出し（関数名は小文字にそろえる。リファレンス 9章）
    Call(String, Vec<Expr>),
    /// 単項マイナス
    Neg(Box<Expr>),
    /// not
    Not(Box<Expr>),
    /// x is null（true なら x is not null）。結果は真か偽で、不明にならない
    IsNull(Box<Expr>, bool),
    /// x in (値, …)（true なら x not in (値, …)）。値は定数だけ（数値・文字列・日付・日時）。
    /// x = 値 or x = 値 … と同じ意味（x が NULL なら不明）
    In(Box<Expr>, Vec<Expr>, bool),
    Binary(BinOp, Box<Expr>, Box<Expr>),
}

/// 二項演算子
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    /// =
    Eq,
    /// ^=
    Ne,
    /// <
    Lt,
    /// <=
    Le,
    /// >
    Gt,
    /// >=
    Ge,
    And,
    Or,
    /// ||（文字列をつなぐ）
    Concat,
}

impl BinOp {
    /// スクリプトでの書き方
    pub fn symbol(self) -> &'static str {
        match self {
            BinOp::Add => "+",
            BinOp::Sub => "-",
            BinOp::Mul => "*",
            BinOp::Div => "/",
            BinOp::Eq => "=",
            BinOp::Ne => "^=",
            BinOp::Lt => "<",
            BinOp::Le => "<=",
            BinOp::Gt => ">",
            BinOp::Ge => ">=",
            BinOp::And => "and",
            BinOp::Or => "or",
            BinOp::Concat => "||",
        }
    }

    /// 結合の強さ（大きいほど強い。parse_expr の優先順位と同じ）
    fn precedence(self) -> u8 {
        match self {
            BinOp::Or => 1,
            BinOp::And => 2,
            BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => 4,
            BinOp::Concat => 5,
            BinOp::Add | BinOp::Sub => 6,
            BinOp::Mul | BinOp::Div => 7,
        }
    }
}

impl Expr {
    /// 結合の強さ（not は 3、単項マイナスと値は最も強い）
    fn precedence(&self) -> u8 {
        match self {
            Expr::Binary(op, _, _) => op.precedence(),
            Expr::Not(_) => 3,
            Expr::IsNull(_, _) | Expr::In(..) => 4,
            _ => 8,
        }
    }
}

/// 式をスクリプトと同じ書き方で表示する（統計・エラー表示用）。必要なところだけ ( ) を付ける。
impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 子の結合が親より弱ければ ( ) を付ける（右側は同じ強さでも付ける: a - (b - c)）
        let child = |f: &mut fmt::Formatter<'_>, e: &Expr, min: u8| {
            if e.precedence() < min {
                write!(f, "({e})")
            } else {
                write!(f, "{e}")
            }
        };
        match self {
            Expr::Int(v) => write!(f, "{v}"),
            Expr::Float(v) => write!(f, "{v:?}"),
            Expr::Str(s) => write!(f, "'{}'", s.replace('\'', "''")),
            Expr::Date(d) => write!(f, "'{}'d", date::format_ymd(*d)),
            Expr::DateTime(t) => write!(f, "'{}'dt", date::format_datetime(*t)),
            Expr::Var(name) => write!(f, "{name}"),
            Expr::Bind(name) => write!(f, "@{name}"),
            Expr::BindSet(set) => write!(f, "@{}", set.name),
            Expr::Null | Expr::BindNull(_) => write!(f, "null"),
            Expr::IsNull(e, not) => {
                child(f, e, 5)?;
                write!(f, "{}", if *not { " is not null" } else { " is null" })
            }
            Expr::In(e, values, not) => {
                child(f, e, 5)?;
                write!(f, "{}", if *not { " not in (" } else { " in (" })?;
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{v}")?;
                }
                write!(f, ")")
            }
            Expr::Call(name, args) => {
                write!(f, "{name}(")?;
                for (i, a) in args.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{a}")?;
                }
                write!(f, ")")
            }
            Expr::Neg(e) => {
                write!(f, "-")?;
                child(f, e, 8)
            }
            Expr::Not(e) => {
                write!(f, "not ")?;
                child(f, e, 3)
            }
            Expr::Binary(op, l, r) => {
                let p = op.precedence();
                child(f, l, p)?;
                write!(f, " {} ", op.symbol())?;
                child(f, r, p + 1)
            }
        }
    }
}

/// IF 文
#[derive(Debug, Clone, PartialEq)]
pub struct If {
    pub cond: Expr,
    /// 条件が真のときに実行する文（THEN 文; なら1つ、THEN do; ... END; なら0個以上）
    pub then: Vec<Stmt>,
    /// 条件が偽（NULL を含む）のときに実行する文（ELSE が無ければ空）。
    /// ELSE IF は、ELSE の後ろの文1つが IF 文であるものとして表す。
    pub else_: Vec<Stmt>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// OUTPUT 文
#[derive(Debug, Clone, PartialEq)]
pub struct Output {
    /// 出力先。None は .vds の本体の `OUTPUT;`（1行を返す。リファレンス 18章）。スクリプトでは必ず Some
    pub out: Option<String>,
    /// keep=（出力する変数。この順に並べる）。空なら指定なし
    pub keep: Vec<String>,
    /// keep= の各変数を書き出すときの列名（keep と同じ長さ。keep=(変数 -> 列名) で付けたもの）
    pub names: Vec<String>,
    /// drop=（出力しない変数）。空なら指定なし
    pub drop: Vec<String>,
    /// APPEND 文（今あるファイルの後ろに足す。リファレンス 6章）。OUTPUT 文なら false
    pub append: bool,
    /// MODIFY 文の key=（DB の表の、この列が合う行を変更する。リファレンス 7.5）。MODIFY 文でなければ空
    pub modify_key: Vec<String>,
    /// UPDATE 文（読んでいる STREAM のデータセットの、今の行を更新する。out はそのデータセット。keep の最後は行番号。
    /// 構文解析のときは、keep は行番号だけで、drop が更新しない列。実行のときに、変える列を keep に入れて drop を空にする）
    pub update: bool,
    /// DELETE 文（読んでいる STREAM のデータセットの、今の行を消す。update も true。keep は行番号だけ）
    pub delete: bool,
    /// ERASE 文（DB の表の、modify_key の列が合う行を消す。keep は modify_key と同じ）
    pub erase: bool,
    /// INSERT 文（APPEND データセット; で始めたステップの、今の行を、そのデータセットの最後に足す。out はそのデータセット。append も true。
    /// 書く列は、足す先の列の全部（コンパイルのときに決める）。リファレンス 6章）
    pub insert: bool,
    /// partition=（HIVE のライブラリに、初めて書くときの、フォルダを分ける列。リファレンス 13章）。空なら指定なし
    pub partition: Vec<String>,
    /// OUTPUT CSV 'ファイル'（ライブラリを通さずに、CSV のファイルに直接書く。リファレンス 14.5）。
    /// out は、表示用の名前（csv_file_name）
    pub file: Option<Box<CsvFile>>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// OUTPUT CSV 'ファイル' の書き出し先
#[derive(Debug, Clone, PartialEq)]
pub struct CsvFile {
    /// ファイルの場所（ROOT のフォルダを付けたもの）
    pub path: String,
    /// 書き方（delimiter= header= quote= null=）
    pub def: CsvDef,
    pub encoding: CsvOutEncoding,
}

/// OUTPUT CSV 'ファイル' の出力先の、表示用の名前（統計・エラー・フローの図に出す。スクリプトに書く形と同じ）
pub fn csv_file_name(path: &str) -> String {
    format!("CSV '{}'", path.replace('\'', "''"))
}

/// csv_file_name の名前か
pub fn is_csv_file_name(name: &str) -> bool {
    name.starts_with("CSV '")
}

/// OUTPUT CSV 'ファイル' に書けるオプション（keep=・drop= のほか）
pub(crate) const CSV_FILE_OPTIONS: &[&str] = &["encoding", "delimiter", "header", "quote", "null"];

/// 集計の種類（リファレンス 5章）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggFunc {
    Sum,
    Min,
    Max,
    Mean,
}

impl AggFunc {
    /// オプション名（sum / min / max / mean）
    pub fn name(self) -> &'static str {
        match self {
            AggFunc::Sum => "sum",
            AggFunc::Min => "min",
            AggFunc::Max => "max",
            AggFunc::Mean => "mean",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "sum" => AggFunc::Sum,
            "min" => AggFunc::Min,
            "max" => AggFunc::Max,
            "mean" => AggFunc::Mean,
            _ => return None,
        })
    }
}

/// 集計する変数1つ（sum=売上 / mean=(売上 -> 売上平均)）
#[derive(Debug, Clone, PartialEq)]
pub struct AggItem {
    pub var: String,
    /// -> で付けた、出力の列名
    pub name: Option<String>,
}

/// GROUPBY 文（リファレンス 5章）
#[derive(Debug, Clone, PartialEq)]
pub struct GroupBy {
    pub key: Vec<String>,
    /// 集計（書いた順。1つの集計に複数の変数を書ける）
    pub aggs: Vec<(AggFunc, Vec<AggItem>)>,
    pub out: String,
    /// partition=（HIVE のライブラリに、初めて書くときの、フォルダを分ける列）。空なら指定なし
    pub partition: Vec<String>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// RECALL 文（spec §3.8。リファレンス 8章）
#[derive(Debug, Clone, PartialEq)]
pub struct Recall {
    pub key: Vec<String>,
    pub var: Vec<String>,
    pub in_flag: Option<String>,
    /// conflict=（並列のとき、領域で分けずに数える。同じキーが2つの領域に出てきたときの扱い。spec §4）
    pub conflict: Option<Conflict>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// RECALL の conflict= の値
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conflict {
    /// 同じキーが2つの領域に出てきたらエラー
    Error,
    /// 最後まで動かし、2つの領域に出てきたキーをパンドラの箱で知らせる
    Box,
}

/// LOOKUP 文
#[derive(Debug, Clone, PartialEq)]
pub struct Lookup {
    pub dataset: String,
    pub in_flag: Option<String>,
    pub key: Vec<KeyPair>,
    /// keep=（PDV に入れる参照データの列）
    pub var: Vec<String>,
    /// keep= の各列を入れる PDV の変数名（var と同じ長さ。keep=(列 -> 変数) で付け替えたもの。リファレンス 2章）
    pub var_names: Vec<String>,
    /// where=（参照データの行を絞り込む条件）
    pub where_: Option<Expr>,
    /// sortkey=（内側 FOREACH で、行を回す順番の列。小さい順だけ。where= とは一緒に書けない。リファレンス 3.10）
    pub order: Vec<String>,
    /// rows=（仮想データセットの FOREACH で、where= に合った行をいくつ受け取るか。spec §3A）
    pub rows: Option<Expr>,
    /// row=（仮想データセットで、where= に合った行の何行目から受け取るか。spec §3A）
    pub firstrow: Option<Expr>,
    /// rows=2..10 の終わり（10）。始まり（2）は firstrow に入れる
    pub rows_to: Option<Expr>,
    /// search=（key= にベクトルの列があるときの探し方。approx なら Some(true)、exact なら Some(false)。リファレンス 19.5）
    pub approx: Option<bool>,
    /// 文の行番号（エラー表示用）
    pub line: usize,
}

/// key= の1項目: 参照データの列と、値を一致させるもの（リファレンス 2章）。
/// `key=列` は列と同じ名前の変数、`key=(変数 -> 列)` は名前の違う変数、`key=(定数 -> 列)` は定数と対応づける。
#[derive(Debug, Clone, PartialEq)]
pub struct KeyPair {
    pub column: String,
    pub value: KeyValue,
}

/// key= の右側
#[derive(Debug, Clone, PartialEq)]
pub enum KeyValue {
    /// PDV の変数
    Var(String),
    /// 定数（STREAM の仮想データセットでだけ使える。コンパイル時に確かめる）
    Const(Expr),
}

impl KeyPair {
    /// 列と同じ名前の変数と対応づける（key=列 の形）
    pub fn same(name: &str) -> Self {
        KeyPair { column: name.to_string(), value: KeyValue::Var(name.to_string()) }
    }
}

// ---------------------------------------------------------------------------
// エラー
// ---------------------------------------------------------------------------

/// 構文エラー（何行目・何文字目か付き）
#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub line: usize,
    pub col: usize,
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}行目 {}文字目: {}", self.line, self.col, self.message)
    }
}

impl std::error::Error for ParseError {}

// ---------------------------------------------------------------------------
// 字句解析（文字の並び → トークンの並び）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    /// 単語（キーワード・名前・列名など）
    Word(String),
    /// 引用符で囲まれた文字列（'...' または "..."。中身のみ）
    Str(String),
    /// 日付の定数（'2026-01-01'd）。1970-01-01 からの日数
    Date(i32),
    /// 日時の定数（'2026-01-01 10:00:00'dt）。1970-01-01 00:00:00 からのマイクロ秒
    DateTime(i64),
    /// =
    Eq,
    /// ;
    Semi,
    /// ,（関数の引数の区切り）
    Comma,
    /// ..（繰り返しの範囲。FOREACH i in (1 .. 3)）
    DotDot,
    /// 演算子・括弧（+ - * / ( )）
    Op(char),
    /// ++
    PlusPlus,
    /// ||
    Concat,
    /// +=
    PlusEq,
    /// ^=
    Ne,
    /// <
    Lt,
    /// <=
    Le,
    /// >
    Gt,
    /// >=
    Ge,
    /// ファイルの終わり
    Eof,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    line: usize,
    col: usize,
}

fn is_op_char(c: char) -> bool {
    matches!(c, '+' | '-' | '*' | '/' | '(' | ')' | '<' | '>' | '^')
}

fn tokenize(src: &str) -> Result<Vec<Token>, ParseError> {
    let mut tokens = Vec::new();
    let (mut line, mut col) = (1, 1);
    let mut chars = src.chars().peekable();

    while let Some(&c) = chars.peek() {
        let (start_line, start_col) = (line, col);
        if c == '\n' {
            chars.next();
            line += 1;
            col = 1;
        } else if c.is_whitespace() {
            chars.next();
            col += 1;
        } else if c == ';' || c == '=' || c == ',' {
            chars.next();
            col += 1;
            let kind = match c {
                ';' => TokenKind::Semi,
                ',' => TokenKind::Comma,
                _ => TokenKind::Eq,
            };
            tokens.push(Token { kind, line: start_line, col: start_col });
        } else if c == '/' && chars.clone().nth(1) == Some('*') {
            // コメント /* ... */（複数行も可。入れ子にはできない）
            chars.next();
            chars.next();
            col += 2;
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    col += 2;
                    closed = true;
                    break;
                }
                if c == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
            }
            if !closed {
                return Err(ParseError {
                    line: start_line,
                    col: start_col,
                    message: "コメントの /* に対応する */ がありません".into(),
                });
            }
        } else if c == '.' && chars.clone().nth(1) == Some('.') {
            chars.next();
            chars.next();
            col += 2;
            tokens.push(Token { kind: TokenKind::DotDot, line: start_line, col: start_col });
        } else if c == '|' {
            chars.next();
            col += 1;
            if chars.peek() != Some(&'|') {
                return Err(ParseError {
                    line: start_line,
                    col: start_col,
                    message: "| は || の形で使ってください（文字列をつなぐ演算子）".into(),
                });
            }
            chars.next();
            col += 1;
            tokens.push(Token { kind: TokenKind::Concat, line: start_line, col: start_col });
        } else if is_op_char(c) {
            chars.next();
            col += 1;
            let kind = if c == '+' && chars.peek() == Some(&'+') {
                chars.next();
                col += 1;
                TokenKind::PlusPlus
            } else if matches!(c, '+' | '^' | '<' | '>') && chars.peek() == Some(&'=') {
                chars.next();
                col += 1;
                match c {
                    '+' => TokenKind::PlusEq,
                    '^' => TokenKind::Ne,
                    '<' => TokenKind::Le,
                    _ => TokenKind::Ge,
                }
            } else {
                match c {
                    '<' => TokenKind::Lt,
                    '>' => TokenKind::Gt,
                    '^' => {
                        return Err(ParseError {
                            line: start_line,
                            col: start_col,
                            message: "^ は ^= の形で使ってください（否定は not）".into(),
                        })
                    }
                    _ => TokenKind::Op(c),
                }
            };
            tokens.push(Token { kind, line: start_line, col: start_col });
        } else if c == '\'' || c == '"' {
            // 引用符で囲まれた文字列。同じ引用符を2つ重ねると引用符そのもの（SAS と同じ）
            let quote = c;
            chars.next();
            col += 1;
            let mut text = String::new();
            loop {
                match chars.next() {
                    None => {
                        return Err(ParseError {
                            line: start_line,
                            col: start_col,
                            message: format!("文字列の終わりの {quote} がありません"),
                        })
                    }
                    Some(ch) if ch == quote => {
                        col += 1;
                        if chars.peek() == Some(&quote) {
                            chars.next();
                            col += 1;
                            text.push(quote);
                        } else {
                            break;
                        }
                    }
                    Some('\n') => {
                        line += 1;
                        col = 1;
                        text.push('\n');
                    }
                    Some(ch) => {
                        col += 1;
                        text.push(ch);
                    }
                }
            }
            // 閉じ引用符の直後に dt / DT があれば日時の定数、d / D があれば日付の定数（リファレンス 9章）。
            // その後に単語が続く場合は対象外
            let boundary = |c: Option<&char>| c.is_none_or(|&c| c.is_whitespace() || c == ';' || c == '=' || is_op_char(c) || c == ',');
            let mut ahead = chars.clone();
            let is_datetime = matches!(ahead.next(), Some('d' | 'D')) && matches!(ahead.next(), Some('t' | 'T')) && boundary(ahead.peek());
            if is_datetime {
                chars.next();
                chars.next();
                col += 2;
                let micros = date::parse_datetime(&text).ok_or_else(|| ParseError {
                    line: start_line,
                    col: start_col,
                    message: format!(
                        "日時の定数「'{text}'dt」が正しくありません（'YYYY-MM-DD HH:MM:SS'dt の形で、存在する日時を書きます。例: '2026-01-01 10:00:00'dt）"
                    ),
                })?;
                tokens.push(Token { kind: TokenKind::DateTime(micros), line: start_line, col: start_col });
                continue;
            }
            let mut ahead = chars.clone();
            let is_date = matches!(ahead.next(), Some('d' | 'D')) && boundary(ahead.peek());
            if is_date {
                chars.next();
                col += 1;
                let days = date::parse_ymd(&text).ok_or_else(|| ParseError {
                    line: start_line,
                    col: start_col,
                    message: format!(
                        "日付の定数「'{text}'d」が正しくありません（'YYYY-MM-DD'd の形で、存在する日付を書きます。例: '2026-01-01'd）"
                    ),
                })?;
                tokens.push(Token { kind: TokenKind::Date(days), line: start_line, col: start_col });
                continue;
            }
            tokens.push(Token {
                kind: TokenKind::Str(text),
                line: start_line,
                col: start_col,
            });
        } else {
            // 空白・; ・= 以外が続く限り1つの単語とする（日本語の列名もそのまま扱える）
            let mut word = String::new();
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() || c == ';' || c == '=' || c == ',' || c == '\'' || c == '"' || is_op_char(c) {
                    break;
                }
                // .. は範囲の記号（1..3 の . は数値の一部ではない）
                if c == '.' && chars.clone().nth(1) == Some('.') {
                    break;
                }
                word.push(c);
                chars.next();
                col += 1;
            }
            tokens.push(Token {
                kind: TokenKind::Word(word),
                line: start_line,
                col: start_col,
            });
        }
    }
    tokens.push(Token { kind: TokenKind::Eof, line, col });
    Ok(tokens)
}

// ---------------------------------------------------------------------------
// 構文解析（トークンの並び → 構文木）
// ---------------------------------------------------------------------------

/// スクリプトの文字列を構文木に変換する
pub fn parse(src: &str) -> Result<Program, ParseError> {
    let mut steps = parse_script(src)?.steps;
    if steps.len() > 1 {
        let line = steps[1].stream.line;
        return Err(ParseError { line, col: 1, message: "ここでは、STREAM が1つだけのスクリプトを使います".into() });
    }
    Ok(steps.remove(0))
}

/// スクリプト全体（STREAM ... RUN; を1つ以上並べたもの。spec §3.1）を読む。
/// LIB は書いた所より下のステップで効くので、ステップごとに、そこまでの LIB を持たせる
pub fn parse_script(src: &str) -> Result<Script, ParseError> {
    // Windows のツールが UTF-8 ファイルの先頭に付ける BOM を取り除く
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    let mut p = Parser { tokens: tokenize(src)?, pos: 0, root: None, in_csv_file: false, vds: false, depth: 0, else_ifs: 0, ops: 0, live: None, update_stmt: None, append_target: None, row_outputs: Vec::new(), group_outputs: 0, in_output: false, suspects: Vec::new(), binds: Vec::new(), stream_single: None };
    parse_steps(&mut p).map_err(|e| p.explain(e))
}

/// スクリプトの BIND の宣言だけを、全部拾う（書いた順）。ステップの中身は見ないので、ほかの文が書きかけでも読める。
/// BIND の文に誤りがあればエラー（エディタが、書いたバインド変数をすぐに作るのに使う）
pub fn bind_decls(src: &str) -> Result<Vec<BindDecl>, ParseError> {
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    let mut p = Parser { tokens: tokenize(src)?, pos: 0, root: None, in_csv_file: false, vds: false, depth: 0, else_ifs: 0, ops: 0, live: None, update_stmt: None, append_target: None, row_outputs: Vec::new(), group_outputs: 0, in_output: false, suspects: Vec::new(), binds: Vec::new(), stream_single: None };
    let mut start = true; // 文の頭か
    while p.peek().kind != TokenKind::Eof {
        // 「bind = 1;」は、bind という名前の変数への代入
        if start && p.is_keyword("BIND") && p.peek_at(1).kind != TokenKind::Eq {
            let decls = p.parse_bind_decls()?;
            p.binds.extend(decls);
        } else {
            start = p.next().kind == TokenKind::Semi;
        }
    }
    Ok(p.binds)
}

/// ROOT のフォルダを基準にした、LIB のフォルダ。絶対パスと S3 の場所は、そのまま
pub(crate) fn under_root(root: Option<&str>, path: &str) -> String {
    let fixed = path.contains("://") || path.starts_with('/') || path.starts_with('\\') || std::path::Path::new(path).is_absolute();
    match root {
        Some(root) if !fixed => format!("{}/{path}", root.trim_end_matches(['/', '\\'])),
        _ => path.to_string(),
    }
}

/// 文の名前の短い形（短い形, 元の名前）。どちらで書いても同じ文（統計・エラーには、元の名前で出す）。
/// 短い形と同じ名前の変数・列は、今までどおり使える（文の頭で、後ろの形を見て見分ける。`outp = 1;` は代入）
pub const SHORT_KEYWORDS: &[(&str, &str)] = &[
    ("STRM", "STREAM"),
    ("OUTP", "OUTPUT"),
    ("LKUP", "LOOKUP"),
    ("FORE", "FOREACH"),
    ("APND", "APPEND"),
    ("UPDT", "UPDATE"),
    ("DELT", "DELETE"),
    ("ERAS", "ERASE"),
    ("RECL", "RECALL"),
    ("MDFY", "MODIFY"),
    ("GPBY", "GROUPBY"),
];

/// 語 word が、キーワード kw か（大文字小文字は区別しない。短い形でもよい）
pub fn same_keyword(word: &str, kw: &str) -> bool {
    word.eq_ignore_ascii_case(kw) || SHORT_KEYWORDS.iter().any(|(short, full)| full.eq_ignore_ascii_case(kw) && word.eq_ignore_ascii_case(short))
}

/// ステップを閉じた所で分かること（LIVE; の確かめに使う）
struct StepClose {
    /// ステップを閉じた文の終わり（エラーの場所）
    at: Token,
    /// 読んでいるデータセットを直す文（UPDATE・DELETE）があれば、その場所
    update_stmt: Option<Token>,
    has_output: bool,
}

/// LIVE; で閉じたステップで書けることを確かめる（spec §3.10）。
/// LIVE; で閉じるステップは、スクリプトの最後に 1 つだけ書く（動き続けるので、後ろには何も書けない）。
/// 読むデータセットは、データセット型のバインド変数（STREAM @名前）か、前方一致（STREAM ライブラリ.名前の頭:）で書く
fn check_live_steps(p: &Parser, steps: &[Program], closes: &[StepClose]) -> Result<(), ParseError> {
    let Some(first) = steps.iter().position(|s| s.stream.live.is_some()) else { return Ok(()) };
    if let Some((step, close)) = steps.iter().zip(closes).nth(first + 1) {
        let fe = &step.stream;
        return Err(p.error_at(
            &close.at,
            format!(
                "{}行目の LIVE; の後ろには、ステップを書けません（LIVE; のステップは動き続けるので、スクリプトの最後に 1 つだけ書きます。{}行目の {} {} は、LIVE; のステップより前に書きます）",
                steps[first].stream.live.as_ref().map_or(0, |l| l.line),
                fe.line,
                if fe.append { "APPEND" } else { "STREAM" },
                fe.dataset
            ),
        ));
    }
    let (fe, close) = (&steps[first].stream, &closes[first]);
    if let Some(t) = &close.update_stmt {
        return Err(p.error_at(t, "LIVE; のステップでは、読んでいるデータセットを直せません（UPDATE・DELETE は、RUN; で閉じるステップに書きます）"));
    }
    if !close.has_output {
        return Err(p.error_at(
            &close.at,
            "LIVE; のステップには、OUTPUT を書きます（新しく置かれたデータセットを読むたびに書き出します。例: GROUPBY 結果.顧客別 key=顧客ID sum=数量;）",
        ));
    }
    let waits = |d: &DatasetItem| matches!(d, DatasetItem::Prefix { .. }) || matches!(d, DatasetItem::Name(n) if bind_dataset(n).is_some());
    if !fe.datasets.iter().any(waits) {
        return Err(p.error_at(
            &close.at,
            format!(
                "LIVE; で読むデータセットは、名前の頭（例: STREAM 売上.明細_:; … LIVE;）か、データセット型のバインド変数（例: STREAM 売上.@対象; … LIVE;）で書きます（{}行目は STREAM {}）。名前の合うデータセットが置かれるたびに読みます",
                fe.line, fe.dataset
            ),
        ));
    }
    Ok(())
}

fn parse_steps(p: &mut Parser) -> Result<Script, ParseError> {
    let mut libnames = Vec::new();
    let mut steps = Vec::new();
    let mut closes: Vec<StepClose> = Vec::new();
    // ROOT 'フォルダ'; は、スクリプトのいちばん最初に1つだけ書ける（LIB の相対パスの基準）
    let root = if p.is_keyword("ROOT") { Some(p.parse_root()?) } else { None };
    p.root = root.clone();
    loop {
        loop {
            if p.is_library() {
                let mut lib = p.parse_libname()?;
                if lib.odbc.is_none() {
                    lib.path = under_root(root.as_deref(), &lib.path);
                }
                libnames.push(lib);
            } else if p.is_keyword("ROOT") {
                let why = if root.is_some() { "ROOT は、1つだけ書けます" } else { "ROOT は、スクリプトのいちばん最初に書きます（LIB・BIND・STREAM より前）" };
                return Err(p.error_at(p.peek(), why));
            } else if p.is_keyword("BIND") {
                let decls = p.parse_bind_decls()?;
                p.binds.extend(decls);
            } else {
                break;
            }
        }
        if p.is_keyword("FOREACH") {
            return Err(p.error_at(
                p.peek(),
                "一番外側は STREAM で書きます（例: STREAM 売上.明細; 文... RUN;）。FOREACH は STREAM の中で使います",
            ));
        }
        // OUTPUT の有無はステップごとに確かめる
        p.row_outputs.clear();
        p.group_outputs = 0;
        p.update_stmt = None;
        let stream = p.parse_stream()?;
        let live = stream.live.as_ref().map(|l| l.line);
        // LIVE; の確かめに使う、このステップのこと（ステップを閉じた所・バインド変数を変える文・OUTPUT があるか）
        // エラーの場所は、ステップを閉じた文（RUN・LIVE）の頭
        let closed = (0..p.pos).rev().map(|i| &p.tokens[i]).find(|t| matches!(&t.kind, TokenKind::Word(w) if w.eq_ignore_ascii_case("LIVE") || w.eq_ignore_ascii_case("RUN")));
        closes.push(StepClose { at: closed.unwrap_or(&p.tokens[p.pos - 1]).clone(), update_stmt: p.update_stmt.clone(), has_output: p.group_outputs > 0 || !p.row_outputs.is_empty() });
        steps.push(Program { libnames: libnames.clone(), binds: p.binds.clone(), stream });
        let t = p.peek();
        if t.kind == TokenKind::Eof {
            check_live_steps(p, &steps, &closes)?;
            return Ok(Script { steps });
        }
        let next_step = p.is_keyword("STREAM") || p.is_append_step() || p.is_library() || p.is_keyword("BIND") || p.is_keyword("ROOT");
        match live {
            _ if next_step => {}
            _ => {
                let close = if live.is_some() { "LIVE;" } else { "RUN;" };
                return Err(p.error_at(t, format!("{close} の後に余分な記述があります（{}）", describe(t))));
            }
        }
    }
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    /// ROOT のフォルダ（OUTPUT CSV 'ファイル' の相対パスの基準）
    root: Option<String>,
    /// OUTPUT CSV 'ファイル' のオプションを読んでいる（delimiter=';' のように、値に文字列を書ける）
    in_csv_file: bool,
    /// .vds ファイルを読んでいる（OUTPUT; だけを許す）
    vds: bool,
    /// 今の入れ子の深さ（括弧・関数・NOT・-・THEN/ELSE の中・ブロック。ELSE IF の連なりは数えない）
    depth: usize,
    /// 今の ELSE IF の連なりの長さ
    else_ifs: usize,
    /// 今の文の中の演算子の数
    ops: usize,
    /// STREAM を LIVE; で閉じたとき、その LIVE 文と、LIVE の位置（parse_body が入れる）
    live: Option<(Live, Token)>,
    /// 読んだ行ごとの OUTPUT 文（LIVE; で閉じたとき、OUTPUT が1つも無いかを確かめる）
    row_outputs: Vec<Token>,
    /// 読んだ GROUPBY 文の数
    group_outputs: usize,
    /// OUTPUT のオプションを読んでいる（keep=( ) の -> が、変数 -> 列名 の意味になる）
    in_output: bool,
    /// ; を忘れて次の文まで読んだかもしれない所（ほかの誤りが出たときに、その理由として知らせる）
    suspects: Vec<Suspect>,
    /// ここまでに宣言したバインド変数
    binds: Vec<BindDecl>,
    /// このステップの、読んでいるデータセットを直す文（UPDATE・DELETE）の場所（LIVE; のステップには書けない）
    update_stmt: Option<Token>,
    /// 今の STREAM が読むデータセット（名前が1つのときだけ。UPDATE 文が更新する先）
    stream_single: Option<String>,
    /// APPEND データセット; で始めたステップを読んでいるとき、その足す先（INSERT; の出力先）
    append_target: Option<String>,
}

/// ; を忘れたかもしれない所
struct Suspect {
    /// 新しい文の始まりに見えるトークンの番号
    at: usize,
    /// RUN; / LIVE; / END;（飲み込むと、ずっと後で「閉じていない」誤りになる）
    closer: bool,
}

/// 入れ子の深さの上限（深すぎるとプログラムが落ちるのを防ぐ。実用ではせいぜい十数段）
pub const MAX_NEST: usize = 100;
/// ELSE IF の連なり・1つの文の演算子の数の上限（入れ子ではないが、組み立てと計算で木が深くなるため）
pub const MAX_CHAIN: usize = 10_000;

/// 名前をいくつでも並べられるオプションか（2つ以上なら ( ) で囲む）
fn is_list_option(name: &str) -> bool {
    matches!(name, "key" | "keep" | "drop" | "sortkey") || AggFunc::from_name(name).is_some()
}

/// 文のオプションの名前か（行の頭の「名前 =」が、オプションか、次の代入文かを見分けるため）
fn is_option(name: &str) -> bool {
    use crate::language::{AGGREGATES, OPTIONS};
    OPTIONS.iter().chain(AGGREGATES).any(|o| name.eq_ignore_ascii_case(o))
}

impl Parser {
    /// 入れ子に入る（上限を超えたらエラー）
    fn enter(&mut self) -> Result<(), ParseError> {
        self.depth += 1;
        if self.depth > MAX_NEST {
            return Err(self.error_at(self.peek(), format!("入れ子が深すぎます（括弧・関数・IF・DO・FOREACH の入れ子は {MAX_NEST} 段まで）")));
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.depth -= 1;
    }

    /// 演算子を1つ数える（1つの文で上限を超えたらエラー）
    fn count_op(&mut self) -> Result<(), ParseError> {
        self.ops += 1;
        if self.ops > MAX_CHAIN {
            return Err(self.error_at(self.peek(), format!("式が長すぎます（1つの文の演算子は {MAX_CHAIN} 個まで）")));
        }
        Ok(())
    }

    fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn peek_at(&self, offset: usize) -> &Token {
        let i = (self.pos + offset).min(self.tokens.len() - 1);
        &self.tokens[i]
    }

    fn next(&mut self) -> Token {
        let t = self.tokens[self.pos].clone();
        if t.kind != TokenKind::Eof {
            self.pos += 1;
        }
        t
    }

    fn error_at(&self, t: &Token, message: impl Into<String>) -> ParseError {
        ParseError { line: t.line, col: t.col, message: message.into() }
    }

    /// 次のトークンが指定のキーワード（大文字小文字は区別しない）か
    fn is_keyword(&self, kw: &str) -> bool {
        matches!(&self.peek().kind, TokenKind::Word(w) if same_keyword(w, kw))
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), ParseError> {
        if self.is_keyword(kw) {
            self.next();
            Ok(())
        } else {
            Err(self.error_at(self.peek(), format!("{kw} が必要です（{}）", describe(self.peek()))))
        }
    }

    fn expect_semi(&mut self) -> Result<(), ParseError> {
        if self.peek().kind == TokenKind::Semi {
            self.next();
            Ok(())
        } else if self.pos > 0 && self.peek().line > self.tokens[self.pos - 1].line {
            // 次の行まで来ているので、直すのは前の行
            Err(self.missing_semi(self.pos))
        } else {
            Err(self.error_at(self.peek(), format!("; が必要です（{}）", describe(self.peek()))))
        }
    }

    /// 番号 at のトークンの前に ; が無い、という誤り。直す所（前の行の最後の語）を指す
    fn missing_semi(&self, at: usize) -> ParseError {
        let next = &self.tokens[at];
        let seen = if matches!(next.kind, TokenKind::Word(_)) { format!("（この後に{}）", describe(next)) } else { String::new() };
        self.error_at(&self.tokens[at - 1], format!("この行の終わりに ; がありません{seen}"))
    }

    /// 文（今のトークンがその始まり）の ; を忘れて、次の文まで続いていないかを見る。
    /// オプションの値は行をまたいで書けるので、; が無いと、次の行の文も列の名前などとして読めてしまう。
    /// - 次の文だと言い切れるものは、すぐに誤りにする（黙って列の名前として読まないように）
    /// - 列の名前とも読めるもの（END など）は控えておき、ほかの誤りが出たときの理由にする（explain）
    fn check_semi(&mut self) -> Result<(), ParseError> {
        let mut depth = 0;
        for i in self.pos + 1..self.tokens.len() {
            let t = &self.tokens[i];
            match &t.kind {
                TokenKind::Semi | TokenKind::Eof => break,
                TokenKind::Op('(') => depth += 1,
                TokenKind::Op(')') => depth -= 1,
                // ( ) の外で、行の頭にある語
                TokenKind::Word(w) if depth == 0 && t.line > self.tokens[i - 1].line => {
                    let next = &self.tokens[i + 1].kind; // 最後は Eof なので、必ずある
                    let is = |list: &[&str]| list.iter().any(|k| same_keyword(w, k));
                    let name_next = matches!(next, TokenKind::Word(_)) && self.tokens.get(i + 2).is_some_and(|t| t.kind != TokenKind::Eq);
                    let option_next = matches!(next, TokenKind::Word(n) if is_option(n))
                        && self.tokens.get(i + 2).is_some_and(|t| t.kind == TokenKind::Eq);
                    let certain = (is(&["LOOKUP", "FOREACH", "OUTPUT", "APPEND", "MODIFY", "STREAM", "GROUPBY"]) && name_next)
                        || (is(&["RECALL"]) && option_next)
                        || (is(&["OUTPUT"]) && *next == TokenKind::Semi)
                        || (is(&["OUTPUT"]) && option_next && matches!(next, TokenKind::Word(n) if n.eq_ignore_ascii_case("keep") || n.eq_ignore_ascii_case("drop")));
                    if certain {
                        return Err(self.missing_semi(i));
                    }
                    let closer = is(&["RUN", "END", "LIVE"]) && (*next == TokenKind::Semi || option_next || matches!(next, TokenKind::Word(n) if n.eq_ignore_ascii_case("interval")));
                    let other = (is(&["IF"]) && *next != TokenKind::Eq) || (*next == TokenKind::Eq && !is_option(w)) || matches!(next, TokenKind::PlusPlus | TokenKind::PlusEq);
                    if closer || other {
                        self.suspects.push(Suspect { at: i, closer });
                        break;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// 誤りの元が ; の書き忘れらしければ、そう言い換える
    fn explain(&self, e: ParseError) -> ParseError {
        let place = |i: usize| (self.tokens[i].line, self.tokens[i].col);
        let found = self.suspects.iter().rev().find(|s| {
            // その文（次の ; まで）の中で出た誤りか、閉じる RUN; などを飲み込んだために閉じていない誤り
            let end = (s.at..self.tokens.len()).find(|&i| matches!(self.tokens[i].kind, TokenKind::Semi | TokenKind::Eof)).unwrap_or(s.at);
            (place(s.at)..=place(end)).contains(&(e.line, e.col)) || (s.closer && (e.line, e.col) > place(end) && e.message.contains("閉じ"))
        });
        found.map_or(e, |s| self.missing_semi(s.at))
    }

    fn expect_name(&mut self, what: &str) -> Result<String, ParseError> {
        let t = self.next();
        match t.kind {
            TokenKind::Word(w) => Ok(w),
            _ => Err(self.error_at(&t, format!("{what}が必要です（{}）", describe(&t)))),
        }
    }

    /// 宣言したバインド変数（大文字小文字は区別しない）
    fn bind_decl(&self, name: &str) -> Option<&BindDecl> {
        self.binds.iter().find(|b| crate::names::same(&b.name, name))
    }

    /// bind.名前 に書く文: 宣言したバインド変数かを確かめ、バインド変数を変える文の場所を覚える（LIVE; の確かめ用）
    fn bind_target(&mut self, dataset: &str, at: &Token) -> Result<bool, ParseError> {
        let Some(member) = bind_member(dataset) else { return Ok(false) };
        if self.vds {
            return Err(self.error_at(at, "DATASET の本体では、バインド変数の値を変えられません"));
        }
        if self.bind_decl(member).is_none() {
            return Err(self.error_at(at, format!("バインド変数「{member}」は宣言されていません（ステップより上に BIND 型 {member}; と書きます。型は {BIND_TYPES}）")));
        }
        Ok(true)
    }

    /// 式の中の @名前。バインド変数はどれも値の並びで、in ( ) の中では全部の値、ほかの所では1番目の値になる（replace_binds_expr）
    fn bind_ref(&self, t: &Token, word: &str) -> Result<Expr, ParseError> {
        let name = &word[1..];
        let Some(decl) = self.bind_decl(name) else {
            return Err(self.error_at(
                t,
                format!("バインド変数「{word}」は宣言されていません（ステップより上に BIND 型 {name} = 初期値; と書きます。型は {BIND_TYPES}）"),
            ));
        };
        if decl.dataset {
            return Err(self.error_at(
                t,
                format!("バインド変数「{word}」はデータセット型なので、式の中では使えません（STREAM {word}; ／ LOOKUP {word} …; ／ OUTPUT {word}; のように、データセット名の所に書きます）"),
            ));
        }
        Ok(Expr::Bind(decl.name.clone()))
    }

    /// 定数（数値・文字列・日付・日時）。t は読んだばかりのトークン。定数でなければ None
    fn literal(&mut self, t: &Token) -> Result<Option<Expr>, ParseError> {
        Ok(Some(match &t.kind {
            TokenKind::Str(s) => Expr::Str(s.clone()),
            TokenKind::Date(d) => Expr::Date(*d),
            TokenKind::DateTime(t) => Expr::DateTime(*t),
            TokenKind::Word(w) if w.starts_with(|c: char| c.is_ascii_digit()) => self.number(t, w)?,
            TokenKind::Op('-') => {
                let n = self.next();
                match &n.kind {
                    TokenKind::Word(w) if w.starts_with(|c: char| c.is_ascii_digit()) => match self.number(&n, w)? {
                        Expr::Int(i) => Expr::Int(-i),
                        Expr::Float(f) => Expr::Float(-f),
                        other => other,
                    },
                    _ => return Err(self.error_at(&n, format!("- の後には数値を書きます（{}）", describe(&n)))),
                }
            }
            _ => return Ok(None),
        }))
    }

    /// バインド変数の宣言（ステップの外）: BIND 型 名前 [= 初期値] [型 名前 [= 初期値] …];
    /// 型は str・int・float・bool・date・datetime・ds（データセット）。初期値は、定数 1 つか ( ) で並べたもの。省けば、値が 1 つも無い
    fn parse_bind_decls(&mut self) -> Result<Vec<BindDecl>, ParseError> {
        self.check_semi()?;
        let line = self.next().line; // BIND
        let mut out: Vec<BindDecl> = Vec::new();
        loop {
            let decl = self.parse_bind_decl(line, &out)?;
            out.push(decl);
            if self.peek().kind == TokenKind::Semi {
                self.next();
                return Ok(out);
            }
        }
    }

    /// 宣言 1 つ（型 名前 [= 初期値]）。before は、同じ BIND 文の、ここまでの宣言
    fn parse_bind_decl(&mut self, line: usize, before: &[BindDecl]) -> Result<BindDecl, ParseError> {
        const USAGE: &str = "例: BIND str 区分 = '月次'; ／ BIND str 店舗 = ('東京' '大阪'); ／ BIND date 締め日; ／ BIND ds 対象 = 明細;";
        let type_token = self.next();
        let (ty, dataset) = match &type_token.kind {
            TokenKind::Word(w) => match w.to_ascii_lowercase().as_str() {
                "str" => (CsvType::Str, false),
                "int" => (CsvType::Int, false),
                "float" => (CsvType::Float, false),
                "bool" => (CsvType::Bool, false),
                "date" => (CsvType::Date, false),
                "datetime" => (CsvType::DateTime, false),
                "ds" => (CsvType::Str, true),
                _ if self.peek().kind == TokenKind::Eq || self.peek().kind == TokenKind::Semi => {
                    return Err(self.error_at(&type_token, format!("BIND の後には、型と名前を書きます（BIND 型 {w} …;。型は {BIND_TYPES}。{USAGE}）")));
                }
                _ => return Err(self.error_at(&type_token, format!("「{w}」は、バインド変数の型ではありません（型は {BIND_TYPES}。{USAGE}）"))),
            },
            _ => return Err(self.error_at(&type_token, format!("BIND の後には、型と名前を書きます（{}。型は {BIND_TYPES}。{USAGE}）", describe(&type_token)))),
        };
        let type_name = if dataset { "データセット型" } else { ty.label() };
        let name_token = self.peek().clone();
        let name = self.expect_name("バインド変数の名前")?;
        if name.starts_with('@') {
            return Err(self.error_at(&name_token, format!("宣言では、名前に @ を付けずに書きます（{USAGE}）")));
        }
        if name.contains(['.', '[', ']', ':', '@']) {
            return Err(self.error_at(&name_token, format!("バインド変数の名前「{name}」に . : @ [ ] は使えません（{USAGE}）")));
        }
        if let Some(old) = self.bind_decl(&name).or_else(|| before.iter().find(|b| crate::names::same(&b.name, &name))) {
            return Err(self.error_at(&name_token, format!("バインド変数「{name}」は {}行目で宣言済みです（宣言は、1 つの変数に 1 回だけです）", old.line)));
        }
        // 初期値は、省ける（値が 1 つも無い変数になる）
        if self.peek().kind != TokenKind::Eq {
            return Ok(BindDecl { name, ty, dataset, init: Vec::new(), line });
        }
        let eq = self.next();
        let not_const = |p: &Parser, t: &Token| p.error_at(t, format!("バインド変数の初期値には、定数（数値・文字列・日付・日時・true / false）かデータセット名を書きます（{}。{USAGE}）", describe(t)));
        let mut init = Vec::new();
        if self.peek().kind == TokenKind::Op('(') {
            self.next();
            loop {
                let t = self.next();
                match t.kind {
                    TokenKind::Op(')') => break,
                    TokenKind::Comma if !init.is_empty() => continue,
                    TokenKind::Eof | TokenKind::Semi => return Err(self.error_at(&t, format!("初期値の ( に対応する ) がありません（{USAGE}）"))),
                    _ => match self.bind_init(&t, ty == CsvType::Bool)? {
                        Some(v) => init.push((v, t)),
                        None => return Err(not_const(self, &t)),
                    },
                }
            }
            if init.is_empty() {
                return Err(self.error_at(&eq, format!("初期値の ( ) の中に、値を1つ以上書きます（初期値が無ければ、= から後ろを書きません。{USAGE}）")));
            }
        } else {
            let t = self.next();
            match self.bind_init(&t, ty == CsvType::Bool)? {
                Some(v) => init.push((v, t)),
                None => return Err(not_const(self, &t)),
            }
        }
        // 初期値は、宣言した型の値（整数は、実数の変数に書ける）。データセット型は、データセット名
        // （そのまま書けない名前（空白を含むなど）は、引用符で囲む。STREAM ライブラリ名.'名前' と同じ）
        let mut values = Vec::with_capacity(init.len());
        for (v, t) in init {
            let ok = match (&v, dataset, ty) {
                (Expr::Var(_), true, _) => true,
                (Expr::Str(s), true, _) => {
                    check_bind_dataset(s).map_err(|m| self.error_at(&t, m))?;
                    true
                }
                (_, true, _) | (Expr::Var(_), false, _) => false,
                (Expr::Str(_), _, CsvType::Str) | (Expr::Int(_), _, CsvType::Int | CsvType::Float) | (Expr::Float(_), _, CsvType::Float) => true,
                (Expr::Date(_), _, CsvType::Date) | (Expr::DateTime(_), _, CsvType::DateTime) | (Expr::Binary(..), _, CsvType::Bool) => true,
                _ => false,
            };
            if !ok {
                let what = if dataset { "データセット名を書きます（例: 明細。空白を含む名前は、'売上 明細' のように引用符で囲みます）".to_string() } else { format!("{type_name}の定数を書きます") };
                return Err(self.error_at(&t, format!("バインド変数「{name}」は{type_name}なので、初期値 {} は書けません（{what}）", match &t.kind {
                    TokenKind::Str(s) => format!("'{s}'"),
                    TokenKind::Word(w) => w.clone(),
                    _ => describe(&t).trim_end_matches("があります").to_string(),
                })));
            }
            values.push(match (ty, v) {
                (CsvType::Float, Expr::Int(i)) => Expr::Float(i as f64),
                (_, Expr::Var(n)) => Expr::Str(n),
                (_, v) => v,
            });
        }
        Ok(BindDecl { name, ty, dataset, init: values, line })
    }

    /// 宣言の初期値1つ。t は読んだばかりのトークン。定数か、データセット名（Expr::Var で返す）。どちらでもなければ None
    /// bool: 真偽値の変数（true / false を、定数として読む。真偽値の定数は無いので、1 = 1 ／ 1 = 0 の形で持つ）
    fn bind_init(&mut self, t: &Token, bool: bool) -> Result<Option<Expr>, ParseError> {
        if let Some(v) = self.literal(t)? {
            return Ok(Some(v));
        }
        let TokenKind::Word(w) = &t.kind else { return Ok(None) };
        if bool && (w.eq_ignore_ascii_case("true") || w.eq_ignore_ascii_case("false")) {
            return Ok(Some(Expr::Binary(BinOp::Eq, Box::new(Expr::Int(1)), Box::new(Expr::Int(i64::from(w.eq_ignore_ascii_case("true")))))));
        }
        // ライブラリ名.'引用符で書いた名前'
        let name = match (w.strip_suffix('.'), &self.peek().kind) {
            (Some(lib), TokenKind::Str(member)) if !lib.is_empty() => {
                let name = format!("{lib}.{member}");
                self.next();
                name
            }
            _ => w.clone(),
        };
        if name.starts_with('@') {
            return Err(self.error_at(t, format!("初期値にバインド変数（{name}）は書けません")));
        }
        check_bind_dataset(&name).map_err(|m| self.error_at(t, m))?;
        Ok(Some(Expr::Var(name)))
    }

    /// データセット名の所に書いた @名前。STREAM は全部の値（並べた順に読む）、ほかの所は1番目の値になる（replace_binds）
    fn bind_dataset_ref(&self, t: &Token, word: &str) -> Result<String, ParseError> {
        let (lib, name) = bind_dataset(word).unwrap_or_default();
        if name.contains(['.', ':', '@', '*', '?']) || name.is_empty() {
            return Err(self.error_at(t, format!("「{word}」: データセット名の所のバインド変数は、@名前（work のデータセット）か、ライブラリ名.@名前 と書きます")));
        }
        let Some(decl) = self.bind_decl(name) else {
            return Err(self.error_at(
                t,
                format!("バインド変数「@{name}」は宣言されていません（ステップより上に BIND ds {name} = データセット名; と書きます）"),
            ));
        };
        if !decl.dataset {
            return Err(self.error_at(
                t,
                format!("バインド変数「@{name}」は{}なので、データセット名の所には書けません（データセット型は BIND ds {name} = データセット名; と宣言します）", decl.ty.label()),
            ));
        }
        Ok(qualify(lib, format!("@{}", decl.name)))
    }

    /// ROOT 'フォルダ';
    fn parse_root(&mut self) -> Result<String, ParseError> {
        self.next(); // ROOT
        let t = self.next();
        let root = match &t.kind {
            TokenKind::Str(s) if s.contains("://") => return Err(self.error_at(&t, "ROOT には、この PC のフォルダを書きます（S3 の場所は LIB に書きます）")),
            TokenKind::Str(s) if s.trim().is_empty() => return Err(self.error_at(&t, "ROOT のフォルダが空です")),
            TokenKind::Str(s) => s.clone(),
            _ => return Err(self.error_at(&t, format!("ROOT の後には、フォルダ（'...'）が必要です（{}）", describe(&t)))),
        };
        self.expect_semi()?;
        Ok(root)
    }

    /// LIB ライブラリ名 'フォルダ名';
    /// 次が LIB の文か（LIB ／ LIB_W ／ CSV ／ ODBC ／ ODBC_W。ステップの外で見る）
    fn is_library(&self) -> bool {
        ["LIB", "LIB_W", "CSV", "CSV_W", "ODBC", "ODBC_W", "HIVE", "HIVE_W", "EXCEL"].iter().any(|k| self.is_keyword(k))
    }

    /// CSV 名前 'フォルダ' [delimiter=… header=no start=n quote=… null=…];
    /// フォルダの CSV（名前.csv）を、データセットとして読むライブラリ。全部の列を文字列として読む（リファレンス 14章）
    ///
    /// CSV_W 名前 'フォルダ' [encoding=… delimiter=… header=no quote=… null=…];
    /// 書ける CSV のライブラリ。値は、文字にしたものをそのまま書く。読むときは、どの列も文字列（parser=text に固定）
    fn parse_libcsv(&mut self, name: String, path: String, access: Access) -> Result<Libname, ParseError> {
        if path.to_ascii_lowercase().starts_with("s3://") {
            return Err(self.error_at(&self.tokens[self.pos - 1], "CSV の場所には、フォルダを書きます（S3 の CSV は読めません）"));
        }
        let writes = access != Access::Read;
        let stmt = match access {
            Access::Read => "CSV",
            Access::Write => "CSV_W",
        };
        let help = if writes { CSV_OUT_OPTIONS_HELP } else { CSV_OPTIONS_HELP };
        // 何も書かなければ、どの列も文字列で読む（parser=text。読むだけの CSV も、CSV_W と同じ。利用者の決め 2026-12-27）。
        // 型を推測するのは parser=auto、行を丸ごと読むのは parser=self
        let mut def = CsvDef::text();
        let mut encoding = None;
        let mut seen: Vec<String> = Vec::new();
        while let TokenKind::Word(w) = &self.peek().kind {
            let t = self.peek().clone();
            let w = w.to_ascii_lowercase();
            self.next();
            if self.peek().kind != TokenKind::Eq {
                return Err(self.error_at(&t, format!("{stmt} の文に「{w}」は書けません（書けるのは、{help}）")));
            }
            if writes && w == "parser" {
                return Err(self.error_at(&t, format!("{stmt} の文に parser= は書けません（書ける CSV のライブラリは、読むときも、どの列も文字列です。型を推測して読むには、読むだけの CSV の文を別に書いて、parser=auto を付けます）")));
            }
            if writes && w == "filter" {
                return Err(self.error_at(&t, format!("{stmt} の文に filter= は書けません（書く CSV は、「名前.csv」です。filter= は、読むだけの CSV の文に書きます）")));
            }
            if writes && w == "start" {
                return Err(self.error_at(&t, format!("{stmt} の文に start= は書けません（書く CSV は、1 行目から始まります）")));
            }
            if !writes && w == "encoding" {
                return Err(self.error_at(&t, "CSV の文に encoding= は書けません（読むときの文字コードは、自動で見分けます。encoding= は、書くときの CSV_W に書きます）"));
            }
            self.next();
            let value = self.next();
            let text = match &value.kind {
                TokenKind::Str(s) | TokenKind::Word(s) => s.clone(),
                _ => return Err(self.error_at(&value, format!("{w}= の後ろに値が必要です（{}）", describe(&value)))),
            };
            if seen.contains(&w) {
                return Err(self.error_at(&t, format!("{w}= が 2 つあります")));
            }
            if w == "encoding" {
                encoding = Some(csv_out_encoding(&text).map_err(|m| self.error_at(&t, m))?);
            } else {
                set_csv_option(&mut def, &w, &text).map_err(|m| self.error_at(&t, m.replace("CSV の文に", &format!("{stmt} の文に")).replace(CSV_OPTIONS_HELP, help)))?;
            }
            seen.push(w);
        }
        self.expect_semi()?;
        Ok(Libname { name, path, access, csv: Some(def), csv_encoding: encoding, ..Default::default() })
    }

    /// EXCEL 名前 'ファイル.xlsx' [parser=auto start=行番号 null=…];
    /// Excel のファイル 1 つがライブラリで、中のシートとテーブルがデータセット（読むだけ。リファレンス 15章）
    fn parse_libexcel(&mut self, name: String, path: String, place: &Token) -> Result<Libname, ParseError> {
        if !crate::excel::is_excel_path(&path) {
            return Err(self.error_at(place, format!("EXCEL の場所には、Excel のファイル（.xlsx）を書きます（例: EXCEL {name} 'データ/売上.xlsx';。「{path}」があります）")));
        }
        let mut def = CsvDef::text();
        def.excel = Some(Default::default());
        let mut seen: Vec<String> = Vec::new();
        while let TokenKind::Word(w) = &self.peek().kind {
            let t = self.peek().clone();
            let w = w.to_ascii_lowercase();
            self.next();
            if self.peek().kind != TokenKind::Eq || !matches!(w.as_str(), "parser" | "start" | "null" | "filter") {
                return Err(self.error_at(&t, format!("EXCEL の文に「{w}」は書けません（書けるのは、{EXCEL_OPTIONS_HELP}）")));
            }
            self.next();
            let value = self.next();
            let text = match &value.kind {
                TokenKind::Str(s) | TokenKind::Word(s) => s.clone(),
                _ => return Err(self.error_at(&value, format!("{w}= の後ろに値が必要です（{}）", describe(&value)))),
            };
            if seen.contains(&w) {
                return Err(self.error_at(&t, format!("{w}= が 2 つあります")));
            }
            if w == "parser" && !text.eq_ignore_ascii_case("text") && !text.eq_ignore_ascii_case("auto") {
                return Err(self.error_at(&t, format!("parser= には text（どの列も文字列。省略時）/ auto（型を推測する）を書きます（「{text}」があります）")));
            }
            if w == "filter" {
                // filter='名前の形'（* は何文字でも、? は 1 文字）: 形に合うシート・テーブルだけが、データセット
                if text.trim().is_empty() {
                    return Err(self.error_at(&t, "filter= には、シート・テーブルの名前の形を書きます（例: filter='売上*'。* は何文字でも、? は 1 文字）"));
                }
                def.filter = Some(text.trim().to_string());
            } else {
                set_csv_option(&mut def, &w, &text).map_err(|m| self.error_at(&t, m.replace("CSV", "シート")))?;
            }
            seen.push(w);
        }
        self.expect_semi()?;
        Ok(Libname { name, path, access: Access::Read, csv: Some(def), ..Default::default() })
    }

    /// ODBC ｜ ODBC_W 名前 '接続の文字列' [schema=スキーマ]; ／ … 名前 env='環境変数の名前' [schema=スキーマ];
    /// DB の表が、そのままデータセットになる（リファレンス 16章）。列と型は、DB に聞く
    fn parse_libodbc(&mut self, name: String, access: Access) -> Result<Libname, ParseError> {
        let mut lib = OdbcLib::default();
        let t = self.next();
        match &t.kind {
            TokenKind::Str(s) if !s.trim().is_empty() => lib.connection = Some(s.trim().to_string()),
            TokenKind::Word(w) if w.eq_ignore_ascii_case("env") && self.peek().kind == TokenKind::Eq => {
                self.next();
                let value = self.next();
                match &value.kind {
                    TokenKind::Str(s) | TokenKind::Word(s) if !s.trim().is_empty() => lib.env = Some(s.trim().to_string()),
                    _ => return Err(self.error_at(&value, "env= には、接続の文字列を入れた環境変数の名前を書きます（例: env='売上DB_接続'）")),
                }
            }
            _ => {
                return Err(self.error_at(
                    &t,
                    format!("ODBC の接続の文字列（'DSN=名前' など）か、env='環境変数の名前' が必要です（{}）", describe(&t)),
                ))
            }
        }
        while let TokenKind::Word(w) = &self.peek().kind {
            let t = self.peek().clone();
            let w = w.to_ascii_lowercase();
            self.next();
            if w != "schema" || self.peek().kind != TokenKind::Eq {
                return Err(self.error_at(&t, format!("ODBC の文に「{w}」は書けません（書けるのは、schema=スキーマ）")));
            }
            self.next();
            let value = self.next();
            let text = match &value.kind {
                TokenKind::Str(s) | TokenKind::Word(s) if !s.trim().is_empty() => s.trim().to_string(),
                _ => return Err(self.error_at(&value, format!("schema= の後ろに、スキーマの名前が必要です（{}）", describe(&value)))),
            };
            if lib.schema.is_some() {
                return Err(self.error_at(&t, "schema= が 2 つあります"));
            }
            crate::db_out::check_table_name(&text).map_err(|m| self.error_at(&value, format!("schema= の{}", m.replace("表の名前", "スキーマの名前"))))?;
            lib.schema = Some(text);
        }
        self.expect_semi()?;
        let path = match (&lib.connection, &lib.env) {
            (Some(connection), _) => connection.clone(),
            (None, Some(env)) => format!("env={env}"),
            (None, None) => unreachable!("どちらかを読んである"),
        };
        Ok(Libname { name, path, access, odbc: Some(lib), ..Default::default() })
    }

    /// LIB ｜ LIB_W 名前 '場所' [S3 のオプション];
    /// 書いてよいことは、文の名前で決まる。LIB は読むだけ（リファレンス 4章）
    fn parse_libname(&mut self) -> Result<Libname, ParseError> {
        self.check_semi()?;
        let head = self.next(); // LIB ／ LIB_W ／ CSV
        let is_csv = matches!(&head.kind, TokenKind::Word(w) if ["CSV", "CSV_W"].iter().any(|k| same_keyword(w, k)));
        let is_hive = matches!(&head.kind, TokenKind::Word(w) if ["HIVE", "HIVE_W"].iter().any(|k| same_keyword(w, k)));
        let is_odbc = matches!(&head.kind, TokenKind::Word(w) if ["ODBC", "ODBC_W"].iter().any(|k| same_keyword(w, k)));
        let access = match &head.kind {
            TokenKind::Word(w) if same_keyword(w, "LIB_W") || same_keyword(w, "ODBC_W") || same_keyword(w, "CSV_W") || same_keyword(w, "HIVE_W") => Access::Write,
            _ => Access::Read,
        };
        let name = self.expect_name("ライブラリ名")?;
        if name.contains('.') {
            return Err(self.error_at(&self.tokens[self.pos - 1], "ライブラリ名に . は使えません"));
        }
        if is_odbc {
            return self.parse_libodbc(name, access);
        }
        let t = self.next();
        let path = match &t.kind {
            TokenKind::Str(s) => s.clone(),
            TokenKind::Word(w) => {
                return Err(self.error_at(
                    &t,
                    format!("フォルダ名は引用符で囲んでください（エンジン指定「{w}」はまだ対応していません）"),
                ))
            }
            _ => {
                return Err(self.error_at(
                    &t,
                    format!("フォルダ名（'...'）が必要です（{}）", describe(&t)),
                ))
            }
        };
        if is_csv {
            return self.parse_libcsv(name, path, access);
        }
        if matches!(&head.kind, TokenKind::Word(w) if same_keyword(w, "EXCEL")) {
            return self.parse_libexcel(name, path, &t);
        }
        // HIVE の場所が S3 なら、後ろのオプション（anonymous・region=・endpoint=）は、LIB と同じ
        if is_hive && !path.to_ascii_lowercase().starts_with("s3://") {
            if let TokenKind::Word(w) = &self.peek().kind {
                let t = self.peek().clone();
                return Err(self.error_at(&t, format!("HIVE の文に「{w}」は書けません（フォルダの後ろには、何も書きません）")));
            }
            self.expect_semi()?;
            return Ok(Libname { name, path, access, hive: true, ..Default::default() });
        }
        // S3 のオプション: anonymous / region=リージョン（リファレンス 12章）
        let (mut anonymous, mut region, mut endpoint) = (false, None, None);
        let is_s3 = path.to_ascii_lowercase().starts_with("s3://");
        while let TokenKind::Word(w) = &self.peek().kind {
            let t = self.peek().clone();
            let w = w.to_ascii_lowercase();
            // 書いてよいことは、文の名前で決める（後ろに書くと、前に読んだ LIB の意味が変わってしまうため）
            if w == "write" || w == "append" {
                let stmt = if is_hive { "HIVE_W" } else { "LIB_W" };
                return Err(self.error_at(&t, format!("書いてよいライブラリは、文の名前を {stmt} にします（例: {stmt} {name} 'フォルダ';）")));
            }
            if !is_s3 {
                return Err(self.error_at(
                    &t,
                    format!("LIB の「{w}」は S3 の場所（'s3://バケット/フォルダ'）にだけ書けます（フォルダのライブラリには、後ろに何も書きません。書いてよいライブラリは LIB_W … と書きます）"),
                ));
            }
            self.next();
            match w.as_str() {
                "anonymous" => anonymous = true,
                "region" if self.peek().kind == TokenKind::Eq => {
                    self.next();
                    region = Some(self.joined_word("リージョン（例: region=us-west-2）")?);
                }
                "endpoint" if self.peek().kind == TokenKind::Eq => {
                    self.next();
                    let value = self.next();
                    let TokenKind::Str(url) = &value.kind else {
                        return Err(self.error_at(&value, "endpoint= には、接続先を引用符で囲んで書きます（例: endpoint='http://localhost:9000'）"));
                    };
                    let url = url.trim().trim_end_matches('/').to_string();
                    if !(url.starts_with("http://") || url.starts_with("https://")) {
                        return Err(self.error_at(&value, "endpoint= の接続先は、http:// か https:// から書きます（例: endpoint='http://localhost:9000'）"));
                    }
                    endpoint = Some(url);
                }
                _ => {
                    return Err(self.error_at(
                        &t,
                        format!("LIB に「{w}」は書けません（書けるのは、S3 のオプションの anonymous・region=リージョン・endpoint='接続先'）"),
                    ))
                }
            }
        }
        self.expect_semi()?;
        Ok(Libname { name, path, anonymous, region, access, endpoint, hive: is_hive, ..Default::default() })
    }

    /// 空白をはさまずに続く単語と - をつないだもの（us-west-2 など）。引用符で囲んでもよい
    fn joined_word(&mut self, what: &str) -> Result<String, ParseError> {
        let start = self.peek().clone();
        if let TokenKind::Str(s) = &start.kind {
            let s = s.clone();
            self.next();
            return Ok(s);
        }
        let mut text = String::new();
        let mut end = (start.line, start.col);
        loop {
            let t = self.peek();
            if !text.is_empty() && (t.line, t.col) != end {
                break;
            }
            let piece = match &t.kind {
                TokenKind::Word(w) => w.clone(),
                TokenKind::Op('-') if !text.is_empty() => "-".to_string(),
                _ => break,
            };
            end = (t.line, t.col + piece.chars().count());
            text.push_str(&piece);
            self.next();
        }
        if text.is_empty() {
            return Err(self.error_at(&start, format!("{what}が必要です（{}）", describe(&start))));
        }
        Ok(text)
    }

    /// 引用符で書いたデータセット名（ライブラリ名.'2024-01-01_tiles'。数字で始まる名前や - を含む名前を書くため）。
    /// 「ライブラリ名.」の直後に空白をはさまずに引用符の文字列が続くときだけ読み進め、ライブラリ名.名前 を返す
    fn quoted_dataset(&mut self) -> Result<Option<String>, ParseError> {
        let t = self.peek().clone();
        let TokenKind::Word(w) = &t.kind else { return Ok(None) };
        let Some(lib) = w.strip_suffix('.') else { return Ok(None) };
        let next = self.peek_at(1).clone();
        let TokenKind::Str(member) = &next.kind else { return Ok(None) };
        if (next.line, next.col) != (t.line, t.col + w.chars().count()) || lib.is_empty() || lib.contains('.') {
            return Ok(None);
        }
        if member.is_empty() || member.contains(['.', '/', '\\']) {
            return Err(self.error_at(&next, format!("引用符で書いたデータセット名「'{member}'」に . / \\ は使えません")));
        }
        let name = format!("{lib}.{member}");
        self.next();
        self.next();
        Ok(Some(name))
    }

    /// STREAM データセット名 オプション...; 文... RUN;
    fn parse_stream(&mut self) -> Result<Stream, ParseError> {
        let line = self.peek().line;
        let token = self.peek().clone();
        self.append_target = None;
        if self.is_append_step() {
            return self.parse_append_step();
        }
        if self.is_keyword("STREAM") {
            self.check_semi()?;
        }
        self.expect_keyword("STREAM")?;
        let datasets = self.parse_dataset_list()?;
        let dataset = datasets.iter().map(DatasetItem::text).collect::<Vec<_>>().join(" ");
        let mut rownum = None;
        let (mut var, mut var_names, mut where_, mut key, mut filename) =
            (Vec::new(), Vec::new(), None, Vec::new(), None);
        let mut drop = Vec::new();
        let (mut parallel, mut rowgroup) = (false, false);
        let (mut rows, mut firstrow, mut rows_to) = (None, None, None);
        let mut version = None;
        for opt in self.parse_options()? {
            match opt.name.as_str() {
                "rows" => (rows, firstrow, rows_to) = self.row_range(opt)?,
                "row" => return Err(self.firstrow_only_lookup("STREAM", &opt)),
                // version=版の番号 / version=last（UPDATE で更新した Parquet の、その版の時点の姿を読む。リファレンス 7章）
                "version" => {
                    let at = opt.token.clone();
                    version = match self.row_value(opt)? {
                        Expr::Int(n) if (1..=u32::MAX as i64).contains(&n) => Some(n as u32),
                        Expr::Var(w) if w.eq_ignore_ascii_case("last") => None,
                        _ => return Err(self.error_at(&at, "version= には、版の番号（1 から）か last を書きます（例: version=2）")),
                    };
                    if version.is_some() && !matches!(datasets.as_slice(), [DatasetItem::Name(_)]) {
                        return Err(self.error_at(&at, "version= は、STREAM で読むデータセットが1つのときだけ書けます"));
                    }
                }
                "keep" => (var, var_names) = keep_list(opt),
                "drop" => drop = opt.values,
                // filename=変数名（読んでいるデータセットの名前を入れる。spec §4.1）
                "filename" => match opt.values.as_slice() {
                    [name] => filename = Some(name.clone()),
                    _ => return Err(self.error_at(&token, "filename= には変数名を1つ書きます（例: filename=元ファイル）")),
                },
                // rownum=変数名（そのデータセットの何行目かを入れる。リファレンス 1.7）
                "rownum" => match opt.values.as_slice() {
                    [name] => rownum = Some(name.clone()),
                    _ => return Err(self.error_at(&token, "rownum= には変数名を1つ書きます（例: rownum=行）")),
                },
                // parallel=file / parallel=rowgroup（spec §4）
                "parallel" => match opt.values.as_slice() {
                    [v] if v.eq_ignore_ascii_case("file") => parallel = true,
                    [v] if v.eq_ignore_ascii_case("rowgroup") => (parallel, rowgroup) = (true, true),
                    _ => return Err(self.error_at(&opt.token, "parallel= には file か rowgroup を書きます（例: parallel=file）")),
                },
                "where" => where_ = opt.expr,
                // key= は仮想データセットでだけ使える（コンパイル時に確かめる。リファレンス 2章）
                "key" => key = key_pairs(opt),
                _ => return Err(self.unsupported_option("STREAM", &opt)),
            }
        }
        if !var.is_empty() && !drop.is_empty() {
            return Err(self.error_at(&token, "STREAM には keep= と drop= のどちらか一方だけを書きます"));
        }
        self.check_key_duplicates(&key, &token, "STREAM")?;

        self.stream_single = match datasets.as_slice() {
            [DatasetItem::Name(name)] => Some(name.clone()),
            _ => None,
        };
        let body = self.parse_body("STREAM", line, true)?;
        self.check_var_duplicates(&var, &var_names, &token, "STREAM")?;
        let live = match self.live.take() {
            // LIVE; で書けることは、スクリプトを最後まで読んでから確かめる（check_live_steps。最後の LIVE; は読むステップ、その前の LIVE; は選ぶステップ）
            Some((l, _)) => Some(l),
            None => None,
        };
        Ok(Stream { dataset, datasets, filename, rownum, parallel, rowgroup, var, var_names, drop, where_, key, rows, firstrow, rows_to, version, line, append: false, end_line: self.tokens[self.pos - 1].line, body, live })
    }

    /// ステップの頭の APPEND データセット;（行を足すステップ。「append = 1;」は、ステップの外には書けないので、迷わない）
    fn is_append_step(&self) -> bool {
        self.is_keyword("APPEND") && matches!(self.peek_at(1).kind, TokenKind::Word(_) | TokenKind::Str(_) | TokenKind::Semi)
    }

    /// APPEND データセット; 文… INSERT; … RUN;（行を足すステップ。リファレンス 6章）。
    /// PDV は、足す先と同じ列の、空の 1 行から始まる。ステップは 1 回だけ回り、INSERT; を通るたびに、今の行を最後に足す
    fn parse_append_step(&mut self) -> Result<Stream, ParseError> {
        const EXAMPLE: &str = "例: APPEND 蓄.明細; 数量 = 1; INSERT; RUN;";
        self.check_semi()?;
        let token = self.next(); // APPEND
        let line = token.line;
        if self.peek().kind == TokenKind::Semi {
            return Err(self.error_at(self.peek(), format!("APPEND の後には、行を足すデータセットを書きます（{EXAMPLE}）")));
        }
        let at = self.peek().clone();
        if matches!(&at.kind, TokenKind::Word(w) if w.contains('@')) {
            return Err(self.error_at(&at, format!("APPEND の後には、データセットの名前をそのまま書きます（バインド変数は書けません。{EXAMPLE}）")));
        }
        let out = self.parse_dataset()?;
        if is_null_output(&out) {
            return Err(self.error_at(&at, "APPEND の足す先を _NULL_ にはできません"));
        }
        if self.peek().kind != TokenKind::Semi {
            return Err(self.error_at(self.peek(), format!("APPEND データセット の後には、; を書きます（オプションは、ありません。足す行は、ステップの中で作って INSERT; で足します。{EXAMPLE}）")));
        }
        self.next(); // ;
        self.bind_target(&out, &at)?;
        self.stream_single = None;
        self.append_target = Some(out.clone());
        let body = self.parse_body("APPEND", line, true)?;
        self.append_target = None;
        if let Some((_, at)) = self.live.take() {
            return Err(self.error_at(&at, "APPEND で始めたステップは、RUN; で閉じます（LIVE; では閉じられません。LIVE; で閉じるのは、置かれたデータセットを読み続ける STREAM のステップです）"));
        }
        let (var, var_names, drop, key) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        Ok(Stream {
            dataset: out.clone(),
            datasets: vec![DatasetItem::Name(out)],
            filename: None,
            rownum: None,
            parallel: false,
            rowgroup: false,
            var,
            var_names,
            drop,
            where_: None,
            key,
            rows: None,
            firstrow: None,
            rows_to: None,
            version: None,
            line,
            append: true,
            end_line: self.tokens[self.pos - 1].line,
            body,
            live: None,
        })
    }

    /// INSERT;（APPEND データセット; で始めたステップの、今の行を、最後に足す）
    fn parse_insert(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let token = self.next(); // INSERT
        let line = token.line;
        if self.peek().kind != TokenKind::Semi {
            return Err(self.error_at(self.peek(), "INSERT には、何も付けません（APPEND データセット; で始めたステップの、今の行を、最後に足します。条件は IF 条件 THEN INSERT; と書きます）"));
        }
        let Some(out) = self.append_target.clone() else {
            return Err(self.error_at(&token, "INSERT は、APPEND データセット; で始めたステップの中に書きます（例: APPEND 蓄.明細; 数量 = 1; INSERT; RUN;）"));
        };
        self.next(); // ;
        self.row_outputs.push(token.clone());
        Ok(Stmt::Output(Output { out: Some(out), keep: Vec::new(), names: Vec::new(), drop: Vec::new(), append: true, modify_key: Vec::new(), update: false, delete: false, erase: false, insert: true, partition: Vec::new(), file: None, line }))
    }

    /// STREAM のデータセットの並び（spec §4.1）。名前を空白で区切って並べる。
    /// 空白をはさまずに続く単語・*・- をつないで1つの名前とする（字句解析では * と - が別のトークンになるため。- は名前の一部、* は書けない）
    fn parse_dataset_list(&mut self) -> Result<Vec<DatasetItem>, ParseError> {
        // 2つ目のデータセットの位置（書けるのは 1 つだけなので、エラーで示す）
        let mut second: Option<Token> = None;
        let mut items = Vec::new();
        loop {
            if items.len() == 1 && second.is_none() {
                second = Some(self.peek().clone());
            }
            if let Some(name) = self.quoted_dataset()? {
                items.push(DatasetItem::Name(name));
                continue;
            }
            if !(matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq) {
                break;
            }
            let start = self.peek().clone();
            let mut text = String::new();
            let mut end = (start.line, start.col);
            loop {
                let t = self.peek();
                if !text.is_empty() && (t.line, t.col) != end {
                    break;
                }
                let piece = match &t.kind {
                    TokenKind::Word(w) => w.clone(),
                    TokenKind::Op(c @ ('*' | '-')) => c.to_string(),
                    _ => break,
                };
                end = (t.line, t.col + piece.chars().count());
                text.push_str(&piece);
                self.next();
            }
            if text.contains('@') {
                items.push(DatasetItem::Name(self.bind_dataset_ref(&start, &text)?));
                continue;
            }
            items.push(classify_dataset(&text).map_err(|m| self.error_at(&start, m))?);
        }
        // 書けるデータセットは 1 つだけ（2026-12-27 の利用者の決め。何個も読むのは、名前の頭か、データセット型のバインド変数）
        if let (true, Some(second)) = (items.len() > 1, &second) {
            return Err(self.error_at(
                second,
                format!(
                    "STREAM に書けるデータセットは 1 つです（{} 個書いてあります）。何個も読むときは、名前の頭（例: STREAM 売上.明細_:;）か、データセット型のバインド変数（例: BIND ds 対象 = (明細_01 明細_02); … STREAM 売上.@対象;）で書きます",
                    items.len()
                ),
            ));
        }
        if items.is_empty() {
            let t = self.peek();
            return Err(self.error_at(t, format!("データセット名が必要です（{}）", describe(t))));
        }
        if self.peek().kind == TokenKind::Op('(') {
            return Err(self.error_at(
                self.peek(),
                "データセット名の後に ( ) は書けません。keep= / where= も文のオプションとして書きます（例: LOOKUP 顧客マスタ keep=顧客名 key=顧客ID;）",
            ));
        }
        Ok(items)
    }

    /// END; が来るまで文を読む（END; も読み進める）。what と line はエラー表示用のブロック名と、それを開いた行。
    fn parse_block(&mut self, what: &str, line: usize) -> Result<Vec<Stmt>, ParseError> {
        self.parse_body(what, line, false)
    }

    /// ブロックの中の文を、閉じる文（run なら RUN;、そうでなければ END;）まで読む（閉じる文も読み進める）。
    /// 閉じる文が違う・STREAM が中に出てきた・ファイルが終わったときは、開いた行を示してエラーにする。
    fn parse_body(&mut self, what: &str, line: usize, run: bool) -> Result<Vec<Stmt>, ParseError> {
        // 「END =」「RUN ++」などは、その名前の変数への代入（キーワードと同じ名前の変数にも代入できる）
        let assign_next = |p: &Self| matches!(p.peek_at(1).kind, TokenKind::Eq | TokenKind::PlusEq | TokenKind::PlusPlus);
        let mut body = Vec::new();
        loop {
            let semi_next = self.peek_at(1).kind == TokenKind::Semi;
            if self.is_keyword("END") && semi_next {
                if run {
                    return Err(self.error_at(
                        self.peek(),
                        format!("{line}行目の STREAM は RUN; で閉じます（END; で閉じるのは、中の FOREACH と do; です）"),
                    ));
                }
                self.next();
                self.next();
                return Ok(body);
            }
            if self.is_keyword("RUN") && semi_next {
                if !run {
                    return Err(self.error_at(
                        self.peek(),
                        format!("{line}行目の {what} を閉じる END; がありません（RUN; の前に END; を書きます）"),
                    ));
                }
                self.next();
                self.next();
                return Ok(body);
            }
            // LIVE [interval=秒];: STREAM を閉じ、動き続ける（spec §3.10）
            if self.is_keyword("LIVE") && !assign_next(self) {
                if !run {
                    return Err(self.error_at(
                        self.peek(),
                        format!("{line}行目の {what} を閉じる END; がありません（LIVE; の前に END; を書きます）"),
                    ));
                }
                let at = self.next(); // LIVE
                let option_next = matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind == TokenKind::Eq;
                if self.peek().kind != TokenKind::Semi && !option_next {
                    return Err(self.error_at(&at, "LIVE の後に ; がありません"));
                }
                let mut interval = LIVE_INTERVAL;
                for opt in self.parse_options()? {
                    match opt.name.as_str() {
                        "interval" => match opt.values.as_slice() {
                            [v] if v.parse::<u64>().is_ok_and(|n| (1..=86_400).contains(&n)) => interval = v.parse().unwrap(),
                            _ => {
                                return Err(self.error_at(
                                    &opt.token,
                                    "interval= には、置き場を見に行く間隔を秒で書きます（1〜86400 の整数。例: LIVE interval=10;）",
                                ))
                            }
                        },
                        _ => return Err(self.unsupported_option("LIVE", &opt)),
                    }
                }
                self.live = Some((Live { interval, line: at.line }, at));
                return Ok(body);
            }
            // END / RUN の後に ; を忘れた（代入・加算文ではない）
            for kw in ["END", "RUN"] {
                if self.is_keyword(kw) && !assign_next(self) {
                    return Err(self.error_at(self.peek(), format!("{kw} の後に ; がありません")));
                }
            }
            if self.is_keyword("STREAM") && !assign_next(self) {
                let close = if run { "RUN;" } else { "END;" };
                return Err(self.error_at(
                    self.peek(),
                    format!("{line}行目の {what} を閉じる {close} がありません（STREAM は一番外側にだけ書けます）"),
                ));
            }
            if self.peek().kind == TokenKind::Eof {
                let close = if run { "RUN;" } else { "END;" };
                return Err(self.error_at(self.peek(), format!("{line}行目の {what} を閉じる {close} がありません")));
            }
            body.push(self.parse_stmt()?);
        }
    }

    /// 文を1つ読む
    fn parse_stmt(&mut self) -> Result<Stmt, ParseError> {
        self.ops = 0;
        // 「名前 =」「名前 ++」「名前 +=」は代入文（キーワードと同じ名前の変数にも代入できるよう先に判定）
        if let TokenKind::Word(w) = &self.peek().kind {
            if w.starts_with('@') && matches!(self.peek_at(1).kind, TokenKind::Eq | TokenKind::PlusPlus | TokenKind::PlusEq) {
                return Err(self.error_at(self.peek(), format!("バインド変数 {w} には、代入できません。ステップの中で値を変えるには、バインド変数のデータセットを読むステップ（STREAM bind.名前;）に、value = …; UPDATE; ／ DELETE; と書きます（読んでいる値を直す・消す）")));
            }
            match self.peek_at(1).kind {
                TokenKind::Eq => return Ok(Stmt::Assign(self.parse_assign()?)),
                TokenKind::PlusPlus => return Ok(Stmt::Increment(self.parse_increment()?)),
                TokenKind::PlusEq => return Ok(Stmt::AddAssign(self.parse_add_assign()?)),
                _ => {}
            }
        }
        if self.is_keyword("LOOKUP") {
            return Ok(Stmt::Lookup(self.parse_lookup()?));
        }
        if self.is_keyword("BIND") {
            return Err(self.error_at(
                self.peek(),
                format!("BIND は、ステップの外（STREAM より上）に書く宣言です（BIND 型 名前 = 初期値;。型と初めの値を決めます）。ステップの中で値を変えるには、バインド変数のデータセットを読むステップ（STREAM bind.名前;）に、value = …; UPDATE; ／ DELETE; と書きます（読んでいる値を直す・消す）"),
            ));
        }
        if self.is_keyword("OUTPUT") {
            return self.parse_output();
        }
        // APPEND データセット; は、ステップの頭に書く文（行を足すステップ）。ステップの中には書けない
        // （「append = 1;」は、append という名前の変数への代入）
        if self.is_keyword("APPEND") && matches!(self.peek_at(1).kind, TokenKind::Word(_)) {
            return Err(self.error_at(
                self.peek(),
                "APPEND データセット; は、ステップの頭に書きます（ステップの中には書けません）。行を足すステップは、APPEND データセット; で始めて、足す行を作り、INSERT; で足します（例: APPEND 蓄.明細; 数量 = 1; INSERT; RUN;）。前のステップを RUN; で閉じ忘れていないかも、確かめてください",
            ));
        }
        // MODIFY データセット key=列;（「modify = 1;」は、modify という名前の変数への代入）
        if self.is_keyword("MODIFY") && matches!(self.peek_at(1).kind, TokenKind::Word(_)) {
            return self.parse_modify();
        }
        // DELETE;（「delete = 1;」は、delete という名前の変数への代入）
        if self.is_keyword("DELETE") && matches!(self.peek_at(1).kind, TokenKind::Word(_) | TokenKind::Semi) {
            return self.parse_delete();
        }
        // INSERT;（「insert = 1;」は、insert という名前の変数への代入）
        if self.is_keyword("INSERT") && matches!(self.peek_at(1).kind, TokenKind::Word(_) | TokenKind::Semi) {
            return self.parse_insert();
        }
        // ERASE データセット key=列;（「erase = 1;」は、erase という名前の変数への代入）
        if self.is_keyword("ERASE") && matches!(self.peek_at(1).kind, TokenKind::Word(_)) {
            return self.parse_erase();
        }
        // UPDATE;（「update = 1;」は、update という名前の変数への代入）
        if self.is_keyword("UPDATE") && matches!(self.peek_at(1).kind, TokenKind::Word(_) | TokenKind::Semi) {
            return self.parse_update();
        }
        // GROUPBY データセット key=…;（集計して書き出す。短い形は GPBY。「groupby = 1;」は、groupby という名前の変数への代入）
        if self.is_keyword("GROUPBY") && matches!(self.peek_at(1).kind, TokenKind::Word(_)) {
            return self.parse_group_by_output();
        }
        // SQL の癖で GROUP BY と分けて書いたとき
        if self.is_group_by() {
            return Err(self.error_at(self.peek(), "集計は、GROUPBY と 1 語で書きます（例: GROUPBY 結果.月別 key=月 sum=数量;）"));
        }
        if self.is_keyword("RECALL") {
            if self.vds {
                return Err(self.error_at(self.peek(), "DATASET の本体に RECALL は書けません（本体は呼ばれるたびに NULL から始まります）"));
            }
            return Ok(Stmt::Recall(self.parse_recall()?));
        }
        if self.is_keyword("IF") {
            return Ok(Stmt::If(self.parse_if()?));
        }
        if self.is_keyword("FOREACH") {
            // FOREACH 名前 in ( … なら繰り返し（in= オプションとは = の有無で区別する）
            let is_iterate = matches!(&self.peek_at(2).kind, TokenKind::Word(w) if w.eq_ignore_ascii_case("in"))
                && self.peek_at(3).kind == TokenKind::Op('(');
            if is_iterate {
                return Ok(Stmt::Iterate(self.parse_iterate()?));
            }
            return Ok(Stmt::ForEach(self.parse_inner_foreach()?));
        }
        if self.is_keyword("STREAM") {
            return Err(self.error_at(self.peek(), "STREAM は一番外側にだけ書けます"));
        }
        if self.is_keyword("RUN") {
            return Err(self.error_at(self.peek(), "RUN; は STREAM を閉じるときに書きます"));
        }
        if self.is_keyword("LIVE") {
            return Err(self.error_at(self.peek(), "LIVE; は STREAM を閉じるときに書きます"));
        }
        if self.is_keyword("ELSE") {
            // IF の直後の ELSE は parse_if が読むので、ここに来るのは対応する IF が無いとき
            return Err(self.error_at(self.peek(), "ELSE の直前に、対応する IF 文がありません".to_string()));
        }
        let t = self.peek();
        Err(self.error_at(t, format!("この位置にはまだ対応していない記述です（{}）", describe(t))))
    }

    /// IF 条件 THEN 文;  または  IF 条件 THEN do; 文... END;
    /// 直後に ELSE があれば、ELSE 文;  または  ELSE do; 文... END;  も読む（ELSE IF ... は ELSE の後ろの IF 文）。
    fn parse_if(&mut self) -> Result<If, ParseError> {
        let line = self.next().line; // IF
        let cond = self.parse_expr()?;
        self.expect_keyword("THEN")?;
        let then = self.parse_branch(false)?;
        // 「ELSE =」「ELSE ++」「ELSE +=」は ELSE という変数への代入なので、ELSE 句とはみなさない
        let else_ = if self.is_keyword("ELSE")
            && !matches!(self.peek_at(1).kind, TokenKind::Eq | TokenKind::PlusPlus | TokenKind::PlusEq)
        {
            self.next(); // ELSE
            self.parse_branch(true)?
        } else {
            Vec::new()
        };
        Ok(If { cond, then, else_, line })
    }

    /// THEN / ELSE の後ろ: 文1つ、または do; 文... END;
    /// ELSE の後ろの IF（ELSE IF）は入れ子として数えず、連なりの長さとして数える
    fn parse_branch(&mut self, after_else: bool) -> Result<Vec<Stmt>, ParseError> {
        if after_else && self.is_keyword("IF") {
            self.else_ifs += 1;
            if self.else_ifs > MAX_CHAIN {
                return Err(self.error_at(
                    self.peek(),
                    format!("ELSE IF の連なりが長すぎます（{MAX_CHAIN} 個まで。値の対応表なら、参照データにして LOOKUP で引けます）"),
                ));
            }
            let s = self.parse_stmt()?;
            self.else_ifs -= 1;
            return Ok(vec![s]);
        }
        // ELSE IF の連なりの中の THEN は、新しく数え直す（連なりは IF ごと）
        let outer_chain = std::mem::take(&mut self.else_ifs);
        self.enter()?;
        let body = if self.is_keyword("DO") && self.peek_at(1).kind == TokenKind::Semi {
            let line = self.next().line; // DO
            self.next();
            self.parse_block("do", line)?
        } else {
            vec![self.parse_stmt()?]
        };
        self.leave();
        self.else_ifs = outer_chain;
        Ok(body)
    }

    /// 変数 = 式;
    fn parse_assign(&mut self) -> Result<Assign, ParseError> {
        let line = self.peek().line;
        let target = self.expect_name("変数名")?;
        self.next(); // =
        let expr = self.parse_expr()?;
        self.expect_semi()?;
        Ok(Assign { target, expr, line })
    }

    /// 変数 ++;
    fn parse_increment(&mut self) -> Result<Increment, ParseError> {
        let line = self.peek().line;
        let target = self.expect_name("変数名")?;
        self.next(); // ++
        self.expect_semi()?;
        Ok(Increment { target, line })
    }

    /// 変数 += 式;
    fn parse_add_assign(&mut self) -> Result<Assign, ParseError> {
        let line = self.peek().line;
        let target = self.expect_name("変数名")?;
        self.next(); // +=
        let expr = self.parse_expr()?;
        self.expect_semi()?;
        Ok(Assign { target, expr, line })
    }

    /// 式 := and式 (or and式)*
    fn parse_expr(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_and()?;
        while self.is_keyword("OR") {
            self.next();
            self.count_op()?;
            let right = self.parse_and()?;
            left = Expr::Binary(BinOp::Or, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    /// and式 := not式 (and not式)*
    fn parse_and(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_not()?;
        while self.is_keyword("AND") {
            self.next();
            self.count_op()?;
            let right = self.parse_not()?;
            left = Expr::Binary(BinOp::And, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    /// not式 := not not式 | 比較式
    fn parse_not(&mut self) -> Result<Expr, ParseError> {
        if self.is_keyword("NOT") {
            self.next();
            self.enter()?;
            let inner = self.parse_not()?;
            self.leave();
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.parse_comparison()
    }

    /// 比較式 := 連結式 [比較演算子 連結式 | is [not] null | [not] in (定数 …)]（比較は連鎖させない）
    fn parse_comparison(&mut self) -> Result<Expr, ParseError> {
        let left = self.parse_concat()?;
        if self.is_keyword("IS") {
            let is_token = self.next();
            let not = self.is_keyword("NOT");
            if not {
                self.next();
            }
            if !self.is_keyword("NULL") {
                return Err(self.error_at(&is_token, "is の後には null か not null を書きます（例: x is null）".to_string()));
            }
            self.next();
            return Ok(Expr::IsNull(Box::new(left), not));
        }
        // x in (値, …) / x not in (値, …)。in= というオプション（LOOKUP・RECALL）とは、後ろの = で見分ける
        let word_at = |p: &Parser, i: usize, kw: &str| matches!(&p.peek_at(i).kind, TokenKind::Word(w) if w.eq_ignore_ascii_case(kw));
        let not = self.is_keyword("NOT") && word_at(self, 1, "IN");
        if not || (self.is_keyword("IN") && self.peek_at(1).kind != TokenKind::Eq) {
            if not {
                self.next();
            }
            let in_token = self.next();
            let values = self.parse_in_values(&in_token)?;
            return Ok(Expr::In(Box::new(left), values, not));
        }
        let op = match self.peek().kind {
            TokenKind::Eq => BinOp::Eq,
            TokenKind::Ne => BinOp::Ne,
            TokenKind::Lt => BinOp::Lt,
            TokenKind::Le => BinOp::Le,
            TokenKind::Gt => BinOp::Gt,
            TokenKind::Ge => BinOp::Ge,
            _ => return Ok(left),
        };
        self.next();
        let right = self.parse_concat()?;
        Ok(Expr::Binary(op, Box::new(left), Box::new(right)))
    }

    /// in の後の ( 定数 … )。区切りは , でも空白でもよい（SAS と同じ）
    fn parse_in_values(&mut self, in_token: &Token) -> Result<Vec<Expr>, ParseError> {
        const USAGE: &str = "例: 店舗 in ('東京', '大阪')";
        if self.peek().kind != TokenKind::Op('(') {
            return Err(self.error_at(self.peek(), format!("in の後には ( が必要です（{}。{USAGE}）", describe(self.peek()))));
        }
        self.next();
        let mut values = Vec::new();
        loop {
            let t = self.next();
            let value = match &t.kind {
                TokenKind::Op(')') => break,
                TokenKind::Comma if !values.is_empty() && !matches!(self.peek().kind, TokenKind::Comma | TokenKind::Op(')')) => continue,
                TokenKind::Str(s) => Expr::Str(s.clone()),
                TokenKind::Date(d) => Expr::Date(*d),
                TokenKind::DateTime(t) => Expr::DateTime(*t),
                TokenKind::Word(w) if w.starts_with(|c: char| c.is_ascii_digit()) => self.number(&t, w)?,
                TokenKind::Word(w) if w.starts_with('@') => self.bind_ref(&t, w)?,
                TokenKind::Op('-') => {
                    let n = self.next();
                    match &n.kind {
                        TokenKind::Word(w) if w.starts_with(|c: char| c.is_ascii_digit()) => Expr::Neg(Box::new(self.number(&n, w)?)),
                        _ => return Err(self.error_at(&n, format!("- の後には数値を書きます（{}）", describe(&n)))),
                    }
                }
                TokenKind::Eof | TokenKind::Semi => {
                    return Err(self.error_at(&t, format!("in の ( に対応する ) がありません（{}。{USAGE}）", describe(&t))))
                }
                _ => {
                    return Err(self.error_at(
                        &t,
                        format!(
                            "in の ( ) の中には定数（数値・文字列・日付）だけを書けます（{}。変数や式と比べるときは x = a or x = b と書きます。{USAGE}）",
                            describe(&t)
                        ),
                    ))
                }
            };
            values.push(value);
        }
        if values.is_empty() {
            return Err(self.error_at(in_token, format!("in の ( ) の中に値がありません（{USAGE}）")));
        }
        Ok(values)
    }

    /// 数値の定数
    fn number(&self, t: &Token, w: &str) -> Result<Expr, ParseError> {
        if let Ok(i) = w.parse::<i64>() {
            Ok(Expr::Int(i))
        } else if let Ok(f) = w.parse::<f64>() {
            Ok(Expr::Float(f))
        } else {
            Err(self.error_at(t, format!("数値「{w}」の書き方が正しくありません")))
        }
    }

    /// 連結式 := 加減式 ('||' 加減式)*（SAS と同じく、四則演算より後、比較より先）
    fn parse_concat(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_additive()?;
        while self.peek().kind == TokenKind::Concat {
            self.next();
            self.count_op()?;
            let right = self.parse_additive()?;
            left = Expr::Binary(BinOp::Concat, Box::new(left), Box::new(right));
        }
        Ok(left)
    }

    /// 加減式 := 項 (('+' | '-') 項)*
    fn parse_additive(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_term()?;
        loop {
            let op = match self.peek().kind {
                TokenKind::Op('+') => BinOp::Add,
                TokenKind::Op('-') => BinOp::Sub,
                _ => return Ok(left),
            };
            self.next();
            self.count_op()?;
            let right = self.parse_term()?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
    }

    /// 項 := 因子 (('*' | '/') 因子)*
    fn parse_term(&mut self) -> Result<Expr, ParseError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek().kind {
                TokenKind::Op('*') => BinOp::Mul,
                TokenKind::Op('/') => BinOp::Div,
                _ => return Ok(left),
            };
            self.next();
            self.count_op()?;
            let right = self.parse_unary()?;
            left = Expr::Binary(op, Box::new(left), Box::new(right));
        }
    }

    /// 因子 := '-' 因子 | 数値 | 文字列 | 日付の定数 | 関数名 '(' [式 (',' 式)*] ')' | 変数名 | '(' 式 ')'
    fn parse_unary(&mut self) -> Result<Expr, ParseError> {
        let t = self.next();
        match &t.kind {
            TokenKind::Op('-') => {
                self.enter()?;
                let inner = self.parse_unary()?;
                self.leave();
                Ok(Expr::Neg(Box::new(inner)))
            }
            TokenKind::Op('(') => {
                self.enter()?;
                let e = self.parse_expr()?;
                self.leave();
                match self.peek().kind {
                    TokenKind::Op(')') => {
                        self.next();
                        Ok(e)
                    }
                    _ => Err(self.error_at(self.peek(), format!(") が必要です（{}）", describe(self.peek())))),
                }
            }
            TokenKind::Str(s) => Ok(Expr::Str(s.clone())),
            TokenKind::Date(d) => Ok(Expr::Date(*d)),
            TokenKind::DateTime(t) => Ok(Expr::DateTime(*t)),
            TokenKind::Word(w) if w.starts_with(|c: char| c.is_ascii_digit()) => self.number(&t, w),
            // 名前の直後に ( があれば関数の呼び出し
            TokenKind::Word(w) if self.peek().kind == TokenKind::Op('(') => {
                self.next(); // (
                self.enter()?;
                let mut args = Vec::new();
                if self.peek().kind == TokenKind::Op(')') {
                    self.next();
                } else {
                    loop {
                        args.push(self.parse_expr()?);
                        let t = self.next();
                        match t.kind {
                            TokenKind::Comma => continue,
                            TokenKind::Op(')') => break,
                            _ => {
                                return Err(self.error_at(
                                    &t,
                                    format!("関数 {w} の引数の後には , か ) が必要です（{}）", describe(&t)),
                                ))
                            }
                        }
                    }
                }
                self.leave();
                Ok(Expr::Call(w.to_lowercase(), args))
            }
            TokenKind::Word(w) if w.eq_ignore_ascii_case("null") => Ok(Expr::Null),
            TokenKind::Word(w) if w.starts_with('@') => self.bind_ref(&t, w),
            TokenKind::Word(w) => Ok(Expr::Var(w.clone())),
            _ => Err(self.error_at(&t, format!("式が必要です（{}）", describe(&t)))),
        }
    }

    /// LOOKUP データセット名 オプション... ;
    fn parse_lookup(&mut self) -> Result<Lookup, ParseError> {
        self.parse_source_spec("LOOKUP")
    }

    /// 内側の FOREACH データセット名 オプション... ; 文... END;
    fn parse_inner_foreach(&mut self) -> Result<InnerForEach, ParseError> {
        let line = self.peek().line;
        let spec = self.parse_source_spec("FOREACH")?;
        self.enter()?;
        let body = self.parse_block("FOREACH", line)?;
        self.leave();
        Ok(InnerForEach { spec, body, line })
    }

    /// FOREACH 変数 in (開始 .. 終了); 文... END;  または  FOREACH 変数 in (値, 値, ...); 文... END;
    fn parse_iterate(&mut self) -> Result<Iterate, ParseError> {
        let line = self.next().line; // FOREACH
        let var = self.expect_name("繰り返す変数の名前")?;
        self.next(); // in
        self.next(); // (
        // of 変数...: 変数の並び（「of」の後に名前が続くときだけ。of という変数の式とは区別する）
        let is_of = self.is_keyword("OF") && matches!(self.peek_at(1).kind, TokenKind::Word(_));
        if is_of {
            self.next(); // of
            let mut names: Vec<String> = Vec::new();
            while let TokenKind::Word(_) = self.peek().kind {
                let t = self.peek().clone();
                let name = self.expect_name("変数名")?;
                if self.peek().kind == TokenKind::Op('-') {
                    self.next();
                    let to = self.expect_name("範囲の終わりの変数名")?;
                    names.extend(expand_numbered(&name, &to).map_err(|m| self.error_at(&t, m))?);
                } else {
                    names.push(name);
                }
            }
            let t = self.next();
            if t.kind != TokenKind::Op(')') {
                return Err(self.error_at(
                    &t,
                    format!("FOREACH {var} in (of ...) の中は変数名を並べ、) で閉じます（{}）", describe(&t)),
                ));
            }
            let t = self.next();
            if t.kind != TokenKind::Semi {
                return Err(self.error_at(&t, format!("FOREACH {var} in (...) の後に ; が必要です（{}）", describe(&t))));
            }
            self.enter()?;
            let body = self.parse_block("FOREACH", line)?;
            self.leave();
            return Ok(Iterate { var, source: IterSource::Vars(names), body, line });
        }
        let first = self.parse_expr()?;
        let source = if self.peek().kind == TokenKind::DotDot {
            self.next();
            IterSource::Range(first, self.parse_expr()?)
        } else {
            let mut values = vec![first];
            while self.peek().kind == TokenKind::Comma {
                self.next();
                values.push(self.parse_expr()?);
            }
            IterSource::List(values)
        };
        let t = self.next();
        if t.kind != TokenKind::Op(')') {
            return Err(self.error_at(
                &t,
                format!(
                    "FOREACH {var} in ( の中は「開始 .. 終了」か「値, 値, ...」で書き、) で閉じます（{}）",
                    describe(&t)
                ),
            ));
        }
        let t = self.next();
        if t.kind != TokenKind::Semi {
            return Err(self.error_at(&t, format!("FOREACH {var} in (...) の後に ; が必要です（{}）", describe(&t))));
        }
        self.enter()?;
        let body = self.parse_block("FOREACH", line)?;
        self.leave();
        Ok(Iterate { var, source, body, line })
    }

    /// LOOKUP / 内側 FOREACH に共通の
    /// 「キーワード データセット名 keep= where= in= key= ;」を読む（オプションは順不同）
    fn parse_source_spec(&mut self, stmt_name: &str) -> Result<Lookup, ParseError> {
        self.check_semi()?;
        let lookup_token = self.next(); // LOOKUP / FOREACH
        let dataset = self.parse_dataset()?;

        let mut lookup = Lookup {
            dataset,
            in_flag: None,
            key: Vec::new(),
            var: Vec::new(),
            var_names: Vec::new(),
            where_: None,
            order: Vec::new(),
            rows: None,
            firstrow: None,
            rows_to: None,
            approx: None,
            line: lookup_token.line,
        };

        let mut sort_at = None;
        for opt in self.parse_options()? {
            match opt.name.as_str() {
                "keep" => (lookup.var, lookup.var_names) = keep_list(opt),
                "sortkey" if stmt_name == "FOREACH" => {
                    if let Some(word) = opt.values.iter().find(|v| is_direction(v)) {
                        return Err(self.error_at(&opt.token, format!("sortkey= に {word} は書けません。いつも小さい順（古い順）に回します。列の名前だけを書きます（例: sortkey=更新日 ／ sortkey=(更新日 枝番)）")));
                    }
                    if let Some(twice) = opt.values.iter().enumerate().find(|(i, v)| opt.values[..*i].contains(v)) {
                        return Err(self.error_at(&opt.token, format!("sortkey= に「{}」が2回書かれています", twice.1)));
                    }
                    sort_at = Some(opt.token.clone());
                    lookup.order = opt.values;
                }
                "where" => lookup.where_ = opt.expr,
                "in" => lookup.in_flag = Some(self.single_value(opt)?),
                "key" => lookup.key = key_pairs(opt),
                "rows" if stmt_name == "LOOKUP" && opt.range.is_some() => {
                    return Err(self.error_at(&opt.token, "LOOKUP には rows= は書けません（LOOKUP はいつも1行です。何行目かは row=3 のように書きます。複数行は FOREACH ... rows=2..10 で回します）"));
                }
                "rows" => (lookup.rows, lookup.firstrow, lookup.rows_to) = self.row_range(opt)?,
                "row" if stmt_name != "LOOKUP" => return Err(self.firstrow_only_lookup(stmt_name, &opt)),
                "row" => lookup.firstrow = Some(self.row_value(opt)?),
                "search" => {
                    lookup.approx = Some(match opt.values.as_slice() {
                        [v] if v.eq_ignore_ascii_case("approx") => true,
                        [v] if v.eq_ignore_ascii_case("exact") => false,
                        _ => return Err(self.error_at(&opt.token, "search= には exact（全部比べる。正確）か approx（近似で探す。速い）を書きます（例: search=approx）")),
                    })
                }
                "drop" => return Err(self.error_at(&opt.token, format!("{stmt_name} に drop= は書けません。受け取る列を keep= に書きます（例: keep=(列 列)）"))),
                _ => return Err(self.unsupported_option(stmt_name, &opt)),
            }
        }

        // 順にたどりながら、どの行をどう扱うかは、中の IF に書く（条件が、並べる前と後のどちらに効くのか迷わないように。利用者の決定）
        if let (Some(at), true) = (&sort_at, lookup.where_.is_some()) {
            return Err(self.error_at(at, "FOREACH に where= と sortkey= は一緒に書けません。順に回すときは、行を選ぶ条件を FOREACH の中の IF に書きます（先に絞っておくなら、別のステップで OUTPUT したデータセットを回します。リファレンス 3.10）"));
        }
        // key= が必要かどうかはデータセットの種類で決まる（仮想データセットでは省略できる）ので、コンパイル時に確かめる
        self.check_key_duplicates(&lookup.key, &lookup_token, stmt_name)?;
        self.check_var_duplicates(&lookup.var, &lookup.var_names, &lookup_token, stmt_name)?;
        // LOOKUP は、見つかったかどうか（in=）だけを使うなら、keep= を省ける（SQL の EXISTS に当たる。利用者の決め 2026-12-28）
        if lookup.var.is_empty() && (stmt_name != "LOOKUP" || lookup.in_flag.is_none()) {
            return Err(self.error_at(&lookup_token, match stmt_name {
                "LOOKUP" => "LOOKUP には、keep=（受け取る列）か in=（見つかったかどうか）が必要です（例: keep=顧客名 ／ in=あり）".to_string(),
                _ => format!("{stmt_name} には keep= が必要です"),
            }));
        }
        Ok(lookup)
    }

    /// key= に同じ列を2回書くのはエラー（別の列を同じ変数と対応づけるのは可）
    fn check_key_duplicates(&self, key: &[KeyPair], token: &Token, stmt_name: &str) -> Result<(), ParseError> {
        for (i, k) in key.iter().enumerate() {
            if key[..i].iter().any(|p| p.column == k.column) {
                return Err(self.error_at(
                    token,
                    format!("{stmt_name} の key= に列「{}」が2回書かれています", k.column),
                ));
            }
        }
        Ok(())
    }

    /// 今のところが「CSV 'ファイル'」か（CSV という名前のデータセットは、後ろに文字列が続かない）
    fn is_csv_file(&self) -> bool {
        self.is_keyword("CSV") && matches!(self.peek_at(1).kind, TokenKind::Str(_))
    }

    /// OUTPUT CSV 'ファイル' の、ファイルの場所を確かめる
    fn csv_file(&self, t: &Token) -> Result<CsvFile, ParseError> {
        let TokenKind::Str(path) = &t.kind else { unreachable!("文字列を読んである") };
        let example = "例: OUTPUT CSV 'データ/出力/売上.csv';";
        if path.contains("://") {
            return Err(self.error_at(t, format!("OUTPUT CSV には、手元（か共有フォルダ）のファイルを書きます（S3 には書けません。{example}）")));
        }
        let extension = std::path::Path::new(path.trim()).extension().map(|e| e.to_string_lossy().to_lowercase());
        match extension.as_deref() {
            None => return Err(self.error_at(t, format!("OUTPUT CSV には、フォルダではなく、書き出すファイルの名前を拡張子まで書きます（「{path}」があります。{example}）"))),
            Some(e @ ("parquet" | "xlsx" | "xlsm" | "xls" | "ysg" | "vds" | "ysgio")) => {
                return Err(self.error_at(t, format!("OUTPUT CSV は CSV を書く文なので、.{e} のファイルには書けません（{example}）")))
            }
            Some(_) => {}
        }
        Ok(CsvFile { path: under_root(self.root.as_deref(), path.trim()), def: CsvDef::text(), encoding: CsvOutEncoding::Utf8 })
    }

    /// OUTPUT オプション... ;
    /// OUTPUT CSV 'ファイル' [encoding= delimiter= header= quote= null=] [keep=変数 | drop=変数];
    /// OUTPUT データセット [keep=変数 | drop=変数];（keep=(変数 -> 列名) で列名を付けられる）
    /// GROUPBY データセット key=変数 [sum= min= max= mean=];（リファレンス 5章）
    /// .vds の本体では OUTPUT;（1行を返す）だけ
    fn parse_output(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let output_token = self.next(); // OUTPUT / APPEND
        let line = output_token.line;
        // .vds の本体では OUTPUT;（1行を返す）だけを書ける（リファレンス 18章）
        if self.vds {
            if self.peek().kind == TokenKind::Semi {
                self.next();
                return Ok(Stmt::Output(Output { out: None, keep: Vec::new(), names: Vec::new(), drop: Vec::new(), append: false, modify_key: Vec::new(), update: false, delete: false, erase: false, insert: false, partition: Vec::new(), file: None, line }));
            }
            return Err(self.error_at(
                &output_token,
                "仮想データセットの定義の中では、OUTPUT; だけを書きます（1行を返します。データセット名・GROUPBY・keep= / drop= は書けません）",
            ));
        }

        // 出力先のデータセット名は必ず書く（「名前=」はオプションなので、データセット名ではない。リファレンス 4.5）。
        // 書き出さないときは _NULL_ と書く
        let named = matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq && !self.is_group_by();
        if !named {
            return Err(self.error_at(
                &output_token,
                "OUTPUT には、出力先のデータセット名が必要です（例: OUTPUT 結果.明細; ／ OUTPUT work.確認;）。書き出さないときは OUTPUT _NULL_; と書きます",
            ));
        }
        // OUTPUT CSV 'ファイル': ライブラリを通さずに、CSV のファイルに直接書く
        let csv_path = self.is_csv_file().then(|| {
            self.next(); // CSV
            self.next()
        });
        let out = match csv_path.as_ref().map(|t| &t.kind) {
            Some(TokenKind::Str(path)) => Some(csv_file_name(path)),
            _ => Some(self.parse_dataset()?),
        };
        // 集計は、文の頭に GROUPBY を書く（最初の言葉で、文の種類が決まるように）
        if self.is_group_by() || self.is_keyword("GROUPBY") {
            return Err(self.error_at(self.peek(), "集計して書き出すときは、文の頭に GROUPBY を書きます（例: GROUPBY 結果.月別 key=月 sum=数量;）"));
        }
        if let Some(out) = out.as_deref().filter(|o| csv_path.is_none() && bind_member(o).is_some()) {
            return Err(self.error_at(&output_token, format!("{out} {BIND_APPEND_ONLY}")));
        }
        self.row_outputs.push(output_token.clone());
        if named && matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq {
            return Err(self.error_at(
                self.peek(),
                "OUTPUT の出力先は1つだけ書きます（いくつかに出すときは、OUTPUT を出力先の数だけ書きます）",
            ));
        }

        let (mut keep, mut names, mut drop, mut partition) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut file = match &csv_path {
            Some(t) => Some(Box::new(self.csv_file(t)?)),
            None => None,
        };
        self.in_output = true;
        self.in_csv_file = file.is_some();
        let options = self.parse_options()?;
        self.in_output = false;
        self.in_csv_file = false;
        for opt in options {
            match (opt.name.as_str(), &mut file) {
                (name, Some(file)) if CSV_FILE_OPTIONS.contains(&name) => {
                    let value = opt.values.first().map_or("", String::as_str);
                    let done = if name == "encoding" { csv_out_encoding(value).map(|e| file.encoding = e) } else { set_csv_option(&mut file.def, name, value) };
                    done.map_err(|m| self.error_at(&opt.token, m))?;
                }
                (name, Some(_)) if name != "keep" && name != "drop" => {
                    return Err(self.error_at(&opt.token, format!("OUTPUT CSV に「{name}=」は書けません（書けるのは、keep=・drop=・{CSV_OUT_OPTIONS_HELP}）")));
                }
                ("keep", _) => (keep, names) = keep_list(opt),
                ("drop", _) => drop = opt.values,
                ("partition", _) => partition = self.plain_values("OUTPUT", opt)?,
                _ => return Err(self.unsupported_option("OUTPUT", &opt)),
            }
        }
        if !keep.is_empty() && !drop.is_empty() {
            return Err(self.error_at(&output_token, "OUTPUT には keep= と drop= のどちらか一方だけを書きます"));
        }
        Ok(Stmt::Output(Output { out, keep, names, drop, append: false, modify_key: Vec::new(), update: false, delete: false, erase: false, insert: false, partition, file, line }))
    }

    /// MODIFY データセット key=列 [keep=変数 ｜ drop=変数];（DB の表の、キーが合う行を変更する。リファレンス 7.5）
    /// UPDATE [drop=(列 …)];（読んでいる STREAM のデータセットの、今の行を更新する。変えるのは、ステップの中で値を入れた列。
    /// drop= は、更新しない列。どの列かは、実行のときにデータセットの列と見比べて決める（exec::set_update_columns）。リファレンス 7章）
    fn parse_update(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let token = self.next(); // UPDATE
        let line = token.line;
        const EXAMPLE: &str = "例: 状態 = '済'; UPDATE;";
        if self.vds {
            return Err(self.error_at(&token, "仮想データセットの定義の中では、UPDATE は書けません"));
        }
        if matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq {
            return Err(self.error_at(self.peek(), format!("UPDATE に、出力先は書きません（STREAM で読んでいるデータセットの、今の行を更新します。{EXAMPLE}）")));
        }
        let Some(out) = self.stream_single.clone() else {
            return Err(self.error_at(&token, "UPDATE は、STREAM で読むデータセットが1つのときだけ書けます（何個も並べて読むステップには書けません）"));
        };
        // バインド変数のデータセットを直すのは、バインド変数を変える文（LIVE; の選ぶステップにも書ける）
        if !self.bind_target(&out, &token)? {
            self.update_stmt.get_or_insert(token.clone());
        }
        self.row_outputs.push(token.clone());
        let mut drop = Vec::new();
        self.in_output = true;
        let options = self.parse_options()?;
        self.in_output = false;
        for opt in options {
            match opt.name.as_str() {
                "drop" => drop = opt.values,
                "key" => return Err(self.error_at(&opt.token, format!("UPDATE に key= は書けません（今読んでいる行を更新するので、行を決める列は要りません。{EXAMPLE}）"))),
                "keep" => return Err(self.error_at(&opt.token, format!("UPDATE に keep= は書けません（ステップの中で値を入れた列が、更新されます。更新しない列があれば、drop= に書きます。{EXAMPLE}）"))),
                _ => return Err(self.unsupported_option("UPDATE", &opt)),
            }
        }
        // どの行かを覚える行番号を送る（変える列は、実行のときに、この前に足す）
        let row = vec![crate::update::ROW_COLUMN.to_string()];
        Ok(Stmt::Output(Output { out: Some(out), keep: row.clone(), names: row, drop, append: false, modify_key: Vec::new(), update: true, delete: false, erase: false, insert: false, partition: Vec::new(), file: None, line }))
    }

    /// DELETE;（読んでいる STREAM のデータセットの、今の行を消す。リファレンス 7章）
    fn parse_delete(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let token = self.next(); // DELETE
        let line = token.line;
        if self.vds {
            return Err(self.error_at(&token, "仮想データセットの定義の中では、DELETE は書けません"));
        }
        if self.peek().kind != TokenKind::Semi {
            return Err(self.error_at(self.peek(), "DELETE には、何も付けません（STREAM で読んでいるデータセットの、今の行を消します。条件は IF 条件 THEN DELETE; と書きます。DB の表の行は ERASE 表 key=列;）"));
        }
        let Some(out) = self.stream_single.clone() else {
            return Err(self.error_at(&token, "DELETE は、STREAM で読むデータセットが1つのときだけ書けます（何個も並べて読むステップには書けません）"));
        };
        self.next(); // ;
        if !self.bind_target(&out, &token)? {
            self.update_stmt.get_or_insert(token.clone());
        }
        self.row_outputs.push(token.clone());
        // どの行かを覚える行番号だけを送る
        let row = vec![crate::update::ROW_COLUMN.to_string()];
        Ok(Stmt::Output(Output { out: Some(out), keep: row.clone(), names: row, drop: Vec::new(), append: false, modify_key: Vec::new(), update: true, delete: true, erase: false, insert: false, partition: Vec::new(), file: None, line }))
    }

    /// ERASE データセット key=列;（DB の表の、キーが合う行を消す。リファレンス 7.5）
    fn parse_erase(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let token = self.next(); // ERASE
        let line = token.line;
        const EXAMPLE: &str = "例: ERASE 置き場.受注 key=受注番号;";
        if self.vds {
            return Err(self.error_at(&token, "仮想データセットの定義の中では、ERASE は書けません"));
        }
        let out = self.parse_dataset()?;
        if is_null_output(&out) {
            return Err(self.error_at(&token, "ERASE の出力先を _NULL_ にはできません"));
        }
        if matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq {
            return Err(self.error_at(self.peek(), "ERASE の出力先は1つだけ書きます"));
        }
        self.row_outputs.push(token.clone());
        let mut key = Vec::new();
        self.in_output = true;
        let options = self.parse_options()?;
        self.in_output = false;
        for opt in options {
            match opt.name.as_str() {
                "key" => key = self.plain_values("ERASE", opt)?,
                "keep" | "drop" => return Err(self.error_at(&opt.token, format!("ERASE に {}= は書けません（行を丸ごと消すので、列は選びません。{EXAMPLE}）", opt.name))),
                _ => return Err(self.unsupported_option("ERASE", &opt)),
            }
        }
        if key.is_empty() {
            return Err(self.error_at(&token, format!("ERASE には key= が必要です（どの行を消すかを決める列。{EXAMPLE}）")));
        }
        Ok(Stmt::Output(Output { out: Some(out), keep: key.clone(), names: key.clone(), drop: Vec::new(), append: false, modify_key: key, update: false, delete: false, erase: true, insert: false, partition: Vec::new(), file: None, line }))
    }

    fn parse_modify(&mut self) -> Result<Stmt, ParseError> {
        self.check_semi()?;
        let token = self.next(); // MODIFY
        let line = token.line;
        const EXAMPLE: &str = "例: MODIFY 置き場.売上 key=受注番号 keep=(状態 金額);";
        if self.vds {
            return Err(self.error_at(&token, "仮想データセットの定義の中では、MODIFY は書けません"));
        }
        let out = self.parse_dataset()?;
        if is_null_output(&out) {
            return Err(self.error_at(&token, "MODIFY の出力先を _NULL_ にはできません"));
        }
        if self.is_group_by() || self.is_keyword("GROUPBY") {
            return Err(self.error_at(self.peek(), "MODIFY に GROUPBY は書けません（集計した結果は、いったん work に書いてから、次のステップで MODIFY します）"));
        }
        if matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq {
            return Err(self.error_at(self.peek(), "MODIFY の出力先は1つだけ書きます"));
        }
        self.row_outputs.push(token.clone());
        let (mut keep, mut names, mut drop, mut key) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        self.in_output = true;
        let options = self.parse_options()?;
        self.in_output = false;
        for opt in options {
            match opt.name.as_str() {
                "key" => key = self.plain_values("MODIFY", opt)?,
                "keep" => (keep, names) = keep_list(opt),
                "drop" => drop = opt.values,
                _ => return Err(self.unsupported_option("MODIFY", &opt)),
            }
        }
        if key.is_empty() {
            return Err(self.error_at(&token, format!("MODIFY には key= が必要です（どの行を変更するかを決める列。{EXAMPLE}）")));
        }
        if !keep.is_empty() && !drop.is_empty() {
            return Err(self.error_at(&token, "MODIFY には keep= と drop= のどちらか一方だけを書きます"));
        }
        if let Some(k) = key.iter().find(|k| drop.iter().any(|d| crate::names::same(d, k))) {
            return Err(self.error_at(&token, format!("MODIFY の key= の列「{k}」を、drop= で外すことはできません")));
        }
        // keep= を書いたときも、キーの列は送る（どの行かを決めるのに要る）
        if !keep.is_empty() {
            for k in &key {
                if !names.iter().any(|n| crate::names::same(n, k)) {
                    keep.push(k.clone());
                    names.push(k.clone());
                }
            }
        }
        Ok(Stmt::Output(Output { out: Some(out), keep, names, drop, append: false, modify_key: key, update: false, delete: false, erase: false, insert: false, partition: Vec::new(), file: None, line }))
    }

    /// 次が GROUPBY か（SQL の癖で GROUP BY と分けて書いたものも。前の文の ; を忘れたときの見分けに使う）
    fn is_group_by(&self) -> bool {
        self.is_keyword("GROUPBY") || (self.is_keyword("GROUP") && matches!(&self.peek_at(1).kind, TokenKind::Word(w) if w.eq_ignore_ascii_case("BY")))
    }

    /// GROUPBY データセット key=... [sum= min= max= mean=] ;（リファレンス 5章）。
    /// 文の頭の GROUPBY と、出力先のデータセット名を読む（後ろのオプションは parse_group_by）
    fn parse_group_by_output(&mut self) -> Result<Stmt, ParseError> {
        const EXAMPLE: &str = "例: GROUPBY 結果.月別 key=月 sum=数量;";
        self.check_semi()?;
        let token = self.next(); // GROUPBY
        if self.vds {
            return Err(self.error_at(&token, "仮想データセットの定義の中では、OUTPUT; だけを書きます（1行を返します。データセット名・GROUPBY・keep= / drop= は書けません）"));
        }
        let named = matches!(self.peek().kind, TokenKind::Word(_)) && self.peek_at(1).kind != TokenKind::Eq;
        if !named {
            return Err(self.error_at(&token, format!("GROUPBY には、出力先のデータセット名が必要です（{EXAMPLE}）")));
        }
        let out = self.parse_dataset()?;
        if is_null_output(&out) {
            return Err(self.error_at(&token, "GROUPBY の出力先を _NULL_ にはできません（集計した結果を捨てることになるため）"));
        }
        self.group_outputs += 1;
        if bind_member(&out).is_some() {
            return Err(self.error_at(&token, format!("{out} {BIND_APPEND_ONLY}")));
        }
        Ok(Stmt::GroupBy(self.parse_group_by(out, &token)?))
    }

    /// GROUPBY データセット の後ろ: key=... [sum= min= max= mean=] ;
    fn parse_group_by(&mut self, out: String, output_token: &Token) -> Result<GroupBy, ParseError> {
        let (mut key, mut aggs, mut partition) = (Vec::new(), Vec::new(), Vec::new());
        for opt in self.parse_options()? {
            match opt.name.as_str() {
                "key" => key = self.plain_values("GROUPBY", opt)?,
                "partition" => partition = self.plain_values("GROUPBY", opt)?,
                "keep" | "drop" => {
                    return Err(self.error_at(
                        &opt.token,
                        format!("GROUPBY には {}= は書けません（出力する列は key= と集計で決まります）", opt.name),
                    ))
                }
                // 件数の付いたデータをもう一度数える間違いを防ぐため、数えるのも sum= だけにする（spec §3.6）
                "count" => {
                    return Err(self.error_at(&opt.token, "GROUPBY に count= はありません。件数は、1 を入れた変数を sum= で足します（例: 件数 = 1; GROUPBY 結果.月別 key=月 sum=件数;）"))
                }
                name => match AggFunc::from_name(name) {
                    Some(f) => {
                        let items = match opt.renames {
                            Some(pairs) => pairs.into_iter().map(|(var, name)| AggItem { var, name }).collect(),
                            None => opt.values.into_iter().map(|var| AggItem { var, name: None }).collect(),
                        };
                        aggs.push((f, items))
                    }
                    None => return Err(self.unsupported_option("GROUPBY", &opt)),
                },
            }
        }
        if key.is_empty() {
            return Err(self.error_at(output_token, "GROUPBY には key= が必要です（例: GROUPBY 結果.月別 key=月 sum=数量;）"));
        }
        Ok(GroupBy { key, aggs, out, partition, line: output_token.line })
    }

    /// RECALL [key=変数] keep=変数 [in=フラグ名];（オプションは順不同。in= があれば keep= は省ける（出てきたキーかどうかだけを見る）。key= が無ければ全体で1つの値）
    fn parse_recall(&mut self) -> Result<Recall, ParseError> {
        self.check_semi()?;
        let token = self.next(); // RECALL
        let (mut key, mut var, mut in_flag, mut conflict) = (Vec::new(), Vec::new(), None, None);
        for opt in self.parse_options()? {
            match opt.name.as_str() {
                "key" => key = self.plain_values("RECALL", opt)?,
                "keep" => var = self.plain_values("RECALL", opt)?,
                "in" => in_flag = Some(self.single_value(opt)?),
                "conflict" => {
                    conflict = Some(match opt.values.as_slice() {
                        [v] if v.eq_ignore_ascii_case("error") => Conflict::Error,
                        [v] if v.eq_ignore_ascii_case("box") => Conflict::Box,
                        _ => return Err(self.error_at(&opt.token, "conflict= には error か box を書きます（例: conflict=error）")),
                    })
                }
                _ => return Err(self.unsupported_option("RECALL", &opt)),
            }
        }
        if var.is_empty() && in_flag.is_none() {
            return Err(self.error_at(&token, "RECALL には keep= か in= が必要です（例: RECALL key=顧客ID in=既出;）"));
        }
        Ok(Recall { key, var, in_flag, conflict, line: token.line })
    }

    /// データセット名を読む。keep= / where= を含むすべてのオプションは文のオプションとして書く（リファレンス 23.5）ので、
    /// データセット名の直後の ( ) はエラーにする。
    fn parse_dataset(&mut self) -> Result<String, ParseError> {
        let at = self.peek().clone();
        if self.is_csv_file() {
            return Err(self.error_at(&at, "CSV のファイルをここに直接書けるのは、OUTPUT だけです（OUTPUT CSV 'ファイル';）。読む・集計を書く・行を足すときは、フォルダを CSV・CSV_W のライブラリにして、ライブラリ名.名前 と書きます"));
        }
        let dataset = match self.quoted_dataset()? {
            Some(name) => name,
            None => {
                let name = self.expect_name("データセット名")?;
                // 名前の頭で選ぶ書き方（名前:）は、何個も読める STREAM のデータセットの並びにだけ書ける
                if name.ends_with(':') {
                    return Err(self.error_at(&at, format!("「{name}」: 名前の頭で選ぶ書き方（名前の頭:）は、STREAM のデータセットの所にだけ書けます（ここには、データセットを 1 つ書きます）")));
                }
                name
            }
        };
        let dataset = if dataset.contains('@') { self.bind_dataset_ref(&at, &dataset)? } else { dataset };
        if self.peek().kind == TokenKind::Op('(') {
            return Err(self.error_at(
                self.peek(),
                "データセット名の後に ( ) は書けません。keep= / where= も文のオプションとして書きます（例: LOOKUP 顧客マスタ keep=顧客名 key=顧客ID;）",
            ));
        }
        Ok(dataset)
    }

    /// 文のオプションを ; まで読む（; も読み進める）
    fn parse_options(&mut self) -> Result<Vec<Opt>, ParseError> {
        let opts = self.parse_option_list(&TokenKind::Semi)?;
        self.expect_semi()?;
        Ok(opts)
    }

    /// 「名前=値...」の並びを end の直前まで読む（end は読み進めない）。
    /// オプション名は小文字にそろえる。同じオプションの2回指定や、値の無いオプションはエラー。
    fn parse_option_list(&mut self, end: &TokenKind) -> Result<Vec<Opt>, ParseError> {
        let mut opts: Vec<Opt> = Vec::new();
        while self.peek().kind != *end {
            let token = self.peek().clone();
            if self.is_group_by() {
                return Err(self.error_at(&token, "GROUPBY は、文の頭に書きます（例: GROUPBY 結果.月別 key=月 sum=数量;）"));
            }
            // オプションの値の終わりは決まっているので、次の行の頭にオプションでない語があれば ; の書き忘れ
            if self.starts_next_line() && self.peek_at(1).kind != TokenKind::Eq {
                return Err(self.missing_semi_after(opts.last()));
            }
            let name = self.expect_name("オプション（key= など）")?.to_ascii_lowercase();
            if self.peek().kind != TokenKind::Eq {
                return Err(self.error_at(
                    &token,
                    format!("「{name}」の後に = が必要です（オプションは key=列名 のように書きます）"),
                ));
            }
            self.next(); // =
            if opts.iter().any(|o| o.name == name) {
                return Err(self.error_at(&token, format!("{name}= が2回指定されています")));
            }
            if name == "where" {
                // where=(条件): 条件の中に = を書けるよう、必ず ( ) で囲む
                if self.peek().kind != TokenKind::Op('(') {
                    return Err(self.error_at(
                        self.peek(),
                        "where= の条件は ( ) で囲んでください（例: where=(売上 >= 1000)）",
                    ));
                }
                let expr = self.parse_unary()?; // ( 式 ) を読む
                opts.push(Opt { name, token, values: Vec::new(), expr: Some(expr), pairs: None, renames: None, range: None });
                continue;
            }
            if name == "rows" || name == "row" || name == "version" {
                // rows=n / row=n: 整数・変数の名前・( 式 )（spec §3A）。version=n / version=last
                if !matches!(self.peek().kind, TokenKind::Word(_) | TokenKind::Op('(')) {
                    let what = if name == "version" { "版の番号か last を" } else { "行の数を整数か変数の名前で" };
                    return Err(self.error_at(&token, format!("{name}= には、{what}書きます（例: {name}=3）")));
                }
                let expr = self.parse_unary()?;
                // rows=2..10（2 行目から 10 行目まで）／ rows=2..（最後まで。次のオプションの名前= か ; が来たら、終わりは無い）
                let mut range = None;
                if name == "rows" && self.peek().kind == TokenKind::DotDot {
                    self.next();
                    let open = match self.peek().kind {
                        TokenKind::Word(_) => self.peek_at(1).kind == TokenKind::Eq,
                        TokenKind::Op('(') => false,
                        TokenKind::Semi => true,
                        _ => return Err(self.error_at(&token, "rows= の .. の後には、終わりの行を整数か変数の名前で書きます（例: rows=2..10。最後までなら rows=2..）")),
                    };
                    range = Some(if open { None } else { Some(self.parse_unary()?) });
                }
                opts.push(Opt { name, token, values: Vec::new(), expr: Some(expr), pairs: None, renames: None, range });
                continue;
            }
            if name == "key" && self.peek().kind == TokenKind::Op('(') {
                let pairs = self.parse_key_pairs()?;
                opts.push(Opt { name, token, values: Vec::new(), expr: None, pairs: Some(pairs), renames: None, range: None });
                continue;
            }
            if (name == "keep" || AggFunc::from_name(&name).is_some()) && self.peek().kind == TokenKind::Op('(') {
                let renames = self.parse_renames(&name)?;
                opts.push(Opt { name, token, values: Vec::new(), expr: None, pairs: None, renames: Some(renames), range: None });
                continue;
            }
            let values = match (&self.peek().kind, self.in_csv_file && CSV_FILE_OPTIONS.contains(&name.as_str())) {
                (TokenKind::Str(s), true) => {
                    let value = s.clone();
                    self.next();
                    vec![value]
                }
                _ => self.parse_values(&name, &token)?,
            };
            opts.push(Opt { name, token, values, expr: None, pairs: None, renames: None, range: None });
        }
        Ok(opts)
    }

    /// key=( 変数 -> 列  定数 -> 列  列 ... ) の ( ) を読む。
    /// 「変数 -> 列」は名前の違う変数との対応づけ、「定数 -> 列」は定数との一致、「列」だけなら同じ名前の変数。
    /// 矢印は keep= と同じ「元 -> 先」の向き（変数・定数の値で、データの列を探す。仮想データセットなら引数に渡す）
    fn parse_key_pairs(&mut self) -> Result<Vec<KeyPair>, ParseError> {
        let open = self.next(); // (
        let mut pairs = Vec::new();
        while self.peek().kind != TokenKind::Op(')') {
            self.check_paren("key", &open)?;
            let t = self.peek().clone();
            // 定数で始まれば「定数 -> 列」
            let constant = match &t.kind {
                TokenKind::Word(w) if !w.starts_with(|c: char| c.is_ascii_digit()) => None,
                TokenKind::Word(_) | TokenKind::Str(_) | TokenKind::Date(_) | TokenKind::DateTime(_) | TokenKind::Op('-') => {
                    let e = self.parse_unary()?;
                    let is_const = match &e {
                        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Date(_) | Expr::DateTime(_) => true,
                        Expr::Neg(inner) => matches!(**inner, Expr::Int(_) | Expr::Float(_)),
                        _ => false,
                    };
                    if !is_const {
                        return Err(self.error_at(&t, format!("key=( ) の中には「変数 -> 列」「定数 -> 列」「列」を書きます（{}）", describe(&t))));
                    }
                    Some(e)
                }
                _ => None,
            };
            if let Some(e) = constant {
                if self.arrow() != Some(Arrow::Right) {
                    return Err(self.error_at(self.peek(), format!("key= の定数の後に「-> 列」が必要です（定数の値で、データの列を探します。例: key=(定数 -> 列)。{}）", describe(self.peek()))));
                }
                self.next(); // -
                self.next(); // >
                let column = self.expect_name("key= の「->」の後の列名")?;
                pairs.push(KeyPair { column, value: KeyValue::Const(e) });
                continue;
            }
            let name = self.expect_name("key= の列名")?;
            // 逆向きと = は書き方を示す
            match self.arrow() {
                Some(Arrow::Left) => {
                    return Err(self.error_at(
                        self.peek(),
                        format!("key= は「変数 -> 列」の向きで書きます（変数の値で、データの列を探します。例: key=(変数 -> {name})）"),
                    ))
                }
                None if self.peek().kind == TokenKind::Eq => {
                    return Err(self.error_at(
                        self.peek(),
                        format!("key=( ) の中は「変数 -> 列」と書きます（変数の値で、データの列を探します。例: key=(変数 -> {name})）"),
                    ))
                }
                _ => {}
            }
            let (column, value) = if self.arrow() == Some(Arrow::Right) {
                self.next(); // -
                self.next(); // >
                let after = self.peek().clone();
                if !matches!(&after.kind, TokenKind::Word(w) if !w.starts_with(|c: char| c.is_ascii_digit())) {
                    return Err(self.error_at(&after, format!("key= の「{name} ->」の後に列名が必要です（{}）", describe(&after))));
                }
                (self.expect_name("列名")?, KeyValue::Var(name))
            } else {
                (name.clone(), KeyValue::Var(name))
            };
            pairs.push(KeyPair { column, value });
        }
        self.next(); // )
        if pairs.is_empty() {
            return Err(self.error_at(&open, "key=( ) の中に列がありません"));
        }
        Ok(pairs)
    }

    /// keep=( 列 -> 変数  列 ... ) の ( ) を読む。「列 -> 変数」は参照データの列を別の名前の変数に入れる、「列」だけなら同じ名前。
    /// 集計（mean=(変数 -> 列名)）も同じ形
    fn parse_renames(&mut self, opt: &str) -> Result<Vec<(String, Option<String>)>, ParseError> {
        // (元の名前, 付ける名前, 付ける名前の意味)
        let input = opt == "keep" && !self.in_output;
        let (from, to, meaning) = match (opt, input) {
            (_, true) => ("列", "変数", "データの列の値が、変数に入ります"),
            ("keep", _) => ("変数", "列名", "書き出すときに、その列名を付けます"),
            _ => ("変数", "列名", "集計の結果に、その列名を付けます"),
        };
        let open = self.next(); // (
        let mut pairs = Vec::new();
        while self.peek().kind != TokenKind::Op(')') {
            self.check_paren(opt, &open)?;
            let column = self.expect_name(&format!("{opt}= の{from}名"))?;
            // 「列 -> 変数」: 列の値が変数に入る。逆向きと = は書き方を示す
            match self.arrow() {
                Some(Arrow::Left) => {
                    return Err(self.error_at(
                        self.peek(),
                        format!("{opt}= は「{from} -> {to}」の向きで書きます（{meaning}。例: {opt}=({column} -> {to})）"),
                    ))
                }
                None if self.peek().kind == TokenKind::Eq => {
                    return Err(self.error_at(
                        self.peek(),
                        format!("{opt}=( ) の中は「{from} -> {to}」と書きます（{meaning}。例: {opt}=({column} -> {to})）"),
                    ))
                }
                _ => {}
            }
            let name = if self.arrow() == Some(Arrow::Right) {
                self.next(); // -
                self.next(); // >
                let t = self.peek().clone();
                match &t.kind {
                    TokenKind::Word(w) if !w.starts_with(|c: char| c.is_ascii_digit()) => Some(self.expect_name(to)?),
                    _ => {
                        return Err(self.error_at(
                            &t,
                            format!("{opt}= の「{column} ->」の後に、{}が必要です（{}）", if input { "受け取る変数の名前" } else { "出力の列名" }, describe(&t)),
                        ))
                    }
                }
            } else {
                None
            };
            pairs.push((column, name));
        }
        self.next(); // )
        if pairs.is_empty() {
            return Err(self.error_at(&open, format!("{opt}=( ) の中に{from}がありません")));
        }
        Ok(pairs)
    }

    /// 次の2つのトークンが、すき間なく続く矢印（<- か ->）か。key=( )・keep=( ) の中でだけ使う
    /// （式の中の「x<-1」は x < -1 のまま）
    fn arrow(&self) -> Option<Arrow> {
        let (a, b) = (self.peek(), self.peek_at(1));
        if (b.line, b.col) != (a.line, a.col + 1) {
            return None;
        }
        match (&a.kind, &b.kind) {
            (TokenKind::Lt, TokenKind::Op('-')) => Some(Arrow::Left),
            (TokenKind::Op('-'), TokenKind::Gt) => Some(Arrow::Right),
            _ => None,
        }
    }

    /// keep= の付け替えで、2つの列を同じ変数に入れようとしていないか確かめる（列の重複はコンパイル時に確かめる）
    fn check_var_duplicates(&self, var: &[String], names: &[String], token: &Token, stmt_name: &str) -> Result<(), ParseError> {
        for i in 0..var.len() {
            if names[..i].iter().any(|n| crate::names::same(n, &names[i])) && !var[..i].contains(&var[i]) {
                return Err(self.error_at(token, format!("{stmt_name} の keep= で、変数「{}」に2つの列を入れようとしています", names[i])));
            }
        }
        Ok(())
    }

    /// 変数の名前だけを並べるオプション（GROUPBY・RECALL の key= / keep=）の値。<- や -> の対応づけは書けない
    fn plain_values(&self, stmt: &str, opt: Opt) -> Result<Vec<String>, ParseError> {
        let error = |arrow| Err(self.error_at(&opt.token, format!("{stmt} の {0}= には {arrow} を書けません（変数の名前だけを書きます。例: {0}=(a b)）", opt.name)));
        if let Some(pairs) = &opt.pairs {
            let columns: Vec<String> = pairs.iter().map(|p| p.column.clone()).collect();
            let plain = pairs.iter().all(|p| p.value == KeyValue::Var(p.column.clone()));
            return if plain { Ok(columns) } else { error("->") };
        }
        let (columns, names) = keep_list(opt.clone());
        if columns == names { Ok(columns) } else { error("->") }
    }

    /// 値を1つだけ取るオプション（in= / out= など）の値を取り出す
    fn single_value(&self, opt: Opt) -> Result<String, ParseError> {
        if opt.values.len() != 1 {
            return Err(self.error_at(
                &opt.token,
                format!("{}= には名前を1つだけ指定してください", opt.name),
            ));
        }
        Ok(opt.values.into_iter().next().unwrap())
    }

    /// rows=n / row=n の式（spec §3A）
    fn row_value(&self, opt: Opt) -> Result<Expr, ParseError> {
        opt.expr.ok_or_else(|| self.error_at(&opt.token, format!("{}= の値がありません", opt.name)))
    }

    /// rows= の値を (行数, 始まりの行, 終わりの行) にする: rows=10 なら行数だけ、rows=2..10 なら始まりと終わり、rows=2.. なら始まりだけ
    #[allow(clippy::type_complexity)]
    fn row_range(&self, mut opt: Opt) -> Result<(Option<Expr>, Option<Expr>, Option<Expr>), ParseError> {
        let range = opt.range.take();
        let value = self.row_value(opt)?;
        Ok(match range {
            None => (Some(value), None, None),
            Some(to) => (None, Some(value), to),
        })
    }

    /// row= を書けるのは LOOKUP だけ（STREAM・FOREACH は、rows= に範囲を書く）
    fn firstrow_only_lookup(&self, stmt: &str, opt: &Opt) -> ParseError {
        self.error_at(&opt.token, format!("row= を書けるのは LOOKUP だけです。{stmt} では、rows=10（10 行）や rows=2..10（2 行目から 10 行目まで）のように、rows= に書きます"))
    }

    fn unsupported_option(&self, stmt: &str, opt: &Opt) -> ParseError {
        if opt.name == "sortkey" {
            return self.error_at(&opt.token, NO_SORT);
        }
        self.error_at(&opt.token, format!("{stmt} のオプション {}= には対応していません", opt.name))
    }

    /// オプションの値を読む: 1つならそのまま、2つ以上なら ( ) で囲む
    fn parse_values(&mut self, name: &str, token: &Token) -> Result<Vec<String>, ParseError> {
        if self.peek().kind == TokenKind::Op('(') {
            let open = self.next();
            let mut values = Vec::new();
            while self.peek().kind != TokenKind::Op(')') {
                self.check_paren(name, &open)?;
                values.push(self.expect_name(&format!("{name}=( ) の中には名前"))?);
            }
            self.next(); // )
            if values.is_empty() {
                return Err(self.error_at(&open, format!("{name}=( ) の中に名前がありません")));
            }
            return Ok(values);
        }
        let mut values = Vec::new();
        // 次のオプションの始まり（名前=）・GROUPBY・次の行に来たら終わり
        while let (TokenKind::Word(w), false) = (&self.peek().kind, self.peek_at(1).kind == TokenKind::Eq || self.is_group_by()) {
            if !values.is_empty() && self.starts_next_line() {
                break;
            }
            values.push(w.clone());
            self.next();
        }
        if values.is_empty() {
            return Err(self.error_at(token, format!("{name}= の値がありません")));
        }
        // sortkey=desc 列 は、向きは書けないと案内する（parse_source_spec）
        if is_list_option(name) && values.len() > 1 && !(name == "sortkey" && is_direction(&values[0])) {
            return Err(self.error_at(token, format!("{name}= に2つ以上書くときは ( ) で囲みます（例: {name}=({})）", values.join(" "))));
        }
        Ok(values)
    }

    /// 今のトークンが、前のトークンより後ろの行にある語か
    fn starts_next_line(&self) -> bool {
        self.pos > 0 && matches!(self.peek().kind, TokenKind::Word(_)) && self.peek().line > self.tokens[self.pos - 1].line
    }

    /// 次の行の頭に、オプションでない語がある: ; の書き忘れ。名前の並びを ( ) なしで続けたのかもしれなければ、その書き方も添える
    fn missing_semi_after(&self, last: Option<&Opt>) -> ParseError {
        let mut e = self.missing_semi(self.pos);
        let TokenKind::Word(w) = &self.peek().kind else { return e };
        let statement = crate::language::KEYWORDS.iter().any(|k| k.eq_ignore_ascii_case(w));
        if let Some(o) = last.filter(|o| is_list_option(&o.name) && o.pairs.is_none() && o.renames.is_none() && !statement) {
            e.message += &format!("。{}= に2つ以上書くなら ( ) で囲みます（例: {}=({} {w})）", o.name, o.name, o.values.join(" "));
        }
        e
    }

    /// 名前=( ) の中の、次の名前の手前で: ) が無いまま文や次のオプションに進んでいないか、, で区切っていないかを確かめる
    fn check_paren(&self, name: &str, open: &Token) -> Result<(), ParseError> {
        match &self.peek().kind {
            TokenKind::Eof | TokenKind::Semi => {}
            TokenKind::Word(w) if self.peek_at(1).kind == TokenKind::Eq && is_option(w) => {}
            TokenKind::Comma => return Err(self.error_at(self.peek(), format!("{name}=( ) の中は、, を書かずに空白で区切ります（例: {name}=(a b)）"))),
            _ => return Ok(()),
        }
        Err(self.error_at(open, format!("{name}=( に対応する ) がありません")))
    }
}

/// key=( )・keep=( ) の中の矢印（値の流れる向き。spec §3.3）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arrow {
    /// <-（今は使わない向き。書かれたら、正しい向きを案内する）
    Left,
    /// ->（元 -> 先。keep= は列の値が変数に入る、key= は変数・定数の値で列を探す・引数に渡す。集計では、結果に列名を付ける）
    Right,
}

/// 読み取ったオプション1つ分
#[derive(Clone)]
struct Opt {
    /// オプション名（小文字にそろえたもの）
    name: String,
    /// オプション名のトークン（エラー位置の表示用）
    token: Token,
    values: Vec<String>,
    /// where=( ) の条件式（where= のときだけ Some）
    expr: Option<Expr>,
    /// key=( ) の対応づけ（key=( ) の形のときだけ Some）
    pairs: Option<Vec<KeyPair>>,
    /// keep=( ) の (列, 変数) の並び（keep=( ) と、集計の ( ) の形のときだけ Some。-> が無ければ None）
    renames: Option<Vec<(String, Option<String>)>>,
    /// rows=2..10 の終わり（範囲の形のときだけ Some。始まりは expr。rows=2.. なら Some(None)）
    range: Option<Option<Expr>>,
}

/// keep= オプションの値を (列の並び, PDV の変数名の並び) にする（keep=列 なら同じ名前、keep=( ) ならその付け替え）
fn keep_list(opt: Opt) -> (Vec<String>, Vec<String>) {
    match opt.renames {
        Some(pairs) => pairs.into_iter().map(|(column, name)| (column.clone(), name.unwrap_or(column))).unzip(),
        None => (opt.values.clone(), opt.values),
    }
}

/// key= オプションの値を KeyPair の並びにする（key=列 なら同じ名前の変数、key=( ) ならその対応づけ）
fn key_pairs(opt: Opt) -> Vec<KeyPair> {
    match opt.pairs {
        Some(pairs) => pairs,
        None => opt.values.iter().map(|v| KeyPair::same(v)).collect(),
    }
}

/// FOREACH のほかの文に sortkey= と書いたときの案内
const NO_SORT: &str = "sortkey= を書けるのは、Parquet などのデータセットを回す FOREACH だけです（回す順番）。1つのキーに何行もあって、どの行を使うかを決めるときは、LOOKUP ではなく FOREACH で回して、中の IF で選びます。いちばん新しい行なら、先に GROUPBY で key= ごとの max= を求め、その値も key= に書いて LOOKUP で引けます（リファレンス 3章）";

/// 並べる向きの語か（sortkey= には書けない）
fn is_direction(word: &str) -> bool {
    word.eq_ignore_ascii_case("desc") || word.eq_ignore_ascii_case("asc")
}

// ---------------------------------------------------------------------------
// ユーザ仮想データセット（.vds ファイル。リファレンス 18章）
// ---------------------------------------------------------------------------

/// .vds の定義1つ（DATASET ... END;）
#[derive(Debug, Clone, PartialEq)]
pub struct VdsDef {
    /// key=: 引数（論理表に横付けされる列）
    pub keys: Vec<VdsColumn>,
    /// keep=: 本体が作る列
    pub vars: Vec<String>,
    pub body: Vec<Stmt>,
    /// DATASET の行番号
    pub line: usize,
}

/// 定義の中だけで見える自動変数（エンジンが 0, 1, 2, ... と数える増分。spec §3A）
pub const STEP_VAR: &str = "_STEP_";

/// 名前と型を宣言した列（key=）
#[derive(Debug, Clone, PartialEq)]
pub struct VdsColumn {
    pub name: String,
    pub ty: VdsType,
    /// デフォルト値（key=(名前 型 = 定数)。spec §3A.5）。定数かどうかはコンパイルで確かめる
    pub default: Option<Expr>,
}

/// ヘッダに書く型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VdsType {
    Int,
    Float,
    Str,
    Bool,
    Date,
}

impl VdsType {
    /// 型の名前（英語・日本語のどちらでもよい。英語は大文字小文字を区別しない）
    fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "int" | "整数" => VdsType::Int,
            "float" | "実数" => VdsType::Float,
            "str" | "文字列" => VdsType::Str,
            "bool" | "真偽値" => VdsType::Bool,
            "date" | "日付" => VdsType::Date,
            _ => return None,
        })
    }

    pub fn label(self) -> &'static str {
        match self {
            VdsType::Int => "整数",
            VdsType::Float => "実数",
            VdsType::Str => "文字列",
            VdsType::Bool => "真偽値",
            VdsType::Date => "日付",
        }
    }
}

/// .vds ファイルを読む（DATASET ... END; を1つ以上）
pub fn parse_vds(src: &str) -> Result<Vec<VdsDef>, ParseError> {
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    let mut p = Parser { tokens: tokenize(src)?, pos: 0, root: None, in_csv_file: false, vds: true, depth: 0, else_ifs: 0, ops: 0, live: None, update_stmt: None, append_target: None, row_outputs: Vec::new(), group_outputs: 0, in_output: false, suspects: Vec::new(), binds: Vec::new(), stream_single: None };
    let mut defs = Vec::new();
    while p.peek().kind != TokenKind::Eof {
        defs.push(p.parse_vds_def().map_err(|e| p.explain(e))?);
    }
    if defs.is_empty() {
        return Err(p.error_at(p.peek(), "DATASET ... END; の定義がありません"));
    }
    Ok(defs)
}

impl Parser {
    /// DATASET key=(名前 型 ...) keep=(名前 ...); 文... END;
    fn parse_vds_def(&mut self) -> Result<VdsDef, ParseError> {
        let head = self.peek().clone();
        self.expect_keyword("DATASET")?;
        let (mut keys, mut vars): (Vec<VdsColumn>, Vec<String>) = (Vec::new(), Vec::new());
        let mut seen: Vec<String> = Vec::new();
        while self.peek().kind != TokenKind::Semi {
            let token = self.peek().clone();
            let name = self.expect_name("オプション（key= / keep=）")?.to_ascii_lowercase();
            if self.peek().kind != TokenKind::Eq {
                return Err(self.error_at(&token, format!("「{name}」の後に = が必要です（例: key=(基準日 date)）")));
            }
            self.next(); // =
            if seen.contains(&name) {
                return Err(self.error_at(&token, format!("{name}= が2回指定されています")));
            }
            seen.push(name.clone());
            match name.as_str() {
                "key" => keys = self.parse_vds_columns("key")?,
                "keep" => vars = self.parse_vds_vars()?,
                _ => {
                    return Err(self.error_at(
                        &token,
                        format!("DATASET のオプション {name}= には対応していません（key= / keep= が書けます）"),
                    ))
                }
            }
        }
        self.expect_semi()?;
        if vars.is_empty() {
            return Err(self.error_at(&head, "DATASET には keep=(列名 ...) が必要です（本体で作って返す列）"));
        }
        // 名前の重複
        let mut names: Vec<&str> = Vec::new();
        for name in keys.iter().map(|c| c.name.as_str()).chain(vars.iter().map(String::as_str)) {
            if name.eq_ignore_ascii_case(STEP_VAR) {
                return Err(self.error_at(&head, format!("{STEP_VAR} はエンジンが数える増分の名前なので、key= / keep= には書けません")));
            }
            if names.iter().any(|n| crate::names::same(n, name)) {
                return Err(self.error_at(
                    &head,
                    format!("列「{name}」が2回宣言されています（key= の列は自動で結果の列になるので、keep= には書きません）"),
                ));
            }
            names.push(name);
        }

        let body = self.parse_block("DATASET", head.line)?;
        Ok(VdsDef { keys, vars, body, line: head.line })
    }

    /// key=( 名前 型 ... )
    fn parse_vds_columns(&mut self, opt: &str) -> Result<Vec<VdsColumn>, ParseError> {
        if self.peek().kind != TokenKind::Op('(') {
            return Err(self.error_at(self.peek(), format!("{opt}= は ( ) で囲んで「名前 型」を並べます（例: {opt}=(日付 date)）")));
        }
        let open = self.next();
        let mut cols = Vec::new();
        while self.peek().kind != TokenKind::Op(')') {
            if self.peek().kind == TokenKind::Eof {
                return Err(self.error_at(&open, format!("{opt}=( に対応する ) がありません")));
            }
            let name = self.expect_name(&format!("{opt}= の列名"))?;
            let t = self.peek().clone();
            let ty = match &t.kind {
                TokenKind::Word(w) => VdsType::from_name(w),
                _ => None,
            }
            .ok_or_else(|| {
                self.error_at(
                    &t,
                    format!("{opt}= の「{name}」の後に型が必要です（int / float / str / bool / date、または 整数 / 実数 / 文字列 / 真偽値 / 日付）（{}）", describe(&t)),
                )
            })?;
            self.next();
            // デフォルト値（名前 型 = 定数）
            let default = if self.peek().kind == TokenKind::Eq {
                self.next();
                Some(self.parse_expr()?)
            } else {
                None
            };
            cols.push(VdsColumn { name, ty, default });
        }
        self.next(); // )
        if cols.is_empty() {
            return Err(self.error_at(&open, format!("{opt}=( ) の中に列がありません")));
        }
        Ok(cols)
    }

    /// keep=名前 / keep=( 名前 ... )
    fn parse_vds_vars(&mut self) -> Result<Vec<String>, ParseError> {
        let token = self.tokens[self.pos - 2].clone(); // keep
        self.parse_values("keep", &token)
    }
}

/// エラーメッセージ用に、トークンを説明する文字列
fn describe(t: &Token) -> String {
    match &t.kind {
        TokenKind::Word(w) => format!("「{w}」があります"),
        TokenKind::Eq => "「=」があります".into(),
        TokenKind::Semi => "「;」があります".into(),
        TokenKind::Comma => "「,」があります".into(),
        TokenKind::DotDot => "「..」があります".into(),
        TokenKind::Str(s) => format!("文字列「{s}」があります"),
        TokenKind::Date(d) => format!("日付の定数「'{}'d」があります", date::format_ymd(*d)),
        TokenKind::DateTime(t) => format!("日時の定数「'{}'dt」があります", date::format_datetime(*t)),
        TokenKind::Op(c) => format!("「{c}」があります"),
        TokenKind::PlusPlus => "「++」があります".into(),
        TokenKind::PlusEq => "「+=」があります".into(),
        TokenKind::Concat => "「||」があります".into(),
        TokenKind::Ne => "「^=」があります".into(),
        TokenKind::Lt => "「<」があります".into(),
        TokenKind::Le => "「<=」があります".into(),
        TokenKind::Gt => "「>」があります".into(),
        TokenKind::Ge => "「>=」があります".into(),
        TokenKind::Eof => "ファイルが終わっています".into(),
    }
}

// ---------------------------------------------------------------------------
// テスト
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// CSV の読み方と書き方（CSV ／ CSV_W の文）

/// CSV の列の型
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CsvType {
    Str,
    Int,
    Float,
    Bool,
    Date,
    DateTime,
}

impl CsvType {
    /// 型の名前（英語・日本語のどちらでもよい。英語は大文字小文字を区別しない）
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name.to_ascii_lowercase().as_str() {
            "str" | "文字列" => CsvType::Str,
            "int" | "整数" => CsvType::Int,
            "float" | "実数" => CsvType::Float,
            "bool" | "真偽値" => CsvType::Bool,
            "date" | "日付" => CsvType::Date,
            "datetime" | "日時" => CsvType::DateTime,
            _ => return None,
        })
    }

    pub fn label(&self) -> &'static str {
        match self {
            CsvType::Str => "文字列",
            CsvType::Int => "整数",
            CsvType::Float => "実数",
            CsvType::Bool => "真偽値",
            CsvType::Date => "日付",
            CsvType::DateTime => "日時",
        }
    }
}

/// CSV の文字コード
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CsvEncoding {
    /// UTF-8 として読めなければ CP932 として読む
    Auto,
    Utf8,
    /// Shift_JIS（Windows の CP932）
    Sjis,
}

/// CSV の列の宣言（名前 型 ['書式'];）
#[derive(Debug, Clone, PartialEq)]
pub struct CsvColumn {
    pub name: String,
    pub ty: CsvType,
    /// 日付・日時の書式（'%Y/%m/%d' など）
    pub format: Option<String>,
    pub line: usize,
}

/// CSV の列の決め方（CSV の parser=。リファレンス 14章）
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum CsvParser {
    /// 列に分けて、型を先頭の行から推測する（parser=auto）
    Auto,
    /// 列に分けて、どの列も文字列として読む（parser=text。省略時）
    #[default]
    Text,
    /// 列に分けずに、1行を丸ごと 1 つの文字列の列（line）として読む（parser=self）
    Whole,
}

/// CSV の読み方（CSV のオプション。リファレンス 14章）
#[derive(Debug, Clone, PartialEq)]
pub struct CsvDef {
    /// parser=（列の決め方）
    pub parser: CsvParser,
    pub encoding: CsvEncoding,
    /// start=（データ（見出しがあれば見出し）が始まる行。1 から）
    pub start: usize,
    pub header: bool,
    pub delimiter: u8,
    pub quote: u8,
    /// null=（空の欄のほかに NULL とみなす文字）
    pub null: Option<String>,
    /// 読む列（CSV では、読むときに見出しから決める。全部文字列）
    pub columns: Vec<CsvColumn>,
    /// rownum=（行番号を入れる列の名前。STREAM に rownum= を書いたステップが、読むときに入れる）
    pub rownum: Option<String>,
    /// filter=（データセットにするファイルの名前の形。「名前の形.拡張子」。無ければ *.csv。リファレンス 14.3）
    pub filter: Option<String>,
    /// EXCEL のライブラリなら、読むシート（かテーブル）。CSV の場所は、Excel のファイル（src/excel.rs）
    pub excel: Option<crate::excel::Source>,
}

/// EXCEL に書けるオプションの案内
pub(crate) const EXCEL_OPTIONS_HELP: &str = "parser=text / auto・start=読み始める行・null=NULL とみなす文字・filter='名前の形'";

/// CSV に書けるオプションの案内
pub(crate) const CSV_OPTIONS_HELP: &str = "parser=text / auto / self・delimiter=区切り・header=no・start=行番号・quote=引用符・null=NULL とみなす文字・filter='名前の形.拡張子'";

/// CSV_W に書けるオプションの案内
pub(crate) const CSV_OUT_OPTIONS_HELP: &str = "encoding=utf8 / utf8_bom / sjis・delimiter=区切り・header=no・quote=引用符・null=NULL のときに書く文字";

/// encoding= の値（書くときの文字コード）
pub(crate) fn csv_out_encoding(value: &str) -> Result<CsvOutEncoding, String> {
    match value.to_ascii_lowercase().replace(['-', '_'], "").as_str() {
        "utf8" => Ok(CsvOutEncoding::Utf8),
        "utf8bom" => Ok(CsvOutEncoding::Utf8Bom),
        "sjis" | "shiftjis" | "cp932" => Ok(CsvOutEncoding::Sjis),
        _ => Err(format!("encoding= には utf8 / utf8_bom（Excel で開ける UTF-8）/ sjis（Shift_JIS）を書きます（「{value}」があります）")),
    }
}

/// CSV のオプションの並び（名前, 値）から、CSV の読み方を作る（エディタの「インポート設定の追加」の、見た目の確かめ用）
pub fn csv_def(options: &[(String, String)]) -> Result<CsvDef, String> {
    let mut def = CsvDef::text();
    for (name, value) in options {
        set_csv_option(&mut def, &name.to_ascii_lowercase(), value)?;
    }
    Ok(def)
}

/// CSV のオプション 1 つ（name=value）を、読み方 def に入れる。構文解析と、エディタの言語サービスの両方が使う
pub(crate) fn set_csv_option(def: &mut CsvDef, name: &str, value: &str) -> Result<(), String> {
    let one = |example: &str| match value.as_bytes() {
        [b] => Ok(*b),
        _ => Err(format!("{name}= には半角の 1 文字を書きます（例: {example}。「{value}」があります）")),
    };
    match name {
        "parser" if value.eq_ignore_ascii_case("auto") => def.parser = CsvParser::Auto,
        "parser" if value.eq_ignore_ascii_case("text") => def.parser = CsvParser::Text,
        "parser" if value.eq_ignore_ascii_case("self") => def.parser = CsvParser::Whole,
        "parser" => return Err(format!("parser= には text（どの列も文字列。省略時）/ auto（型を推測する）/ self（1行を丸ごと 1 つの文字列）を書きます（「{value}」があります）")),
        "delimiter" if value.eq_ignore_ascii_case("tab") => def.delimiter = b'\t',
        "delimiter" => def.delimiter = one("delimiter=';' / delimiter=tab")?,
        "quote" => def.quote = one("quote=\"'\"")?,
        "header" if value.eq_ignore_ascii_case("no") => def.header = false,
        "header" if value.eq_ignore_ascii_case("yes") => def.header = true,
        "header" => return Err(format!("header= には yes / no を書きます（見出しの行が無い CSV は header=no。「{value}」があります）")),
        "start" => match value.parse::<usize>() {
            Ok(n) if n >= 1 => def.start = n,
            _ => return Err(format!("start= には 1 以上の行番号を書きます（例: start=3。「{value}」があります）")),
        },
        "null" => def.null = Some(value.to_string()),
        // filter='名前の形.拡張子'（* は何文字でも、? は 1 文字。拡張子には * も ? も書けない＝同じ名前のデータセットが 2 つできない）
        "filter" => {
            let ok = value.rsplit_once('.').is_some_and(|(name, ext)| !name.is_empty() && !name.contains(['/', '\\']) && !ext.is_empty() && ext.chars().all(char::is_alphanumeric));
            if !ok {
                return Err(format!("filter= には「名前の形.拡張子」を書きます（例: filter='*.txt'・filter='売上_*.csv'。* は何文字でも、? は 1 文字。拡張子に * と ? は書けません。「{value}」があります）"));
            }
            def.filter = Some(value.to_string());
        }
        _ => return Err(format!("CSV の文に「{name}=」は書けません（書けるのは、{CSV_OPTIONS_HELP}）")),
    }
    Ok(())
}

/// 名前の形 pattern（* は何文字でも、? は 1 文字）に、名前 name が合うか。大文字と小文字は区別しない
fn glob_match(pattern: &str, name: &str) -> bool {
    fn glob(p: &[char], s: &[char]) -> bool {
        match p.split_first() {
            None => s.is_empty(),
            Some(('*', rest)) => (0..=s.len()).any(|i| glob(rest, &s[i..])),
            Some((c, rest)) => s.split_first().is_some_and(|(d, more)| (*c == '?' || c == d) && glob(rest, more)),
        }
    }
    glob(&pattern.to_lowercase().chars().collect::<Vec<_>>(), &name.to_lowercase().chars().collect::<Vec<_>>())
}

impl CsvDef {
    /// データセットにするファイルの拡張子（filter= が無ければ csv）
    pub fn extension(&self) -> &str {
        self.filter.as_deref().and_then(|f| f.rsplit_once('.')).map_or("csv", |(_, ext)| ext)
    }

    /// ファイルの名前（拡張子なし）stem が、filter= の名前の形に合うか（filter= が無ければ、どれも合う。大文字と小文字は区別しない）
    pub fn accepts(&self, stem: &str) -> bool {
        let Some((name, _)) = self.filter.as_deref().and_then(|f| f.rsplit_once('.')) else { return true };
        glob_match(name, stem)
    }

    /// EXCEL のライブラリ: データセットの名前（シート・テーブル）name が、filter= の名前の形に合うか（filter= が無ければ、どれも合う）
    pub fn accepts_sheet(&self, name: &str) -> bool {
        self.filter.as_deref().is_none_or(|f| glob_match(f, name))
    }

    /// CSV に何も書かないときの読み方（どの列も文字列＝parser=text・カンマ区切り・見出しあり・1 行目から・文字コードは自動）。列は、読むときに決める
    pub fn text() -> Self {
        CsvDef { parser: CsvParser::Text, encoding: CsvEncoding::Auto, start: 1, header: true, delimiter: b',', quote: b'"', null: None, columns: Vec::new(), rownum: None, filter: None, excel: None }
    }
}

/// CSV に書くときの文字コード
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CsvOutEncoding {
    Utf8,
    /// 頭に BOM を付けた UTF-8（Excel が UTF-8 と分かる）
    Utf8Bom,
    /// Shift_JIS（Windows の CP932）
    Sjis,
}

pub use crate::vds_toml::{is_embed_def, parse_embed_def};

/// DB の表（ODBC のライブラリのデータセット。リファレンス 16章）
#[derive(Debug, Clone, PartialEq)]
pub struct DbTableDef {
    /// データセットの名前（ライブラリ名.表。エラーと統計の表示用）
    pub shown: String,
    /// ODBC の接続の文字列
    pub connection: Option<String>,
    /// 接続の文字列を入れた環境変数の名前（ODBC の env=）
    pub connection_env: Option<String>,
    /// 表の名前（schema= があれば スキーマ.表）
    pub table: String,
    /// 表の列（DB に聞いたもの。表の中の順）
    pub columns: Vec<CsvColumn>,
}

/// 埋め込みの定義（.ysgio の type = "embedding"。文字列をベクトルにするモデルを指す。リファレンス 19章）
#[derive(Debug, Clone, PartialEq)]
pub struct EmbedDef {
    /// model=（モデルの名前。例: minishlab/potion-multilingual-128M。無ければ初めて使うときに取得する）
    pub model: Option<String>,
    /// path=（モデルのフォルダ。手で置いたモデルを使う）
    pub path: Option<String>,
}

/// そのまま名前として書けるか（空白・記号で切れず、1つの単語になる。END は CSV の定義の終わりと区別できないので除く）
pub fn is_plain_name(name: &str) -> bool {
    !name.eq_ignore_ascii_case("END")
        && tokenize(name).is_ok_and(|t| matches!(t.as_slice(), [Token { kind: TokenKind::Word(w), .. }, Token { kind: TokenKind::Eof, .. }] if w == name))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> String {
        v.to_string()
    }

    #[test]
    fn foreach_と_lookup_1つ() {
        let src = "
            STREAM 売上明細;
               LOOKUP 顧客マスタ keep=(顧客名 住所) in=a key=顧客ID;
            RUN;
        ";
        let p = parse(src).unwrap();
        assert_eq!(
            p,
            Program {
                libnames: vec![],
                binds: vec![],
                stream: Stream {
                    append: false,
                    live: None,
                    dataset: s("売上明細"),
                    datasets: vec![DatasetItem::Name(s("売上明細"))],
                    filename: None,
                    rownum: None,
                    parallel: false,
                    rowgroup: false,
                    var: vec![],
                    var_names: vec![],
                    drop: vec![],
                    where_: None,
                    key: vec![],
                    version: None,
                    rows: None,
                    firstrow: None,
                    rows_to: None,
                    line: 2, end_line: 4,
                    body: vec![Stmt::Lookup(Lookup {
                        dataset: s("顧客マスタ"),
                        in_flag: Some(s("a")),
                        key: vec![KeyPair::same("顧客ID")],
                        var: vec![s("顧客名"), s("住所")],
                        var_names: vec![s("顧客名"), s("住所")],
                        where_: None,
                        order: vec![],
                        rows: None,
                        firstrow: None,
                        rows_to: None,
                        approx: None,
                        line: 3,
                    })],
                },
            }
        );
    }

    #[test]
    fn キーワードとオプション名は大文字小文字を区別しない() {
        let p = parse("STREAM 明細; Lookup マスタ Keep=名前 WHERE=(a = 1) KEY=id; RUN;").unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert_eq!(l.key, vec![KeyPair::same("id")]);
        assert_eq!(l.var, vec![s("名前")]);
        assert!(l.where_.is_some());
        assert_eq!(l.in_flag, None);
    }

    #[test]
    fn オプションの順番は自由() {
        let p = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=id in=f; RUN;").unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert_eq!(l.in_flag, Some(s("f")));
        assert_eq!(l.key, vec![KeyPair::same("id")]);
    }

    /// 並び順は FOREACH の回す順番だけ。小さい順だけで、where= とは一緒に書けない
    #[test]
    fn foreach_の_sort() {
        let order = |opts: &str| -> Result<Vec<String>, ParseError> {
            let p = parse(&format!("STREAM 明細;\n   FOREACH m keep=x {opts};\n   END;\nRUN;"))?;
            let Stmt::ForEach(f) = &p.stream.body[0] else { panic!("FOREACH のはず") };
            Ok(f.spec.order.clone())
        };
        assert_eq!(order("key=k sortkey=d").unwrap(), [s("d")]);
        assert_eq!(order("sortkey=(d e) in=f").unwrap(), [s("d"), s("e")]);
        assert!(order("key=k").unwrap().is_empty());
        for (opts, message) in [
            ("key=k sortkey=desc d", "sortkey= に desc は書けません。いつも小さい順（古い順）に回します"),
            ("key=k sortkey=(d ASC e)", "sortkey= に ASC は書けません"),
            ("key=k sortkey=d e", "sortkey= に2つ以上書くときは ( ) で囲みます（例: sortkey=(d e)）"),
            ("key=k sortkey=(d d)", "sortkey= に「d」が2回書かれています"),
            ("key=k sortkey=d where=(x = 1)", "FOREACH に where= と sortkey= は一緒に書けません"),
            ("key=k where=(x = 1) sortkey=d", "FOREACH に where= と sortkey= は一緒に書けません"),
        ] {
            let e = order(opts).unwrap_err();
            assert!(e.message.contains(message) && e.line == 2, "{opts}: {e}");
        }
        for stmt in ["LOOKUP m key=k keep=x sortkey=desc d;", "LOOKUP m key=k keep=x sortkey=d;", "LOOKUP m keep=x key=k sortkey=(d e) in=g;", "OUTPUT o sortkey=x;"] {
            let e = parse(&format!("STREAM 明細;\n{stmt}\nRUN;")).unwrap_err();
            assert!(e.message.contains("回す FOREACH だけです") && e.message.contains("LOOKUP ではなく FOREACH で回して"), "{stmt}: {e}");
        }
        let e = parse("STREAM sys.for keep=i rows=3 sortkey=desc i; RUN;").unwrap_err();
        assert!(e.message.contains("回す FOREACH だけです"), "{e}");
        // 変数の名前には使える
        assert!(parse("STREAM 明細;\n   sortkey = 1;\n   desc = 2;\nRUN;").is_ok());
    }

    #[test]
    fn 先頭の_bom_は無視する() {
        let p = parse("\u{feff}STREAM 明細; RUN;").unwrap();
        assert_eq!(p.stream.dataset, s("明細"));
    }

    #[test]
    fn lookup_が無くてもよい() {
        let p = parse("STREAM 明細; RUN;").unwrap();
        assert!(p.stream.body.is_empty());
    }

    #[test]
    fn エラー_run_が無い() {
        let e = parse("STREAM 明細;\nLOOKUP マスタ keep=名前 key=id;").unwrap_err();
        assert!(e.message.contains("1行目の STREAM を閉じる RUN; がありません"), "{e}");
        assert_eq!(e.line, 2);
    }

    #[test]
    fn エラー_一番外側の_foreach() {
        let e = parse("LIB a 'x';\nFOREACH a.明細;\n  x = 1;\nEND;").unwrap_err();
        assert_eq!((e.line, e.col), (2, 1));
        assert!(e.message.contains("一番外側は STREAM で書きます"), "{e}");
    }

    #[test]
    fn エラー_stream_を_end_で閉じた() {
        let e = parse("STREAM 明細;\n  x = 1;\nEND;").unwrap_err();
        assert_eq!((e.line, e.col), (3, 1));
        assert!(e.message.contains("1行目の STREAM は RUN; で閉じます"), "{e}");
    }

    #[test]
    fn エラー_内側の_end_を忘れたら_run_の行で開いた行を示す() {
        let src = "STREAM 売上.明細;\n  FOREACH 売上.履歴 keep=住所 key=顧客ID;\n    件数 ++;\n  x = 1;\nRUN;";
        let e = parse(src).unwrap_err();
        assert_eq!((e.line, e.col), (5, 1));
        assert!(e.message.contains("2行目の FOREACH を閉じる END; がありません（RUN; の前に END; を書きます）"), "{e}");
        // do; と値の繰り返しも同じ
        let e = parse("STREAM 明細;\n  IF a THEN do;\n    b = 1;\nRUN;").unwrap_err();
        assert!(e.message.contains("2行目の do を閉じる END; がありません"), "{e}");
        let e = parse("STREAM 明細;\n  FOREACH i in (1 .. 3);\nRUN;").unwrap_err();
        assert!(e.message.contains("2行目の FOREACH を閉じる END; がありません"), "{e}");
    }

    #[test]
    fn エラー_閉じ忘れたまま次の_stream() {
        // RUN; を忘れて次のステップを始めた
        let e = parse("STREAM a;\n  x = 1;\nSTREAM b;\nRUN;").unwrap_err();
        assert_eq!((e.line, e.col), (3, 1));
        assert!(e.message.contains("1行目の STREAM を閉じる RUN; がありません（STREAM は一番外側にだけ書けます）"), "{e}");
        // 内側の END; を忘れて次のステップを始めた（内側の FOREACH として読まない）
        let e = parse("STREAM a;\n  FOREACH m keep=v key=k;\n    x = 1;\nSTREAM b;\nRUN;").unwrap_err();
        assert_eq!((e.line, e.col), (4, 1));
        assert!(e.message.contains("2行目の FOREACH を閉じる END; がありません"), "{e}");
        let e = parse("STREAM a; RUN; x = 1;").unwrap_err();
        assert!(e.message.contains("RUN; の後に余分な記述があります"), "{e}");
    }

    #[test]
    fn 複数のステップ() {
        let s = parse_script("LIB a 'x';\nSTREAM a.p; OUTPUT work.q; RUN;\nLIB b 'y';\nSTREAM work.q; RUN;\nBIND ds 対象 = (r);\nSTREAM b.@対象; OUTPUT c.s; LIVE;").unwrap();
        // LIB は書いた所より下で効く
        let got: Vec<(&str, usize, bool)> = s.steps.iter().map(|p| (p.stream.dataset.as_str(), p.libnames.len(), p.stream.live.is_some())).collect();
        assert_eq!(got, [("a.p", 1, false), ("work.q", 2, false), ("b.@対象", 2, true)]);
        // 後のステップの構文の誤りも見つける
        assert_eq!(parse_script("STREAM a; RUN;\nSTREAM b; x = ; RUN;").unwrap_err().line, 2);
        // LIVE; のステップは最後にまとめる。OUTPUT の有無はステップごとに見る（前のステップの OUTPUT では足りない）
        let e = parse_script("BIND ds 対象 = (a);\nSTREAM x.@対象; OUTPUT b; LIVE;\nSTREAM b; RUN;").unwrap_err();
        assert_eq!(e.line, 3);
        assert!(e.message.contains("LIVE; の後ろには、ステップを書けません"), "{e}");
        assert!(parse_script("BIND ds 対象 = (b);\nSTREAM a; OUTPUT b; RUN;\nSTREAM x.@対象; LIVE;").is_err());
        // 最後の LIB の後に STREAM が無い
        assert!(parse_script("STREAM a; RUN;\nLIB b 'y';").is_err());
        // 1つだけ読むほうは、2つあればエラー
        assert_eq!(parse("STREAM a; RUN;\nSTREAM b; RUN;").unwrap_err().line, 2);
    }

    #[test]
    fn エラー_セミコロン忘れ() {
        let e = parse("STREAM 明細;\n  LOOKUP マスタ keep=名前 key=id\nRUN;").unwrap_err();
        // END が key= の値として読まれ、その後の ; で文が終わる → END が無いことになる
        // どちらにせよエラーになり、位置が分かること
        assert!(e.line >= 2, "{e}");
    }

    #[test]
    fn エラー_セミコロンを忘れた行を指す() {
        // （スクリプト, 指す行, 次の文として出す語）
        for (src, line, next) in [
            ("STREAM a.x\n   LOOKUP a.b keep=c key=d;\nRUN;", 1, "LOOKUP"),
            ("STREAM a.x\n   FOREACH a.b keep=c key=d;\n   END;\nRUN;", 1, "FOREACH"),
            ("STREAM a.x\n\n   /* 注釈 */\n   OUTPUT work.y;\nRUN;", 1, "OUTPUT"),
            ("STREAM a.x\nRUN;", 1, "RUN"),
            ("STREAM a.x\nRUN;\nSTREAM a.y;\nRUN;", 1, "RUN"),
            ("STREAM a.x\n   GROUPBY work.y key=k sum=n;\nLIVE interval=5;", 1, "GROUPBY"),
            ("STREAM a.x\nLIVE;", 1, "LIVE"),
            ("STREAM a.x\n   IF z = 1 THEN y = 2;\nRUN;", 1, "IF"),
            ("STREAM a.x\n   y = 2;\nRUN;", 1, "y"),
            ("STREAM a.x\n   n ++;\nRUN;", 1, "n"),
            ("STREAM a.x\n   RECALL key=k keep=n;\nRUN;", 1, "RECALL"),
            ("STREAM a.x keep=(d e)\n   LOOKUP a.b keep=c key=d;\nRUN;", 1, "LOOKUP"),
            ("STREAM a.x;\n   LOOKUP a.b key=d keep=c\n   OUTPUT work.y;\nRUN;", 2, "OUTPUT"),
            ("STREAM a.x;\n   LOOKUP a.b key=d keep=c\n   IF c = 1 THEN y = 2;\nRUN;", 2, "IF"),
            ("STREAM a.x;\n   LOOKUP a.b key=d\n      keep=c\nRUN;", 3, "RUN"),
            ("STREAM a.x;\n   FOREACH a.b key=d keep=c\n      OUTPUT work.y;\n   END;\nRUN;", 2, "OUTPUT"),
            ("STREAM a.x;\n   FOREACH a.b key=d keep=c\n   END;\nRUN;", 2, "END"),
            ("STREAM a.x;\n   OUTPUT work.y\nRUN;", 2, "RUN"),
            ("STREAM a.x;\n   GROUPBY work.y key=d sum=c\nRUN;", 2, "RUN"),
            ("STREAM a.x;\n   y = 1\n   OUTPUT work.y;\nRUN;", 2, "OUTPUT"),
            ("LIB a 'data'\nSTREAM a.x;\nRUN;", 1, "STREAM"),
        ] {
            let e = parse_script(src).unwrap_err();
            assert_eq!(e.line, line, "{src}\n{e}");
            assert!(e.message.contains("終わりに ; がありません") && e.message.contains(&format!("「{next}」")), "{src}\n{e}");
        }
        let e = parse_vds("DATASET key=(d int) keep=(c);\n   LOOKUP a.b key=d keep=c\n   OUTPUT;\nEND;").unwrap_err();
        assert!(e.line == 2 && e.message.contains("「OUTPUT」"), "{e}");
    }

    #[test]
    fn 行をまたぐ書き方は_そのまま読める() {
        for src in [
            "STREAM a.x\n   keep=(b\n   c)\n   where=(b = 1\n   and c = 2);\nRUN;",
            "STREAM a.x;\n   LOOKUP a.b\n   key=(v -> k)\n   keep=(c\n   d)\n   in=f;\nRUN;",
            // 文の名前と同じ列の名前
            "STREAM a.x keep=(start\n   end);\nRUN;",
            "STREAM a.x keep=(\n   output lookup\n   run);\nRUN;",
            "STREAM a.x keep=(run output lookup);\n   end = 1;\nRUN;",
            "STREAM a.x;\n   GROUPBY work.y\n   key=k\n   sum=c\n   max=n;\nRUN;",
        ] {
            assert!(parse_script(src).is_ok(), "{src}\n{}", parse_script(src).unwrap_err());
        }
        // 控えた所と関係の無い誤りは、そのまま出す
        let e = parse_script("STREAM a.x keep=(start\n   end);\n   y = ;\nRUN;").unwrap_err();
        assert!(e.line == 3 && !e.message.contains("終わりに"), "{e}");
    }

    #[test]
    fn key_の対応づけ() {
        let p = parse(
            "STREAM 明細;
  LOOKUP マスタ keep=名前 key=(取引先ID -> 顧客ID 店舗ID) in=f;
  FOREACH 履歴 keep=住所 KEY=( 取引先ID -> 顧客ID ); END;
RUN;",
        )
        .unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        let pair = |c: &str, v: &str| KeyPair { column: s(c), value: KeyValue::Var(s(v)) };
        assert_eq!(l.key, vec![pair("顧客ID", "取引先ID"), KeyPair::same("店舗ID")]);
        assert_eq!(l.in_flag.as_deref(), Some("f"));
        let Stmt::ForEach(f) = &p.stream.body[1] else { panic!("FOREACH のはず") };
        assert_eq!(f.spec.key, vec![pair("顧客ID", "取引先ID")]);
    }

    #[test]
    fn 式の表示() {
        // 構文解析した式を表示し、必要なところだけ ( ) が付くこと。表示をもう一度解析すると同じ式になること
        let cases = [
            ("a + b * c", "a + b * c"),
            ("(a + b) * c", "(a + b) * c"),
            ("a - (b - c)", "a - (b - c)"),
            ("(a - b) - c", "a - b - c"),
            ("-(a + 1)", "-(a + 1)"),
            ("not (a = 1 or b ^= 'it''s')", "not (a = 1 or b ^= 'it''s')"),
            ("a >= 1 and (b < 2.5 or c > -3)", "a >= 1 and (b < 2.5 or c > -3)"),
            ("d >= '2026-01-05'D + 1", "d >= '2026-01-05'd + 1"),
        ];
        for (src, shown) in cases {
            let p = parse(&format!("STREAM d where=({src}); RUN;")).unwrap();
            let e = p.stream.where_.unwrap();
            assert_eq!(e.to_string(), shown);
            let again = parse(&format!("STREAM d where=({e}); RUN;")).unwrap();
            assert_eq!(again.stream.where_.unwrap(), e, "{src}");
        }
    }

    #[test]
    fn 日付の定数() {
        let d = |y, m, dd| Expr::Date(date::from_ymd(y, m, dd).unwrap());
        assert_eq!(assign_expr("'2026-01-01'd"), d(2026, 1, 1));
        assert_eq!(assign_expr("\"1999-12-31\"D"), d(1999, 12, 31));
        assert_eq!(
            assign_expr("'2026-01-01'd+1"),
            Expr::Binary(BinOp::Add, Box::new(d(2026, 1, 1)), Box::new(Expr::Int(1)))
        );
        // d の後に単語が続けば日付ではない（文字列の後に単語が来るので構文エラー）
        assert!(parse("STREAM x; a = '2026-01-01'dx; RUN;").is_err());
        // key= の右側の定数にも書ける
        let p = parse("STREAM sys.dfor key=('2026-01-01'd -> 日付); RUN;").unwrap();
        assert_eq!(p.stream.key[0].value, KeyValue::Const(d(2026, 1, 1)));
    }

    #[test]
    fn 関数の呼び出し() {
        let call = |n: &str, args: Vec<Expr>| Expr::Call(s(n), args);
        assert_eq!(assign_expr("YEAR(d)"), call("year", vec![Expr::Var(s("d"))]));
        assert_eq!(
            assign_expr("ymd(2026,1, a + 1) - 1"),
            Expr::Binary(
                BinOp::Sub,
                Box::new(call(
                    "ymd",
                    vec![
                        Expr::Int(2026),
                        Expr::Int(1),
                        Expr::Binary(BinOp::Add, Box::new(Expr::Var(s("a"))), Box::new(Expr::Int(1)))
                    ]
                )),
                Box::new(Expr::Int(1))
            )
        );
        assert_eq!(assign_expr("f ()"), call("f", vec![]));
        // 直後に ( が無ければ変数
        assert_eq!(assign_expr("year"), Expr::Var(s("year")));
        assert_eq!(assign_expr("month(day(d))").to_string(), "month(day(d))");

        let e = parse("STREAM x; a = ymd(2026 1 1); RUN;").unwrap_err();
        assert!(e.message.contains("関数 ymd の引数の後には , か ) が必要です（「1」があります）"), "{e}");
        let e = parse("STREAM x; a = year(d; RUN;").unwrap_err();
        assert!(e.message.contains("関数 year の引数の後には , か ) が必要です（「;」があります）"), "{e}");
        let e = parse("STREAM x; a = year(d,); RUN;").unwrap_err();
        assert!(e.message.contains("式が必要です（「)」があります）"), "{e}");
    }

    #[test]
    fn 繰り返し() {
        let p = parse(
            "STREAM 明細;
  FOREACH i in (1..3);
    FOREACH 区分 IN ('A', 'B', x + 1); LOOKUP m keep=名前 key=区分; END;
  END;
  FOREACH 日付 in (制御日 - 20 .. 制御日 + 30); END;
  FOREACH 明細2 in=f keep=a key=k; END;
RUN;",
        )
        .unwrap();
        let Stmt::Iterate(it) = &p.stream.body[0] else { panic!("繰り返しのはず") };
        assert_eq!(it.var, "i");
        assert_eq!(it.source, IterSource::Range(Expr::Int(1), Expr::Int(3)));
        assert_eq!(it.line, 2);
        let Stmt::Iterate(inner) = &it.body[0] else { panic!("繰り返しのはず") };
        assert_eq!(inner.var, "区分");
        let IterSource::List(values) = &inner.source else { panic!("値の並びのはず") };
        assert_eq!(values.len(), 3);
        assert!(matches!(inner.body[0], Stmt::Lookup(_)));
        let Stmt::Iterate(d) = &p.stream.body[1] else { panic!("繰り返しのはず") };
        assert_eq!(
            d.source,
            IterSource::Range(
                Expr::Binary(BinOp::Sub, Box::new(Expr::Var(s("制御日"))), Box::new(Expr::Int(20))),
                Expr::Binary(BinOp::Add, Box::new(Expr::Var(s("制御日"))), Box::new(Expr::Int(30)))
            )
        );
        // in= オプションの内側 FOREACH は今までどおり
        let Stmt::ForEach(f) = &p.stream.body[2] else { panic!("内側 FOREACH のはず") };
        assert_eq!(f.spec.in_flag.as_deref(), Some("f"));
        // 中の LOOKUP も番号付けの対象（walk_stmts）
        let mut all = Vec::new();
        walk_stmts(&p.stream.body, &mut all);
        assert_eq!(all.iter().filter(|s| matches!(s, Stmt::Lookup(_))).count(), 1);
        // . が1つならデータセット名・実数の一部のまま
        let p = parse("STREAM lib.ds; x = 1.5; RUN;").unwrap();
        assert_eq!(p.stream.dataset, "lib.ds");
    }

    #[test]
    fn rows_と_firstrow() {
        let p = parse("STREAM sys.for keep=i rows=n; LOOKUP sys.for keep=j row=(i + 1); RUN;").unwrap();
        assert_eq!((&p.stream.rows, &p.stream.firstrow, &p.stream.rows_to), (&Some(Expr::Var(s("n"))), &None, &None));
        // 範囲: 始まりと終わり（空白・変数・( 式 ) も書ける）。終わりを省けば最後まで
        for (src, from, to) in [
            ("rows=2..10", Expr::Int(2), Some(Expr::Int(10))),
            ("rows=2 .. n keep=i", Expr::Int(2), Some(Expr::Var(s("n")))),
            ("rows=(2)..(10) keep=i", Expr::Int(2), Some(Expr::Int(10))),
            ("rows=n..", Expr::Var(s("n")), None),
            ("rows=2.. keep=i", Expr::Int(2), None),
        ] {
            let p = parse(&format!("STREAM sys.for {src}; RUN;")).unwrap_or_else(|e| panic!("{src}: {e}"));
            assert_eq!((p.stream.rows, p.stream.firstrow, p.stream.rows_to), (None, Some(from), to), "{src}");
        }
        // 始まりは省けない。row= は LOOKUP だけ、範囲は LOOKUP 以外だけ
        for (src, msg) in [
            ("STREAM sys.for rows=..10; RUN;", "rows= には、行の数を整数か変数の名前で"),
            ("STREAM sys.for rows=2..=; RUN;", "rows= の .. の後には"),
            ("STREAM sys.for row=2 rows=3; RUN;", "row= を書けるのは LOOKUP だけです。STREAM では、rows=10"),
            ("STREAM a; FOREACH sys.for row=2 rows=3; END; RUN;", "row= を書けるのは LOOKUP だけです。FOREACH では、rows=10"),
            ("STREAM a; LOOKUP sys.for keep=i rows=2..3; RUN;", "LOOKUP には rows= は書けません"),
        ] {
            let e = parse(src).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert!(matches!(l.firstrow, Some(Expr::Binary(..))));
        let e = parse("STREAM sys.for keep=i rows=; RUN;").unwrap_err().to_string();
        assert!(e.contains("rows= には、行の数を整数か変数の名前で書きます"), "{e}");
        // obs= は知らないオプションと同じ扱い（移行の案内は出さない）
        let e = parse("STREAM sys.for keep=i obs=3; RUN;").unwrap_err().to_string();
        assert!(e.contains("STREAM のオプション obs= には対応していません"), "{e}");
    }

    #[test]
    fn vds_のヘッダと本体() {
        let src = "DATASET key=(基準日 date 店 文字列 = '本社' 向き int = -1)
        keep=(日付 年 年月);
   日付 = 基準日 + _STEP_;
   OUTPUT;
END;";
        let defs = parse_vds(src).unwrap();
        assert_eq!(defs.len(), 1);
        let d = &defs[0];
        assert_eq!(
            d.keys,
            [
                VdsColumn { name: s("基準日"), ty: VdsType::Date, default: None },
                VdsColumn { name: s("店"), ty: VdsType::Str, default: Some(Expr::Str(s("本社"))) },
                VdsColumn { name: s("向き"), ty: VdsType::Int, default: Some(Expr::Neg(Box::new(Expr::Int(1)))) },
            ]
        );
        assert_eq!(d.vars, [s("日付"), s("年"), s("年月")]);
        assert_eq!(d.body.len(), 2);
        assert_eq!(d.line, 1);

        // key= は省略可、keep= は ( ) なしでもよい
        let defs = parse_vds("dataset keep=(十の位 一の位); END;\nDATASET key=(m 整数) keep=n; END;").unwrap();
        assert_eq!(defs.len(), 2);
        assert!(defs[0].keys.is_empty());
        assert_eq!(defs[0].vars, [s("十の位"), s("一の位")]);
        assert_eq!(defs[1].line, 2);
    }

    #[test]
    fn エラー_vds_のヘッダ() {
        for (src, msg) in [
            ("", "DATASET ... END; の定義がありません"),
            ("DATASET key=(a int); END;", "1行目 1文字目: DATASET には keep=(列名 ...) が必要です"),
            ("DATASET keep=a; OUTPUT x; END;", "仮想データセットの定義の中では、OUTPUT; だけを書きます（1行を返します。データセット名・GROUPBY・keep= / drop= は書けません）"),
            ("DATASET keep=a; OUTPUT drop=a; END;", "仮想データセットの定義の中では、OUTPUT; だけを書きます"),
            ("DATASET keep=a; GROUPBY x key=a; END;", "仮想データセットの定義の中では、OUTPUT; だけを書きます"),
            ("DATASET keep=a; GROUPBY key=a; END;", "仮想データセットの定義の中では、OUTPUT; だけを書きます"),
            ("DATASET range=(d date) keep=a; END;", "DATASET のオプション range= には対応していません（key= / keep= が書けます）"),
            ("DATASET key=(d) keep=a; END;", "key= の「d」の後に型が必要です"),
            ("DATASET key=(d 日時) keep=a; END;", "key= の「d」の後に型が必要です"),
            ("DATASET key d date; END;", "「key」の後に = が必要です"),
            ("DATASET key=d keep=a; END;", "key= は ( ) で囲んで「名前 型」を並べます"),
            ("DATASET keep=a sortkey=d; END;", "DATASET のオプション sortkey= には対応していません（key= / keep= が書けます）"),
            ("DATASET keep=a keep=b; END;", "keep= が2回指定されています"),
            ("DATASET key=(d int) keep=(d); END;", "列「d」が2回宣言されています"),
            ("DATASET keep=(a _step_); END;", "_STEP_ はエンジンが数える増分の名前なので、key= / keep= には書けません"),
            ("DATASET keep=(a; END;", "keep=( に対応する ) がありません"),
            ("DATASET keep=a;\n x = 1;", "1行目の DATASET を閉じる END; がありません"),
        ] {
            let e = parse_vds(src).unwrap_err();
            assert!(e.to_string().contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn エラー_end_の後の_セミコロン忘れ() {
        let e = parse("STREAM 明細;\n  a = 1;\nRUN").unwrap_err();
        assert_eq!((e.line, e.col), (3, 1));
        assert!(e.message.contains("RUN の後に ; がありません"), "{e}");
        let e = parse("STREAM 明細;\n  IF a THEN do;\n    b = 1;\n  END\n  c = 2;\nRUN;").unwrap_err();
        assert_eq!((e.line, e.col), (4, 3));
        assert!(e.message.contains("END の後に ; がありません"), "{e}");
        // END・RUN・STREAM という変数への代入・加算はよい
        assert!(parse("STREAM 明細;\n  END = 1;\n  END ++;\n  END += 1;\n  RUN = 1;\n  RUN ++;\n  STREAM = 2;\n  IF a THEN do; RUN += 1; END;\nRUN;").is_ok());
    }

    #[test]
    fn コメント() {
        let src = "/* 先頭のコメント */
LIB x 'd'; /* 文の後 */
STREAM 明細 /* オプションの間 */ keep=a /* 複数行の
   コメント */;
  b = a /* 式の途中 */ * 2 / 4; /**/
  c = 'これは /* コメントではない */';
RUN; /* 最後 */";
        let p = parse(src).unwrap();
        assert_eq!(p.stream.var, vec![s("a")]);
        assert_eq!(p.stream.body.len(), 2);
        let Stmt::Assign(c) = &p.stream.body[1] else { panic!("代入のはず") };
        assert_eq!(c.expr, Expr::Str(s("これは /* コメントではない */")));
        assert_eq!(c.line, 6); // コメントの中の改行も行番号に数える
        // .vds でも使える
        assert!(parse_vds("/* 定義 */ DATASET keep=a; /* 本体 */ OUTPUT; END;").is_ok());

        let e = parse("STREAM 明細;\n  /* 閉じていない\nRUN;").unwrap_err();
        assert_eq!((e.line, e.col), (2, 3));
        assert!(e.message.contains("コメントの /* に対応する */ がありません"), "{e}");
    }

    #[test]
    fn null_と_is_null() {
        let v = |n: &str| Box::new(Expr::Var(s(n)));
        assert_eq!(assign_expr("NULL"), Expr::Null);
        assert_eq!(assign_expr("a is null"), Expr::IsNull(v("a"), false));
        assert_eq!(
            assign_expr("a + 1 IS NOT NULL and b"),
            Expr::Binary(
                BinOp::And,
                Box::new(Expr::IsNull(
                    Box::new(Expr::Binary(BinOp::Add, v("a"), Box::new(Expr::Int(1)))),
                    true
                )),
                v("b")
            )
        );
        assert_eq!(assign_expr("not a is null"), Expr::Not(Box::new(Expr::IsNull(v("a"), false))));
        assert_eq!(assign_expr("(a - b) is not null").to_string(), "a - b is not null");
        let e = parse("STREAM x; y = a is 1; RUN;").unwrap_err();
        assert!(e.message.contains("is の後には null か not null を書きます（例: x is null）"), "{e}");
    }

    #[test]
    fn in_と_not_in() {
        let v = |n: &str| Box::new(Expr::Var(s(n)));
        assert_eq!(assign_expr("a in (1, 2)"), Expr::In(v("a"), vec![Expr::Int(1), Expr::Int(2)], false));
        // 区切りは空白でもよい。負の数も書ける
        assert_eq!(
            assign_expr("a IN (1 -2 3.5)"),
            Expr::In(v("a"), vec![Expr::Int(1), Expr::Neg(Box::new(Expr::Int(2))), Expr::Float(3.5)], false)
        );
        assert_eq!(assign_expr("s not in ('東京' '大阪')"), Expr::In(v("s"), vec![Expr::Str(s("東京")), Expr::Str(s("大阪"))], true));
        // not は in より弱く、and / or より強い
        assert_eq!(
            assign_expr("not a in (1) and b"),
            Expr::Binary(BinOp::And, Box::new(Expr::Not(Box::new(Expr::In(v("a"), vec![Expr::Int(1)], false)))), v("b"))
        );
        assert_eq!(assign_expr("(a + 1) not in (1,2)").to_string(), "a + 1 not in (1, 2)");
        assert_eq!(assign_expr("d in ('2026-01-01'd)").to_string(), "d in ('2026-01-01'd)");
        // in= というオプションはそのまま
        assert!(parse("STREAM x; LOOKUP m keep=v key=k where=(k > 1) in=有; RUN;").is_ok());
        for (src, want) in [
            ("y = a in 1;", "in の後には ( が必要です"),
            ("y = a in ();", "in の ( ) の中に値がありません"),
            ("y = a in (b);", "in の ( ) の中には定数（数値・文字列・日付）だけを書けます"),
            ("y = a in (1, );", "in の ( ) の中には定数"),
            ("y = a in (1;", "in の ( に対応する ) がありません"),
            ("y = a in (- 'x');", "- の後には数値を書きます"),
        ] {
            let e = parse(&format!("STREAM x; {src} RUN;")).unwrap_err();
            assert!(e.message.contains(want), "{src}: {e}");
        }
    }

    #[test]
    fn 変数の並びの繰り返し() {
        let names = |src: &str| {
            let p = parse(&format!("STREAM x; FOREACH v in ({src}); END; RUN;")).unwrap();
            let Stmt::Iterate(it) = &p.stream.body[0] else { panic!("繰り返しのはず") };
            match &it.source {
                IterSource::Vars(n) => n.clone(),
                other => panic!("変数の並びのはず: {other:?}"),
            }
        };
        assert_eq!(names("of 売上1-売上3"), ["売上1", "売上2", "売上3"]);
        assert_eq!(names("OF 月01 - 月03 a b"), ["月01", "月02", "月03", "a", "b"]);
        assert_eq!(names("of x9-x11"), ["x9", "x10", "x11"]); // 桁数が違えばそろえない
        assert_eq!(names("of a"), ["a"]);
        // of の後に名前が無ければ、of という変数の式
        let p = parse("STREAM x; FOREACH v in (of, 1); END; RUN;").unwrap();
        let Stmt::Iterate(it) = &p.stream.body[0] else { panic!() };
        assert!(matches!(&it.source, IterSource::List(v) if v[0] == Expr::Var(s("of"))));
    }

    #[test]
    fn エラー_変数の並び() {
        for (src, msg) in [
            ("of 売上1-在庫3", "「売上1-在庫3」は変数の範囲として読めません（同じ名前の後ろに番号を付けた形で書きます。例: 売上1-売上12）"),
            ("of 売上-売上3", "変数の範囲として読めません"),
            ("of 売上3-売上1", "「売上3-売上1」の番号の範囲が正しくありません（小さい番号から大きい番号へ書きます）"),
            ("of a, b", "FOREACH v in (of ...) の中は変数名を並べ、) で閉じます（「,」があります）"),
            ("of a-", "範囲の終わりの変数名"),
        ] {
            let e = parse(&format!("STREAM x; FOREACH v in ({src}); END; RUN;")).unwrap_err();
            assert!(e.message.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn エラー_繰り返し() {
        for (src, msg) in [
            ("FOREACH i in (1 .. 3; END;", "FOREACH i in ( の中は「開始 .. 終了」か「値, 値, ...」で書き、) で閉じます（「;」があります）"),
            ("FOREACH i in (1 2); END;", "FOREACH i in ( の中は「開始 .. 終了」か「値, 値, ...」で書き、) で閉じます（「2」があります）"),
            ("FOREACH i in (1 .. 3) END;", "FOREACH i in (...) の後に ; が必要です"),
            ("FOREACH i in (); END;", "式が必要です（「)」があります）"),
            ("FOREACH i in (1 .. 3);", "1行目の FOREACH を閉じる END; がありません（RUN; の前に END; を書きます）"),
        ] {
            let e = parse(&format!("STREAM x; {src} RUN;")).unwrap_err();
            assert!(e.message.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn 日時の定数() {
        let t = |s: &str| Expr::DateTime(date::parse_datetime(s).unwrap());
        assert_eq!(assign_expr("'2026-01-01 10:00:00'dt"), t("2026-01-01 10:00:00"));
        assert_eq!(assign_expr("'2026-01-01T10:00'DT"), t("2026-01-01 10:00:00"));
        assert_eq!(assign_expr("'2026-01-01 10:00:00.5'dt"), Expr::DateTime(date::parse_datetime("2026-01-01 10:00:00").unwrap() + 500_000));
        assert_eq!(assign_expr("'1969-12-31 23:59:59.999999'dt"), Expr::DateTime(-1));
        // 表示は定数の書き方に戻す
        assert_eq!(assign_expr("'2026-01-01 10:00:00.25'dt+1").to_string(), "'2026-01-01 10:00:00.25'dt + 1");
        // 'd' の後に t で始まる単語が続く場合は日付の定数（'…'d then のような書き方）
        assert_eq!(assign_expr("'2026-01-01'd"), Expr::Date(date::from_ymd(2026, 1, 1).unwrap()));
    }

    #[test]
    fn エラー_日時の定数() {
        for src in ["'2026-02-30 10:00:00'dt", "'2026-01-01 24:00:00'dt", "'2026-01-01 10:60'dt", "'2026-01-01'dt", "'2026-01-01 10:00:00.1234567'dt", "'2026-01-01 1:00:00'dt"] {
            let e = parse(&format!("STREAM x;\n  a = {src};\nRUN;")).unwrap_err();
            assert!(e.message.contains("が正しくありません（'YYYY-MM-DD HH:MM:SS'dt の形で"), "{src}: {e}");
            assert_eq!(e.line, 2, "{src}");
        }
    }

    #[test]
    fn エラー_日付の定数() {
        for src in ["'2026-02-30'd", "'2026-1-1'd", "'01JAN2026'd", "''d"] {
            let e = parse(&format!("STREAM x;\n  a = {src};\nRUN;")).unwrap_err();
            assert!(e.message.contains("が正しくありません（'YYYY-MM-DD'd の形で"), "{src}: {e}");
            assert_eq!(e.line, 2, "{src}");
        }
    }

    #[test]
    fn key_の右側に定数_stream() {
        let p = parse("STREAM sys.numbers keep=番号 key=(-3 -> 番号); RUN;").unwrap();
        let c = |e: Expr| KeyValue::Const(e);
        assert_eq!(
            p.stream.key,
            vec![KeyPair { column: s("番号"), value: c(Expr::Neg(Box::new(Expr::Int(3)))) }]
        );
        let p = parse("STREAM 暦.x key=(1.5 -> a 'x' -> b d -> c); RUN;").unwrap();
        let values: Vec<&KeyValue> = p.stream.key.iter().map(|k| &k.value).collect();
        assert_eq!(
            values,
            [&c(Expr::Float(1.5)), &c(Expr::Str(s("x"))), &KeyValue::Var(s("d"))]
        );
        // STREAM の key= の重複もエラー
        let e = parse("STREAM sys.numbers key=(1 -> 番号 2 -> 番号); RUN;").unwrap_err();
        assert!(e.message.contains("STREAM の key= に列「番号」が2回書かれています"), "{e}");
        // 定数以外の式は書けない
        let e = parse("STREAM sys.numbers key=(-a -> 番号); RUN;").unwrap_err();
        assert!(e.message.contains("key=( ) の中には「変数 -> 列」「定数 -> 列」「列」を書きます"), "{e}");
    }

    /// LIVE [interval=秒]; で閉じると動き続ける（spec §3.10）
    #[test]
    fn live_で閉じる() {
        // LIVE; で読むデータセットは、データセット型のバインド変数か、前方一致で書く
        let bind = "BIND ds 対象 = (明細);\n";
        let p = parse(&format!("{bind}STREAM 売上.@対象 keep=(顧客ID 数量);\n  GROUPBY 結果.顧客別 key=顧客ID sum=数量;\nLIVE;")).unwrap();
        assert_eq!(p.stream.live, Some(Live { interval: LIVE_INTERVAL, line: 4 }));
        let p = parse(&format!("{bind}STREAM 売上.@対象;\n  IF 数量 > 0 THEN GROUPBY 結果.顧客別 key=顧客ID sum=数量;\nlive interval=10;")).unwrap();
        assert_eq!(p.stream.live, Some(Live { interval: 10, line: 4 }));
        assert_eq!(parse("STREAM 売上.明細; OUTPUT 結果.明細; RUN;").unwrap().stream.live, None);
        // 行ごとの OUTPUT も書ける（読み込みのたびに、同じファイルの後ろに足す）
        assert!(parse(&format!("{bind}STREAM 売上.@対象; IF 数量 > 0 THEN OUTPUT 結果.明細; LIVE;")).is_ok());
        // LIVE という名前の変数には代入できる
        assert!(parse(&format!("{bind}STREAM 売上.@対象; LIVE = 1; GROUPBY 結果.x key=LIVE; LIVE;")).is_ok());
        // 前方一致（名前の頭:）。ほかの名前・バインド変数と並べても書ける
        let p = parse("STREAM 売上.明細_:;\n  GROUPBY 結果.x key=a;\nLIVE interval=3;").unwrap();
        assert_eq!(p.stream.datasets, [DatasetItem::Prefix { prefix: s("売上.明細_") }]);
        assert_eq!((p.stream.dataset.as_str(), p.stream.live.map(|l| l.interval)), ("売上.明細_:", Some(3)));
        // 書けるデータセットは 1 つだけ（ほかの名前・バインド変数とは並べられない）
        assert!(parse(&format!("{bind}STREAM 売上.@対象 売上.明細_:; GROUPBY 結果.x key=a; LIVE;")).unwrap_err().message.contains("STREAM に書けるデータセットは 1 つです"));
        // work のデータセットは、ライブラリ名を付けずに @名前
        assert_eq!(parse(&format!("{bind}STREAM @対象; GROUPBY 結果.x key=a; LIVE;")).unwrap().stream.dataset, "@対象");
        // LIVE; より前には、RUN; のステップを書ける
        assert_eq!(parse_script("APPEND 結果.x; a = 1; INSERT; RUN;\nSTREAM 売上.明細_:; GROUPBY 結果.x key=a; LIVE;").unwrap().steps.len(), 2);
    }

    #[test]
    fn エラー_live() {
        let bind = "BIND ds 対象 = (明細);\n";
        for (src, msg) in [
            ("STREAM 売上.@対象; a = 1; LIVE;", "LIVE; のステップには、OUTPUT を書きます"),
            // 読むデータセットは、前方一致か、データセット型のバインド変数で書く
            ("STREAM 売上.明細; GROUPBY 結果.x key=a; LIVE;", "LIVE; で読むデータセットは、名前の頭（例: STREAM 売上.明細_:; … LIVE;）か、データセット型のバインド変数（例: STREAM 売上.@対象; … LIVE;）で書きます（2行目は STREAM 売上.明細）"),
            // オプション
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE interval=0;", "interval= には、置き場を見に行く間隔を秒で書きます"),
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE interval=1.5;", "interval= には"),
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE every=3;", "LIVE のオプション every= には対応していません"),
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE", "LIVE の後に ; がありません"),
            // 閉じ方の誤り
            ("STREAM 売上.@対象; FOREACH m keep=a; GROUPBY 結果.x key=a; LIVE;", "2行目の FOREACH を閉じる END; がありません（LIVE; の前に END; を書きます）"),
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; END;", "STREAM は RUN; で閉じます"),
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE; a = 1;", "LIVE; の後に余分な記述があります"),
            // APPEND で始めたステップは、RUN; で閉じる
            ("APPEND bind.対象; dataset = '売上.a'; INSERT; LIVE;", "APPEND で始めたステップは、RUN; で閉じます（LIVE; では閉じられません"),
            ("APPEND 結果.x; a = 1; INSERT; LIVE;", "APPEND で始めたステップは、RUN; で閉じます"),
            // LIVE; のステップは、最後に 1 つだけ
            ("STREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE;\nSTREAM 売上.明細; OUTPUT 結果.y; RUN;", "2行目の LIVE; の後ろには、ステップを書けません（LIVE; のステップは動き続けるので、スクリプトの最後に 1 つだけ書きます。3行目の STREAM 売上.明細 は、LIVE; のステップより前に書きます）"),
            ("STREAM 売上.@対象; OUTPUT work.w; LIVE;\nSTREAM 売上.@対象; GROUPBY 結果.x key=a; LIVE;", "2行目の LIVE; の後ろには、ステップを書けません"),
        ] {
            let e = parse_script(&format!("{bind}{src}")).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn 矢印の向き() {
        // keep= は「列 -> 変数」、key= は「変数・定数 -> 列」。空白は無くてもよい
        let p = parse("STREAM 明細; LOOKUP マスタ keep=(住所->最新住所 名前) key=(取引先ID->顧客ID 'A' -> 区分 -1 -> n); RUN;").unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert_eq!((l.var.clone(), l.var_names.clone()), (vec![s("住所"), s("名前")], vec![s("最新住所"), s("名前")]));
        assert_eq!(l.key[0], KeyPair { column: s("顧客ID"), value: KeyValue::Var(s("取引先ID")) });
        assert_eq!(l.key[1].value, KeyValue::Const(Expr::Str(s("A"))));
        assert_eq!(l.key[2].value, KeyValue::Const(Expr::Neg(Box::new(Expr::Int(1)))));
        // 逆向きと = は、正しい向きを示すエラー
        for (src, msg) in [
            ("LOOKUP マスタ keep=(住所 <- 最新住所) key=id;", "keep= は「列 -> 変数」の向きで書きます"),
            ("LOOKUP マスタ keep=名前 key=(顧客ID <- 取引先ID);", "key= は「変数 -> 列」の向きで書きます"),
            ("LOOKUP マスタ keep=(住所=最新住所) key=id;", "keep=( ) の中は「列 -> 変数」と書きます"),
            ("LOOKUP マスタ keep=名前 key=(顧客ID=取引先ID);", "key=( ) の中は「変数 -> 列」と書きます"),
            // 間に空白のある < - は矢印ではない
            ("LOOKUP マスタ keep=名前 key=(顧客ID < - 取引先ID);", "key= の列名が必要です"),
        ] {
            let e = parse(&format!("STREAM 明細; {src} RUN;")).unwrap_err();
            assert!(e.message.contains(msg), "{src}: {e}");
        }
        // 式の中の x<-1 は「x < -1」のまま
        let p = parse("STREAM 明細 where=(x<-1); RUN;").unwrap();
        assert_eq!(p.stream.where_, Some(Expr::Binary(BinOp::Lt, Box::new(Expr::Var(s("x"))), Box::new(Expr::Neg(Box::new(Expr::Int(1)))))));
    }

    #[test]
    fn エラー_key_の対応づけ() {
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=(); RUN;").unwrap_err();
        assert!(e.message.contains("key=( ) の中に列がありません"), "{e}");
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=(a ->); RUN;").unwrap_err();
        assert!(e.message.contains("key= の「a ->」の後に列名が必要です"), "{e}");
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=(b -> a").unwrap_err();
        assert!(e.message.contains("key=( に対応する ) がありません"), "{e}");
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=(x -> a y -> a); RUN;").unwrap_err();
        assert!(e.message.contains("LOOKUP の key= に列「a」が2回書かれています"), "{e}");
        let e = parse("STREAM 明細; FOREACH 履歴 keep=住所 key=(a b a); END; RUN;").unwrap_err();
        assert!(e.message.contains("FOREACH の key= に列「a」が2回書かれています"), "{e}");
        // 別の列を同じ変数と対応づけるのは可
        assert!(parse("STREAM 明細; LOOKUP マスタ keep=名前 key=(x -> a x -> b); RUN;").is_ok());
        let e = parse("STREAM 明細; GROUPBY o key=(b -> a); RUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY の key= には -> を書けません"), "{e}");
    }

    #[test]
    fn key_の省略は構文としては可() {
        // key= が必要かどうか（Parquet なら必要、仮想データセットなら不要）はコンパイル時に確かめる
        let p = parse("STREAM 明細; LOOKUP マスタ keep=名前; FOREACH sys.numbers keep=番号; END; RUN;").unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert!(l.key.is_empty());
        let Stmt::ForEach(f) = &p.stream.body[1] else { panic!("FOREACH のはず") };
        assert!(f.spec.key.is_empty());
    }

    #[test]
    fn エラー_未対応のオプション() {
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=id drop=x; RUN;").unwrap_err();
        assert!(e.message.contains("LOOKUP に drop= は書けません。受け取る列を keep= に書きます"), "{e}");
    }

    #[test]
    fn エラー_同じオプションを2回() {
        let e = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=id key=id2; RUN;").unwrap_err();
        assert!(e.message.contains("2回"), "{e}");
    }

    #[test]
    fn エラー_位置は行と文字で示す() {
        let e = parse("STREAM 明細;\n  GROUPBY key=x;\nRUN;").unwrap_err();
        assert_eq!((e.line, e.col), (2, 3));
    }

    #[test]
    fn root_は最初に1つだけ() {
        // 相対パスは ROOT から数える。絶対パスと S3 は、そのまま
        let s = parse_script("ROOT 'C:/データ/';\nLIB a '売上';\nLIB b '../外';\nLIB_W c 'D:/別';\nLIB d 's3://b/x';\nSTREAM a.x;\n OUTPUT o;\nRUN;").unwrap();
        let paths: Vec<&str> = s.steps[0].libnames.iter().map(|l| l.path.as_str()).collect();
        assert_eq!(paths, ["C:/データ/売上", "C:/データ/../外", "D:/別", "s3://b/x"]);
        // 無ければ、今までどおり
        let s = parse_script("LIB a '売上';\nSTREAM a.x;\n OUTPUT o;\nRUN;").unwrap();
        assert_eq!(s.steps[0].libnames[0].path, "売上");
        // 最初でない所・2つ目はエラー
        let e = parse_script("LIB a '売上';\nROOT 'C:/データ';\nSTREAM a.x;\n OUTPUT o;\nRUN;").unwrap_err().to_string();
        assert!(e.contains("いちばん最初に書きます"), "{e}");
        let e = parse_script("ROOT 'C:/データ';\nROOT 'D:/';\nSTREAM a.x;\n OUTPUT o;\nRUN;").unwrap_err().to_string();
        assert!(e.contains("1つだけ書けます"), "{e}");
        let e = parse_script("ROOT 'C:/データ';\nSTREAM sys.for keep=i rows=1;\n OUTPUT o;\nRUN;\nROOT 'D:/';\nSTREAM o;\n OUTPUT p;\nRUN;").unwrap_err().to_string();
        assert!(e.contains("1つだけ書けます"), "{e}");
        let e = parse_script("ROOT 's3://b/x';\nSTREAM a.x;\n OUTPUT o;\nRUN;").unwrap_err().to_string();
        assert!(e.contains("この PC のフォルダ"), "{e}");
    }

    #[test]
    fn libname_を複数() {
        let p = parse(
            "LIB 売上 'D:/data/sales';\nLIB m \"C:/master dir\";\nSTREAM 売上.明細; RUN;",
        )
        .unwrap();
        assert_eq!(
            p.libnames,
            vec![
                Libname { name: s("売上"), path: s("D:/data/sales"), ..Default::default() },
                Libname { name: s("m"), path: s("C:/master dir"), ..Default::default() },
            ]
        );
        assert_eq!(p.stream.dataset, s("売上.明細"));
    }

    #[test]
    fn libname_の_s3_のオプション() {
        let p = parse("LIB a 's3://b/x' anonymous region=us-west-2;\nLIB_W c 'S3://d' REGION='ap-northeast-1';\nSTREAM a.t; RUN;").unwrap();
        assert_eq!(
            p.libnames,
            vec![
                Libname { name: s("a"), path: s("s3://b/x"), anonymous: true, region: Some(s("us-west-2")), access: Access::Read, endpoint: None, ..Default::default() },
                Libname { name: s("c"), path: s("S3://d"), anonymous: false, region: Some(s("ap-northeast-1")), access: Access::Write, endpoint: None, ..Default::default() },
            ]
        );
        let e = parse("LIB a 'D:/data' anonymous;\nSTREAM x; RUN;").unwrap_err();
        assert!(e.message.contains("S3 の場所"), "{e}");
        let e = parse("LIB a 's3://b' public;\nSTREAM x; RUN;").unwrap_err();
        assert!(e.message.contains("anonymous・region="), "{e}");
        // 書いてよいこと: LIB_W（フォルダにも S3 にも）。大文字小文字は区別しない
        let p = parse("LIB_W a 'D:/x';\nLIB_W c 's3://d' region=us-west-2;\nlib_w e 'D:/z';\nLIB g 'D:/z';\nSTREAM a.t; RUN;").unwrap();
        assert_eq!(p.libnames.iter().map(|l| l.access).collect::<Vec<_>>(), [Access::Write, Access::Write, Access::Write, Access::Read]);
        // DB のライブラリ: 場所は、接続の文字列か env=。ROOT があっても、場所は変えない
        let p = parse("ROOT 'D:/r';\nODBC a 'DSN=x';\nODBC b env='X' schema=S;\nodbc_w c env=X;\nSTREAM a.t; RUN;").unwrap();
        assert_eq!(p.libnames.iter().map(|l| (l.path.as_str(), l.access)).collect::<Vec<_>>(), [("DSN=x", Access::Read), ("env=X", Access::Read), ("env=X", Access::Write)]);
        assert_eq!(p.libnames[1].odbc.as_ref().unwrap().schema.as_deref(), Some("S"));
        let p = parse("LIB_W m 's3://b/x' endpoint='http://localhost:9000/';\nSTREAM m.t; RUN;").unwrap();
        assert_eq!(p.libnames[0].endpoint.as_deref(), Some("http://localhost:9000"));
        for (src, want) in [
            ("LIB a 's3://b' endpoint=localhost;", "引用符で囲んで"),
            ("LIB a 's3://b' endpoint='localhost:9000';", "http:// か https://"),
            ("LIB a 'D:/x' write;", "書いてよいライブラリは、文の名前を LIB_W にします（例: LIB_W a 'フォルダ';）"),
            ("LIB a 's3://b' region=us-west-2 append;", "文の名前を LIB_W にします（例: LIB_W a 'フォルダ';）"),
            ("LIB a 'D:/x' anonymous;", "S3 の場所"),
        ] {
            let e = parse(&format!("{src}\nSTREAM a.t; RUN;")).unwrap_err();
            assert!(e.message.contains(want), "{src}: {e}");
        }
    }

    #[test]
    fn 引用符で書いたデータセット名() {
        let p = parse("STREAM a.'2024-01-01_tiles'; LOOKUP m.'01-マスタ' keep=v key=k; RUN;").unwrap();
        assert_eq!(p.stream.datasets, vec![DatasetItem::Name(s("a.2024-01-01_tiles"))]);
        assert_eq!(parse("STREAM b.'x y' keep=k; RUN;").unwrap().stream.datasets, vec![DatasetItem::Name(s("b.x y"))]);
        assert!(parse("STREAM a.'x y' c.d; RUN;").unwrap_err().message.contains("STREAM に書けるデータセットは 1 つです"));
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!() };
        assert_eq!(l.dataset, s("m.01-マスタ"));
        let p = parse("STREAM a.'2024-01'; RUN;").unwrap();
        assert_eq!(p.stream.dataset, s("a.2024-01"));
        let e = parse("STREAM a.'x.y'; RUN;").unwrap_err();
        assert!(e.message.contains("使えません"), "{e}");
    }

    #[test]
    fn 文字列の引用符を2つ重ねると引用符そのもの() {
        let p = parse("LIB a 'It''s';\nSTREAM x; RUN;").unwrap();
        assert_eq!(p.libnames[0].path, s("It's"));
    }

    #[test]
    fn エラー_文字列が閉じていない() {
        let e = parse("LIB a 'abc;\nFOREACH x; END;").unwrap_err();
        assert!(e.message.contains("終わり"), "{e}");
        assert_eq!((e.line, e.col), (1, 7));
    }

    #[test]
    fn エラー_libname_のフォルダが引用符で囲まれていない() {
        let e = parse("LIB a D:/data;\nSTREAM x; RUN;").unwrap_err();
        assert!(e.message.contains("引用符"), "{e}");
    }

    #[test]
    fn output() {
        let p = parse("STREAM 明細; LOOKUP マスタ keep=名前 key=id; Output 結果.明細; RUN;").unwrap();
        assert_eq!(p.stream.body.len(), 2);
        assert_eq!(p.stream.body[1], Stmt::Output(Output { out: Some(s("結果.明細")), keep: vec![], names: vec![], drop: vec![], append: false, modify_key: Vec::new(), update: false, delete: false, erase: false, insert: false, partition: vec![], file: None, line: 1 }));
        // 引用符で書いたデータセット名も使える
        let p = parse("STREAM 明細; OUTPUT 結果.'2026-12_明細' keep=a; RUN;").unwrap();
        assert_eq!(p.stream.body[0], Stmt::Output(Output { out: Some(s("結果.2026-12_明細")), keep: vec![s("a")], names: vec![s("a")], drop: vec![], append: false, modify_key: Vec::new(), update: false, delete: false, erase: false, insert: false, partition: vec![], file: None, line: 1 }));
        // 文の頭に GROUPBY を書くと集計（大文字小文字は区別しない）
        let p = parse("STREAM 明細; groupby 結果.月別 key=月 sum=売上; RUN;").unwrap();
        let Stmt::GroupBy(g) = &p.stream.body[0] else { panic!("GROUPBY のはず") };
        assert_eq!((g.out.as_str(), g.key.clone()), ("結果.月別", vec![s("月")]));
    }

    /// 出力先の無い OUTPUT は構文エラー（画面には出さない）。書き出さないときは _NULL_
    #[test]
    fn エラー_output_に出力先が無い() {
        for src in ["OUTPUT;", "output keep=(a b);", "OUTPUT drop=a;", "OUTPUT out=結果;", "OUTPUT '結果';", "OUTPUT key=a sum=b;"] {
            let e = parse(&format!("STREAM 明細; {src} RUN;")).unwrap_err();
            assert!(e.message.contains("OUTPUT には、出力先のデータセット名が必要です") && e.message.contains("OUTPUT _NULL_;"), "{src}: {e}");
        }
        let e = parse("STREAM 明細;\n  OUTPUT 結果.x;\n  OUTPUT keep=a;\nLIVE;").unwrap_err();
        assert!(e.line == 3 && e.message.contains("出力先のデータセット名が必要です"), "{e}");
        // 前の文の ; を忘れても、列の名前として読まない
        for src in ["OUTPUT;", "OUTPUT keep=a;"] {
            let e = parse(&format!("STREAM 明細;\n  LOOKUP m key=k keep=c\n  {src}\nRUN;")).unwrap_err();
            assert!(e.line == 2 && e.message.contains("; がありません"), "{src}: {e}");
        }
        let e = parse("STREAM 明細;\n  OUTPUT\nRUN;").unwrap_err();
        assert!(e.line == 2 && e.message.contains("; がありません"), "{e}");
    }

    /// OUTPUT _NULL_;: 書き出さない出力先（大文字小文字は区別しない。keep= / drop= は書ける。GROUPBY は書けない）
    #[test]
    fn 書き出さない_output() {
        for src in ["OUTPUT _NULL_;", "output _null_ keep=a;"] {
            let p = parse(&format!("STREAM 明細; {src} RUN;")).unwrap();
            assert!(matches!(&p.stream.body[0], Stmt::Output(o) if o.out.as_deref().is_some_and(is_null_output)), "{src}");
        }
        let e = parse("STREAM 明細; GROUPBY _NULL_ key=a sum=b; RUN;").unwrap_err();
        assert!(e.message.contains("出力先を _NULL_ にはできません"), "{e}");
    }

    #[test]
    fn エラー_output_の出力先を2つ書いた() {
        let e = parse("STREAM 明細; OUTPUT a b; RUN;").unwrap_err();
        assert_eq!(e.col, 21);
        assert!(e.message.contains("OUTPUT の出力先は1つだけ書きます"), "{e}");
    }

    /// 文の名前の短い形: どちらで書いても同じ文になる。同じ名前の変数には、今までどおり代入できる
    #[test]
    fn 文の名前の短い形() {
        let long = "LIB_W a 'x';\nSTREAM a.t keep=(k v);\n   LOOKUP a.m keep=x key=k;\n   FOREACH a.h keep=y key=k;\n   END;\n   RECALL key=k keep=n;\n   n ++;\n   OUTPUT a.o;\n   GROUPBY a.g key=k sum=v;\nRUN;\nAPPEND a.p;\n   k = 1;\n   INSERT;\nRUN;\nSTREAM a.o;\n   IF v > 1 THEN UPDATE drop=v;\n   IF v < 0 THEN DELETE;\n   ERASE a.q key=k;\nRUN;";
        let short = "lib_w a 'x';\nSTRM a.t keep=(k v);\n   LKUP a.m keep=x key=k;\n   FORE a.h keep=y key=k;\n   END;\n   RECL key=k keep=n;\n   n ++;\n   OUTP a.o;\n   GPBY a.g key=k sum=v;\nRUN;\nAPND a.p;\n   k = 1;\n   INSERT;\nRUN;\nstrm a.o;\n   IF v > 1 THEN UPDT drop=v;\n   IF v < 0 THEN DELT;\n   ERAS a.q key=k;\nRUN;";
        assert_eq!(parse_script(short).unwrap().steps, parse_script(long).unwrap().steps);
        // 短い形と同じ名前の変数（代入・式の中）
        let p = parse("STRM a.t;\n   outp = 1;\n   delt ++;\n   lib += outp;\n   gpby = delt + lib;\n   OUTP work.o keep=(outp delt lib gpby);\nRUN;").unwrap();
        assert_eq!(p.stream.body.len(), 5);
        // ; の書き忘れは、短い形でも見つける
        let e = parse("STRM a.t;\n   x = 1\n   GPBY work.g key=x;\nRUN;").unwrap_err();
        assert!(e.line == 2 && e.message.contains("; がありません"), "{e}");
        let e = parse("STRM a.t;\n   GPBY key=x;\nRUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY には、出力先のデータセット名が必要です"), "{e}");
    }

    #[test]
    fn エラー_group_by_の書く位置() {
        // GROUPBY の後ろには、出力先を書く。GROUP BY と分けては書けない
        let e = parse("STREAM 明細; GROUP BY 結果.月別 key=年月 sum=売上; RUN;").unwrap_err();
        assert!(e.message.contains("集計は、GROUPBY と 1 語で書きます（例: GROUPBY 結果.月別 key=月 sum=数量;）"), "{e}");
        let e = parse("STREAM 明細; GROUPBY key=年月 sum=売上; RUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY には、出力先のデータセット名が必要です"), "{e}");
        // OUTPUT の後ろには書けない（文の頭に書く）
        for src in ["OUTPUT 集計 GROUPBY key=年月 sum=売上;", "OUTPUT 集計 GROUPBY key=年月;", "OUTPUT GROUPBY key=年月;"] {
            let e = parse(&format!("STREAM 明細; {src} RUN;")).unwrap_err();
            assert!(e.message.contains("文の頭に GROUPBY を書きます（例: GROUPBY 結果.月別 key=月 sum=数量;）") || e.message.contains("出力先のデータセット名が必要です"), "{src}: {e}");
        }
        let e = parse("STREAM 明細; OUTPUT 集計 keep=年月 GROUPBY key=年月; RUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY は、文の頭に書きます"), "{e}");
        // 前の文の ; を忘れても、次の行の GROUPBY から別の文と分かる
        let e = parse("STREAM 明細;\n  x = 1\n  GROUPBY 集計 key=年月;\nRUN;").unwrap_err();
        assert!(e.message.contains("; がありません"), "{e}");
        // keep= / drop= は書けない
        let e = parse("STREAM 明細; GROUPBY 集計 key=年月 keep=年月; RUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY には keep= は書けません"), "{e}");
    }

    #[test]
    fn エラー_output_の未対応オプション() {
        let e = parse("STREAM 明細; OUTPUT a sortkey=x; RUN;").unwrap_err();
        assert!(e.message.contains("回す FOREACH だけです"), "{e}");
    }

    fn assign_expr(src: &str) -> Expr {
        let p = parse(&format!("STREAM 明細;\n x = {src};\nRUN;")).unwrap();
        let Stmt::Assign(a) = &p.stream.body[0] else { panic!("代入のはず") };
        assert_eq!(a.target, s("x"));
        assert_eq!(a.line, 2);
        a.expr.clone()
    }

    fn var(n: &str) -> Box<Expr> {
        Box::new(Expr::Var(s(n)))
    }

    #[test]
    fn 代入_リテラル() {
        assert_eq!(assign_expr("0"), Expr::Int(0));
        assert_eq!(assign_expr("1.5"), Expr::Float(1.5));
        assert_eq!(assign_expr("\"不明\""), Expr::Str(s("不明")));
        assert_eq!(assign_expr("'不明'"), Expr::Str(s("不明")));
        assert_eq!(assign_expr("住所"), Expr::Var(s("住所")));
    }

    #[test]
    fn 代入_掛け算は足し算より先() {
        // a + b * c → a + (b * c)
        assert_eq!(
            assign_expr("a + b * c"),
            Expr::Binary(BinOp::Add, var("a"), Box::new(Expr::Binary(BinOp::Mul, var("b"), var("c"))))
        );
    }

    #[test]
    fn 代入_同じ優先度は左から() {
        // a - b - c → (a - b) - c
        assert_eq!(
            assign_expr("a - b - c"),
            Expr::Binary(BinOp::Sub, Box::new(Expr::Binary(BinOp::Sub, var("a"), var("b"))), var("c"))
        );
    }

    #[test]
    fn 代入_括弧と単項マイナス() {
        assert_eq!(
            assign_expr("-(a + 1)"),
            Expr::Neg(Box::new(Expr::Binary(BinOp::Add, var("a"), Box::new(Expr::Int(1)))))
        );
    }

    #[test]
    fn 代入_空白なしでも読める() {
        assert_eq!(
            assign_expr("売上*1.1"),
            Expr::Binary(BinOp::Mul, var("売上"), Box::new(Expr::Float(1.1)))
        );
    }

    #[test]
    fn 加算文() {
        let p = parse("STREAM 明細;\n  件数 ++;\n  件数++;\nRUN;").unwrap();
        assert_eq!(
            p.stream.body,
            vec![
                Stmt::Increment(Increment { target: s("件数"), line: 2 }),
                Stmt::Increment(Increment { target: s("件数"), line: 3 }),
            ]
        );
    }

    #[test]
    fn 加算文_プラスイコール() {
        let p = parse("STREAM 明細;\n  累計 += 売上 * 2;\n  累計+=1;\nRUN;").unwrap();
        assert_eq!(
            p.stream.body,
            vec![
                Stmt::AddAssign(Assign {
                    target: s("累計"),
                    expr: Expr::Binary(BinOp::Mul, var("売上"), Box::new(Expr::Int(2))),
                    line: 2,
                }),
                Stmt::AddAssign(Assign { target: s("累計"), expr: Expr::Int(1), line: 3 }),
            ]
        );
    }

    fn bin(op: BinOp, l: Expr, r: Expr) -> Expr {
        Expr::Binary(op, Box::new(l), Box::new(r))
    }

    #[test]
    fn if_then_文1つ() {
        let p = parse("STREAM 明細;\n  IF a = 0 then 顧客名 = \"不明\";\nRUN;").unwrap();
        assert_eq!(
            p.stream.body,
            vec![Stmt::If(If {
                cond: bin(BinOp::Eq, Expr::Var(s("a")), Expr::Int(0)),
                then: vec![Stmt::Assign(Assign {
                    target: s("顧客名"),
                    expr: Expr::Str(s("不明")),
                    line: 2
                })],
                else_: vec![],
                line: 2,
            })]
        );
    }

    #[test]
    fn if_then_do_end_と入れ子() {
        let src = "STREAM 明細;
  IF 現住所 ^= 住所 then do;
     住所変更回数 ++;
     IF x > 1 THEN OUTPUT o;
     現住所 = 住所;
  END;
  OUTPUT p;
RUN;";
        let p = parse(src).unwrap();
        assert_eq!(p.stream.body.len(), 2);
        let Stmt::If(i) = &p.stream.body[0] else { panic!("IF のはず") };
        assert_eq!(i.cond, bin(BinOp::Ne, Expr::Var(s("現住所")), Expr::Var(s("住所"))));
        assert_eq!(i.then.len(), 3);
        assert!(matches!(&i.then[1], Stmt::If(inner) if inner.then.len() == 1));

        // 前順にたどると: IF, ++, IF(内), OUTPUT o, 代入, OUTPUT p
        let mut all = Vec::new();
        walk_stmts(&p.stream.body, &mut all);
        assert_eq!(all.len(), 6);
        assert!(matches!(all[3], Stmt::Output(o) if o.out.as_deref() == Some("o")));
    }

    #[test]
    fn 比較演算子() {
        for (src, op) in [
            ("a = 1", BinOp::Eq),
            ("a ^= 1", BinOp::Ne),
            ("a < 1", BinOp::Lt),
            ("a <= 1", BinOp::Le),
            ("a > 1", BinOp::Gt),
            ("a >= 1", BinOp::Ge),
            ("a>=1", BinOp::Ge),
        ] {
            assert_eq!(assign_expr(src), bin(op, Expr::Var(s("a")), Expr::Int(1)), "{src}");
        }
    }

    #[test]
    fn 論理演算子の優先順位() {
        // not a = 1 or b > 2 and c < 3  →  (not (a = 1)) or ((b > 2) and (c < 3))
        let e = assign_expr("not a = 1 or b > 2 AND c < 3");
        assert_eq!(
            e,
            bin(
                BinOp::Or,
                Expr::Not(Box::new(bin(BinOp::Eq, Expr::Var(s("a")), Expr::Int(1)))),
                bin(
                    BinOp::And,
                    bin(BinOp::Gt, Expr::Var(s("b")), Expr::Int(2)),
                    bin(BinOp::Lt, Expr::Var(s("c")), Expr::Int(3)),
                ),
            )
        );
    }

    #[test]
    fn 比較は算術より後() {
        // a + 1 > b * 2  →  (a + 1) > (b * 2)
        assert_eq!(
            assign_expr("a + 1 > b * 2"),
            bin(
                BinOp::Gt,
                bin(BinOp::Add, Expr::Var(s("a")), Expr::Int(1)),
                bin(BinOp::Mul, Expr::Var(s("b")), Expr::Int(2)),
            )
        );
    }

    #[test]
    fn 外周の_foreach_の_var_と_where() {
        let p = parse("\nSTREAM 明細 keep=(顧客ID 売上) where=(売上 >= 1000 and 年月 = '2026-11'); RUN;").unwrap();
        assert_eq!(p.stream.line, 2);
        assert_eq!(p.stream.var, vec![s("顧客ID"), s("売上")]);
        let w = p.stream.where_.unwrap();
        assert!(matches!(w, Expr::Binary(BinOp::And, _, _)), "{w:?}");

        // where= が先でもよい
        let p = parse("STREAM 明細 where=(a = 1) keep=b; RUN;").unwrap();
        assert_eq!(p.stream.var, vec![s("b")]);
        assert!(p.stream.where_.is_some());

        // オプションが無ければ keep= / where= なし
        let p = parse("STREAM 明細; RUN;").unwrap();
        assert!(p.stream.var.is_empty() && p.stream.where_.is_none());
    }

    #[test]
    fn lookup_と内側_foreach_の_var_と_where() {
        let p = parse(
            "STREAM 明細;
               LOOKUP m keep=名前 where=(有効 = 1) in=a key=id;
               FOREACH h where=(n > 0) keep=v key=id; END;
             RUN;",
        )
        .unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert_eq!(l.var, vec![s("名前")]);
        assert!(l.where_.is_some());
        let Stmt::ForEach(f) = &p.stream.body[1] else { panic!("内側 FOREACH のはず") };
        assert_eq!(f.spec.var, vec![s("v")]);
        assert!(f.spec.where_.is_some());
    }

    #[test]
    fn エラー_where_に_かっこが無い() {
        let e = parse("STREAM 明細 where=売上 > 1; RUN;").unwrap_err();
        assert!(e.message.contains("( ) で囲んで"), "{e}");
    }

    #[test]
    fn オプションは順不同() {
        let p = parse("STREAM 明細; LOOKUP m key=k in=f keep=v where=(a = 1); RUN;").unwrap();
        let Stmt::Lookup(l) = &p.stream.body[0] else { panic!("LOOKUP のはず") };
        assert_eq!(l.var, vec![s("v")]);
        assert_eq!(l.key, vec![KeyPair::same("k")]);
        assert!(l.where_.is_some());
    }

    #[test]
    fn エラー_データセット名の後の_かっこ() {
        // 以前のデータセットオプションの書き方は使えない（リファレンス 23.5）
        for src in [
            "STREAM 明細(keep=a); RUN;",
            "STREAM 明細; LOOKUP m(keep=v) key=k; RUN;",
            "STREAM 明細; FOREACH h(where=(n > 0)) keep=v key=id; END; RUN;",
        ] {
            let e = parse(src).unwrap_err();
            assert!(e.message.contains("データセット名の後に ( ) は書けません"), "{src}: {e}");
        }
    }

    #[test]
    fn エラー_stream_に使えないオプション() {
        let e = parse("STREAM 明細 in=f; RUN;").unwrap_err();
        assert!(e.message.contains("STREAM のオプション in= には対応していません"), "{e}");
    }

    #[test]
    fn 内側の_foreach() {
        let src = "STREAM 売上明細;
   FOREACH 顧客履歴 keep=住所 in=b key=顧客ID;
      IF 現住所 ^= 住所 then 住所変更回数 ++;
   END;
   OUTPUT o;
RUN;";
        let p = parse(src).unwrap();
        assert_eq!(p.stream.body.len(), 2);
        let Stmt::ForEach(f) = &p.stream.body[0] else { panic!("内側 FOREACH のはず") };
        assert_eq!(f.line, 2);
        assert_eq!(f.spec.dataset, s("顧客履歴"));
        assert_eq!(f.spec.in_flag, Some(s("b")));
        assert_eq!(f.body.len(), 1);
    }

    #[test]
    fn else_文1つと_else_do() {
        let p = parse(
            "STREAM 明細;
  IF a = 1 then x = 1; else x = 2;
  IF a = 1 then do; x = 1; y = 1; END; ELSE do; x = 2; END;
RUN;",
        )
        .unwrap();
        let Stmt::If(i) = &p.stream.body[0] else { panic!("IF のはず") };
        assert_eq!((i.then.len(), i.else_.len()), (1, 1));
        assert!(matches!(&i.else_[0], Stmt::Assign(a) if a.expr == Expr::Int(2)));
        let Stmt::If(i) = &p.stream.body[1] else { panic!("IF のはず") };
        assert_eq!((i.then.len(), i.else_.len()), (2, 1));
        assert_eq!(p.stream.body.len(), 2);
    }

    #[test]
    fn else_if_の連鎖() {
        let p = parse(
            "STREAM 明細;
  IF a >= 100 then 区分 = '大';
  ELSE IF a >= 10 then 区分 = '中';
  ELSE 区分 = '小';
RUN;",
        )
        .unwrap();
        assert_eq!(p.stream.body.len(), 1);
        let Stmt::If(i) = &p.stream.body[0] else { panic!("IF のはず") };
        let [Stmt::If(inner)] = i.else_.as_slice() else { panic!("ELSE の中は IF 1つのはず") };
        assert_eq!(inner.line, 3);
        assert!(matches!(inner.else_.as_slice(), [Stmt::Assign(a)] if a.expr == Expr::Str(s("小"))));
    }

    #[test]
    fn else_は近いほうの_if_に付く() {
        let p = parse("STREAM 明細; IF a then IF b then x = 1; else x = 2; RUN;").unwrap();
        let Stmt::If(outer) = &p.stream.body[0] else { panic!("IF のはず") };
        assert!(outer.else_.is_empty());
        let Stmt::If(inner) = &outer.then[0] else { panic!("IF のはず") };
        assert_eq!(inner.else_.len(), 1);
    }

    #[test]
    fn else_という変数への代入() {
        let p = parse("STREAM 明細; IF a then x = 1; else = 2; else ++; RUN;").unwrap();
        assert_eq!(p.stream.body.len(), 3);
        let Stmt::If(i) = &p.stream.body[0] else { panic!("IF のはず") };
        assert!(i.else_.is_empty());
        assert!(matches!(&p.stream.body[1], Stmt::Assign(a) if a.target == "else"));
    }

    #[test]
    fn else_の中も前順にたどる() {
        let p = parse("STREAM 明細; IF a then OUTPUT o1; else OUTPUT o2; OUTPUT o3; RUN;").unwrap();
        let mut all = Vec::new();
        walk_stmts(&p.stream.body, &mut all);
        let outs: Vec<_> = all
            .iter()
            .filter_map(|s| if let Stmt::Output(o) = s { o.out.as_deref() } else { None })
            .collect();
        assert_eq!(outs, ["o1", "o2", "o3"]);
    }

    #[test]
    fn エラー_対応する_if_が無い_else() {
        let e = parse("STREAM 明細;\n  x = 1;\n  else x = 2;\nRUN;").unwrap_err();
        assert!(e.message.contains("対応する IF 文がありません"), "{e}");
        assert_eq!(e.line, 3);
        // IF の後に別の文があると、その後の ELSE は IF に付かない
        let e = parse("STREAM 明細; IF a then x = 1; y = 1; else x = 2; RUN;").unwrap_err();
        assert!(e.message.contains("対応する IF 文がありません"), "{e}");
    }

    #[test]
    fn エラー_then_が無い() {
        let e = parse("STREAM 明細; IF a = 1 x = 2; RUN;").unwrap_err();
        assert!(e.message.contains("THEN"), "{e}");
    }

    #[test]
    fn エラー_do_に_end_が無い() {
        let e = parse("STREAM 明細; IF a = 1 then do; x = 2; RUN;").unwrap_err();
        assert!(e.message.contains("1行目の do を閉じる END; がありません"), "{e}");
    }

    #[test]
    fn エラー_キャレット単独() {
        let e = parse("STREAM 明細; x = ^a; RUN;").unwrap_err();
        assert!(e.message.contains("^="), "{e}");
    }

    #[test]
    fn キーワードと同じ名前の変数にも代入できる() {
        let p = parse("STREAM 明細; output = 1; RUN;").unwrap();
        assert!(matches!(&p.stream.body[0], Stmt::Assign(a) if a.target == "output"));
    }

    #[test]
    fn エラー_括弧が閉じていない() {
        let e = parse("STREAM 明細; x = (a + 1; RUN;").unwrap_err();
        assert!(e.message.contains(")"), "{e}");
    }

    #[test]
    fn エラー_式の途中で終わる() {
        let e = parse("STREAM 明細; x = a + ; RUN;").unwrap_err();
        assert!(e.message.contains("式が必要"), "{e}");
    }

    /// オプションの値は、1つならそのまま、2つ以上なら ( ) で囲む
    #[test]
    fn 値が2つ以上なら括弧で囲む() {
        // ( ) の中は、行をまたいでも、1つでもよい
        let body = "RECALL key=(a) keep=(b c); LOOKUP m key=(k\n l) keep=(x); LOOKUP m key=k keep=x in=f; OUTPUT o keep=(a); GROUPBY p key=(a b) sum=(c d) max=c;";
        let p = parse(&format!("STREAM 明細 keep=(a b); {body} RUN;")).unwrap();
        let Stmt::Recall(r) = &p.stream.body[0] else { panic!() };
        assert_eq!((r.key.clone(), r.var.clone()), (vec![s("a")], vec![s("b"), s("c")]));
        let Stmt::GroupBy(g) = &p.stream.body[4] else { panic!() };
        assert_eq!(g.key, [s("a"), s("b")]);

        for (stmt, line, message) in [
            ("OUTPUT o keep=a b;", 2, "keep= に2つ以上書くときは ( ) で囲みます（例: keep=(a b)）"),
            ("GROUPBY o key=a b sum=c;", 2, "key= に2つ以上書くときは ( ) で囲みます（例: key=(a b)）"),
            // 次の行に続けると、; の書き忘れ。文の始まりでなければ ( ) の書き方も添える
            ("OUTPUT o keep=a\n b;", 2, "この行の終わりに ; がありません（この後に「b」があります）。keep= に2つ以上書くなら ( ) で囲みます（例: keep=(a b)）"),
            ("LOOKUP m key=k keep=x\n OUTPUT;", 2, "この行の終わりに ; がありません（この後に「OUTPUT」があります）"),
            ("LOOKUP sys.for keep=i rows=3\n b;", 2, "この行の終わりに ; がありません"),
            // ) の書き忘れは、( を指す
            ("OUTPUT o keep=(a b;", 2, "keep=( に対応する ) がありません"),
            ("LOOKUP m keep=(x key=k;", 2, "keep=( に対応する ) がありません"),
            ("LOOKUP m key=(a -> k keep=x;", 2, "key=( に対応する ) がありません"),
            ("OUTPUT o keep=(a, b);", 2, ", を書かずに空白で区切ります"),
            ("OUTPUT o keep=();", 2, "( ) の中に変数がありません"),
            ("OUTPUT o drop=();", 2, "( ) の中に名前がありません"),
            // OUTPUT の -> は、変数に付ける列名
            ("OUTPUT o keep=(a <- b);", 2, "keep= は「変数 -> 列名」の向きで書きます（書き出すときに、その列名を付けます"),
            ("OUTPUT o keep=(a ->);", 2, "keep= の「a ->」の後に、出力の列名が必要です"),
            ("OUTPUT o drop=(a -> b);", 2, "drop=( ) の中には名前"),
            ("LOOKUP m key=k drop=a;", 2, "LOOKUP に drop= は書けません。受け取る列を keep= に書きます"),
            ("FOREACH m key=k drop=a; END;", 2, "FOREACH に drop= は書けません"),
            ("RECALL key=k keep=(a -> b);", 2, "RECALL の keep= には -> を書けません"),
            ("GROUP BY o key=a;", 2, "GROUPBY と 1 語で"),
        ] {
            let e = parse(&format!("STREAM 明細;\n{stmt}\nRUN;")).unwrap_err();
            assert!(e.line == line && e.message.contains(message), "{stmt}: {e}");
        }
    }

    #[test]
    fn エラー_数値の書き方() {
        let e = parse("STREAM 明細; x = 1.2.3; RUN;").unwrap_err();
        assert!(e.message.contains("数値"), "{e}");
    }

    #[test]
    fn group_by() {
        let item = |v: &str| AggItem { var: s(v), name: None };
        let p = parse("STREAM 明細;\n  GROUPBY work.集計 KEY=(年月 店) sum=(売上 数量) max=売上;\nRUN;").unwrap();
        assert_eq!(
            p.stream.body,
            vec![Stmt::GroupBy(GroupBy {
                key: vec![s("年月"), s("店")],
                aggs: vec![(AggFunc::Sum, vec![item("売上"), item("数量")]), (AggFunc::Max, vec![item("売上")])],
                out: s("work.集計"),
                partition: vec![],
                line: 2,
            })]
        );
    }

    #[test]
    fn group_by_の_key_は必須() {
        let e = parse("STREAM 明細; GROUPBY 集計 sum=売上; RUN;").unwrap_err();
        assert!(e.message.contains("GROUPBY には key= が必要です"), "{e}");
        let e = parse("STREAM 明細; GROUPBY 集計 key=年月 avg=売上; RUN;").unwrap_err();
        assert!(e.message.contains("avg="), "{e}");
    }

    #[test]
    fn group_という変数への代入は_group_by_ではない() {
        let p = parse("STREAM 明細; group = 1; RUN;").unwrap();
        assert!(matches!(p.stream.body[0], Stmt::Assign(_)));
    }
    #[test]
    fn データセットの並び() {
        let items = |src: &str| parse(src).unwrap().stream.datasets;
        // 書けるデータセットは 1 つ。- は名前の一部（番号の範囲の書き方は無い）
        assert_eq!(items("STREAM 月.m2610; RUN;"), [DatasetItem::Name(s("月.m2610"))]);
        assert_eq!(items("STREAM 月.m2610-m2701 where=(x = 1); RUN;"), [DatasetItem::Name(s("月.m2610-m2701"))]);
        assert_eq!(items("STREAM 公開.taxi_2024-01; RUN;"), [DatasetItem::Name(s("公開.taxi_2024-01"))]);
        // 前方一致（名前の頭:）。1レベル名（work）にも書ける
        assert_eq!(items("STREAM 月.m26:; RUN;"), [DatasetItem::Prefix { prefix: s("月.m26") }]);
        assert_eq!(items("STREAM w_: keep=a; RUN;"), [DatasetItem::Prefix { prefix: s("w_") }]);
        // データセット型のバインド変数（ライブラリ名.@名前。work は @名前）。置き換える前は、書いたとおりの名前
        assert_eq!(items("BIND ds 対象 = (m2610 m2611);\nSTREAM 月.@対象; RUN;"), [DatasetItem::Name(s("月.@対象"))]);
        assert_eq!(items("BIND ds 対象 = (m2610 m2611);\nSTREAM @対象; RUN;"), [DatasetItem::Name(s("@対象"))]);
        let p = parse("STREAM 月.m26 filename=元; RUN;").unwrap();
        assert_eq!(p.stream.dataset, "月.m26");
        assert_eq!(p.stream.filename, Some(s("元")));
        // 2 つ以上は書けない（2 つ目の所を示す）
        for src in ["STREAM 月.m2610 月.m2701; RUN;", "STREAM 月.m26: 月.特別; RUN;", "STREAM 月.m2610\n   月.m2611 keep=a; RUN;"] {
            let e = parse(src).unwrap_err();
            assert!(e.message.contains("STREAM に書けるデータセットは 1 つです（2 個書いてあります）。何個も読むときは、名前の頭（例: STREAM 売上.明細_:;）か、データセット型のバインド変数"), "{src}: {e}");
        }
        assert_eq!(parse("STREAM 月.m2610 月.m2701; RUN;").unwrap_err().col, 16);
        // バインド変数の値には、ライブラリ名を付けない
        for src in ["BIND ds 対象 = 月.m2610;\nSTREAM 月.@対象; RUN;", "BIND ds 対象 = (m2610 月.m2611);\nSTREAM 月.@対象; RUN;"] {
            assert!(parse(src).unwrap_err().message.contains("ライブラリ名を付けずに、データセットの名前だけを入れます"), "{src}");
        }
        // @ の書き方の誤り
        for src in ["BIND ds 対象 = a;\nSTREAM 月.@対象:; RUN;", "BIND ds 対象 = a;\nSTREAM 月.@; RUN;", "BIND ds 対象 = a;\nSTREAM @月.対象; RUN;"] {
            assert!(parse(src).is_err(), "{src}");
        }
    }

    #[test]
    fn エラー_データセットの並び() {
        let err = |src: &str| parse(src).unwrap_err().to_string();
        // ワイルドカード（* ?）と、途中の : は書けない。前方一致の : は、名前の最後にだけ
        for src in ["STREAM 月.m26*; RUN;", "STREAM 月.*_x?; RUN;", "STREAM 月*.a; RUN;", "STREAM 月.a:b; RUN;", "STREAM 月.a::; RUN;"] {
            let e = err(src);
            assert!(e.contains("に * ? は書けません（名前の頭で選ぶときは、最後に : を付けて STREAM ライブラリ.名前の頭:; と書きます"), "{src}: {e}");
        }
        assert!(err("STREAM 月.:; RUN;").contains(": の前に、データセットの名前の頭を書きます"));
        assert!(err("STREAM :; RUN;").contains(": の前に、データセットの名前の頭を書きます"));
        // 前方一致は、STREAM のデータセットの並びにだけ書ける
        for src in ["STREAM a; LOOKUP 月.m26: keep=x key=k; OUTPUT work.o; RUN;", "STREAM a; FOREACH 月.m26: keep=x; END; OUTPUT work.o; RUN;", "STREAM a; OUTPUT 月.m26:; RUN;", "APPEND 月.m26:; x = 1; INSERT; RUN;"] {
            assert!(parse(src).is_err(), "{src}");
        }
        assert!(err("STREAM 月.a filename=x y; RUN;").contains("filename= には変数名を1つ書きます"));
        assert!(err("STREAM keep=x; RUN;").contains("データセット名が必要です"));
    }

    /// 入れ子は 100 段まで、ELSE IF の連なりと1つの文の演算子は 1万個まで（深すぎて落ちるのを防ぐ。spec §8）。
    /// 上限いっぱいは関数を深く呼び重ねるので、大きな作業領域のスレッドで確かめる（実行ファイルと同じ 256 MB）
    #[test]
    fn 入れ子と連なりの上限() {
        let check = || {
            let wrap = |body: String| format!("STREAM sys.for keep=i rows=1;\n{body}RUN;\n");
            let parens = |n: usize| wrap(format!("  x = {}1{};\n", "(".repeat(n), ")".repeat(n)));
            assert!(parse(&parens(MAX_NEST)).is_ok());
            let e = parse(&parens(MAX_NEST + 1)).unwrap_err().to_string();
            assert!(e.contains("入れ子が深すぎます（括弧・関数・IF・DO・FOREACH の入れ子は 100 段まで）"), "{e}");
            // 関数・NOT・- も入れ子に数える
            let calls = |n: usize| wrap(format!("  x = {}1{};\n", "abs(".repeat(n), ")".repeat(n)));
            assert!(parse(&calls(MAX_NEST)).is_ok());
            assert!(parse(&calls(MAX_NEST + 1)).is_err());
            assert!(parse(&wrap(format!("  x = {}1;\n", "- ".repeat(MAX_NEST + 1)))).is_err());
            // IF・DO・内側の FOREACH・値の繰り返しの入れ子
            let ifs = |n: usize| wrap(format!("{}  x = 1;\n{}", "IF i = 1 THEN DO;\n".repeat(n), "END;\n".repeat(n)));
            assert!(parse(&ifs(MAX_NEST)).is_ok());
            assert!(parse(&ifs(MAX_NEST + 1)).unwrap_err().to_string().contains("入れ子が深すぎます"));
            let loops = |n: usize| wrap(format!("{}  x = 1;\n{}", "FOREACH v in (1 .. 2);\n".repeat(n), "END;\n".repeat(n)));
            assert!(parse(&loops(MAX_NEST)).is_ok());
            assert!(parse(&loops(MAX_NEST + 1)).is_err());
            // THEN の後の IF（DO なし）も入れ子
            assert!(parse(&wrap(format!("  {}x = 1;\n", "IF i = 1 THEN ".repeat(MAX_NEST + 1)))).is_err());
            // ELSE IF の連なりは入れ子に数えない（1万個まで）
            let chain = |n: usize| {
                let mut s = String::from("  IF i = 0 THEN x = 0;\n");
                for k in 1..=n {
                    s.push_str(&format!("  ELSE IF i = {k} THEN x = {k};\n"));
                }
                wrap(s)
            };
            assert!(parse(&chain(MAX_CHAIN)).is_ok());
            let e = parse(&chain(MAX_CHAIN + 1)).unwrap_err().to_string();
            assert!(e.contains("ELSE IF の連なりが長すぎます（10000 個まで。値の対応表なら、参照データにして LOOKUP で引けます）"), "{e}");
            // ELSE IF の連なりの中の THEN の中で、新しい連なりを数え直す
            let nested = wrap(format!("  IF i = 0 THEN DO;\n  IF i = 0 THEN x = 0;\n{}  END;\n{}", "  ELSE IF i = 1 THEN x = 1;\n".repeat(6000), "  ELSE IF i = 1 THEN x = 1;\n".repeat(6000)));
            assert!(parse(&nested).is_ok());
            // 1つの文の演算子は 1万個まで（文ごとに数え直す）
            let ops = |n: usize| format!("  x = 1{};\n", " + 1".repeat(n));
            assert!(parse(&wrap(ops(MAX_CHAIN))).is_ok());
            assert!(parse(&wrap(ops(MAX_CHAIN) + &ops(MAX_CHAIN))).is_ok());
            let e = parse(&wrap(ops(MAX_CHAIN + 1))).unwrap_err().to_string();
            assert!(e.contains("式が長すぎます（1つの文の演算子は 10000 個まで）"), "{e}");
        };
        std::thread::Builder::new().stack_size(256 << 20).spawn(check).unwrap().join().unwrap();
    }
}
