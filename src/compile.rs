//! コンパイルフェーズ（spec §3.2「PDV の詳細」）。
//!
//! 実行前に、PDV に乗る全変数とその型を確定し、各文が使う変数を番号（スロット）に変換する。
//! 実行時は名前ではなく番号で PDV を読み書きするので、1行ごとの名前探しが不要になる。
//!
//! ここで検出するエラー:
//! - STREAM の keep= の列が入力データに無い・重複している、where= の列が無い・条件にならない型
//! - LOOKUP / 内側 FOREACH の参照データに key= / keep= / where= の列が無い、where= が条件にならない型
//! - key= の列が PDV に無い、または参照データ側と型の種類が違う
//! - keep= の変数が既に PDV にあり、型の種類が違う
//! - in= の変数名が、他の in= や PDV の変数と重複している
//! - 代入: 式の中の変数が無い、型の合わない演算、既存の変数と型が合わない代入
//!
//! 代入で新しく作る変数の型は、最初に現れる代入の右辺の型で決まる（spec §3.2）。
//! 式の中で使える変数は、入力列・keep=・in=、およびその文より前の代入で作られた変数。

use std::collections::{HashMap, HashSet};

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Expr as DfExpr;

use crate::expr::{compile_expr, is_condition, CExpr};
use crate::names::{case_groups, find, fold, same, Found};
use crate::parser::{
    walk_stmts, AggFunc, Expr, GroupBy, InnerForEach, IterSource, Iterate, KeyPair, KeyValue, Lookup, Program, Recall, Stmt, VdsColumn, VdsDef,
    VdsType, STEP_VAR,
};
use crate::pushdown::{split_where, SplitWhere};
use crate::pandora::show_value;
use crate::value::{compare_origins, Kind, Origin, Value};
use crate::sys_ds::{resolve_sys, SysDs};
use crate::virtual_ds::{column_kind, VCall, VColumn, VSource, COUNTER};

/// PDV の変数1つ
#[derive(Debug, Clone)]
pub struct Var {
    pub name: String,
    pub kind: Kind,
    /// 出力するときの Arrow 型（最初に登場したときの型）
    pub data_type: DataType,
    /// in= の変数か（OUTPUT には含めない）
    pub is_flag: bool,
    /// ベクトルの出自（どのモデルで作ったか。分からない・ベクトルでないなら None）
    pub origin: Option<Origin>,
}

/// コンパイル済みの繰り返す値の並び（リファレンス 23.1）
#[derive(Debug, Clone, PartialEq)]
pub enum PIter {
    /// 開始 .. 終了（両端を含む。整数か日付）
    Range(CExpr, CExpr),
    /// 値, 値, ...（to_float なら整数の値を実数にして入れる）
    List { values: Vec<CExpr>, to_float: bool },
}

/// 番号付きにした文
#[derive(Debug, Clone, PartialEq)]
pub enum PStmt {
    Lookup {
        /// 何番目の LOOKUP か（ハッシュテーブルの番号）
        index: usize,
        key_slots: Vec<usize>,
        var_slots: Vec<usize>,
        flag_slot: Option<usize>,
        /// 仮想データセットなら、その呼び出し（None なら Parquet のハッシュテーブルで引く）
        vcall: Option<Box<VCall>>,
        /// keep= が外周の入力の列を上書きするなら、その情報（統計・パンドラの箱で知らせる）
        overwrite: Option<Box<Overwrite>>,
        /// key= にベクトルがあるなら、その情報（いちばん近い1行を選ぶ。リファレンス 19.5）
        near: Option<Box<Near>>,
        line: usize,
    },
    Output {
        /// 何番目の OUTPUT か（出力先の番号）
        index: usize,
        /// 文の行番号（書き出しで日時の細かい部分を切り捨てたときに、パンドラの箱に書く）
        line: usize,
        /// この行の処理を、ここで終える（UPDATE・DELETE。次の行に移る。リファレンス 7章）
        end_row: bool,
    },
    /// 変数 = 式;
    Assign {
        slot: usize,
        expr: CExpr,
        /// 整数の結果を実数の変数に入れるとき true
        to_float: bool,
        /// 文の行番号（実行時エラーの表示用）
        line: usize,
    },
    /// 加算文 変数 += 式; / 変数 ++;（SAS の加算文と同じく、NULL は 0 とみなす）
    AddAssign {
        slot: usize,
        expr: CExpr,
        /// 変数が実数なら true（結果を実数にする）
        target_float: bool,
        line: usize,
    },
    /// IF 条件 THEN ... [ELSE ...]（条件が真なら then、偽なら else_ を実行。NULL は偽）
    If {
        cond: CExpr,
        then: Vec<PStmt>,
        else_: Vec<PStmt>,
        /// 文の行番号（パンドラの箱の表示用）
        line: usize,
    },
    /// 内側の FOREACH（キーに該当するレコードを1つずつ keep= へ入れて body を繰り返す）
    ForEach {
        /// 何番目の参照データか（LOOKUP と共通の番号）
        index: usize,
        key_slots: Vec<usize>,
        var_slots: Vec<usize>,
        flag_slot: Option<usize>,
        /// 仮想データセットなら、その呼び出し（None なら Parquet のハッシュテーブルで引く）
        vcall: Option<Box<VCall>>,
        /// keep= が外周の入力の列を上書きするなら、その情報（統計・パンドラの箱で知らせる）
        overwrite: Option<Box<Overwrite>>,
        /// key= にベクトルがあるなら、その情報（近い順に回す。リファレンス 19.5）
        near: Option<Box<Near>>,
        body: Vec<PStmt>,
        line: usize,
    },
    /// 繰り返し（FOREACH 変数 in (...)。リファレンス 23.1）。値を1つずつ slot に入れて body を繰り返す
    Iterate {
        slot: usize,
        source: PIter,
        body: Vec<PStmt>,
        /// 文の行番号（実行時エラーの表示用）
        line: usize,
        /// エラー表示用の変数名
        var: String,
    },
    /// GROUPBY（その時点の PDV の値を集計に加える。集計の内容は Plan::groups[index]）
    GroupBy {
        index: usize,
        line: usize,
    },
    /// RECALL（キーで表を引いて keep= に入れ、行の終わりに覚え直す。spec §3.8）
    Recall {
        /// 何番目の RECALL か（表の番号。Plan::recalls の番号）
        index: usize,
        key_slots: Vec<usize>,
        var_slots: Vec<usize>,
        flag_slot: Option<usize>,
        line: usize,
    },
}

impl PStmt {
    /// 文の行番号
    pub fn line(&self) -> usize {
        match self {
            PStmt::Lookup { line, .. }
            | PStmt::Output { line, .. }
            | PStmt::Assign { line, .. }
            | PStmt::AddAssign { line, .. }
            | PStmt::If { line, .. }
            | PStmt::ForEach { line, .. }
            | PStmt::Iterate { line, .. }
            | PStmt::GroupBy { line, .. }
            | PStmt::Recall { line, .. } => *line,
        }
    }
}

/// LOOKUP / 内側 FOREACH の key= にベクトルの列を書いたときの情報（リファレンス 19.5）。
/// key_slots には等しさの鍵だけが入り、ベクトルの鍵はここに入る
#[derive(Debug, Clone, PartialEq)]
pub struct Near {
    /// 探すベクトルの変数（スロット）
    pub slot: usize,
    /// keep= の何番目が近さ（cosine）か
    pub cosine: Option<usize>,
    /// FOREACH の rows=（近い順に何行まで回すか。None なら全部）
    pub rows: Option<CExpr>,
}

/// LOOKUP / 内側 FOREACH の keep= が外周の入力の列を上書きするときの情報。
/// 見つかって上書きした回数は統計に、見つからずに入力の値を NULL にしたことはパンドラの箱に入れる
#[derive(Debug, Clone, PartialEq)]
pub struct Overwrite {
    pub line: usize,
    /// 文の説明（例: LOOKUP 例.新マスタ）
    pub label: String,
    /// 上書きする入力の列: (スロット, 箱に書く「何が起きたか」)
    pub columns: Vec<(usize, String)>,
    /// 上書きする入力の列の名前（統計の表示用）
    pub names: Vec<String>,
    /// key= の変数（箱の例の表示用）: (スロット, 変数名)
    pub keys: Vec<(usize, String)>,
}

/// RECALL 1つ分（行の終わりに覚え直す変数と、統計の表示用の行番号）
#[derive(Debug, Clone, PartialEq)]
pub struct RecallSpec {
    pub line: usize,
    /// key= の変数の場所（ディスクに書き出すときの列の種類に使う）
    pub key_slots: Vec<usize>,
    pub var_slots: Vec<usize>,
    /// conflict=（並列のときだけ。key= の先頭に _PARALLEL_ID_ を加えて領域ごとに覚え、同じキーが2つの領域に出てきたかを実行後に調べる）
    pub conflict: Option<crate::parser::Conflict>,
    /// key= の変数名（conflict= の知らせの表示用）
    pub key_names: Vec<String>,
}

/// 集計1つ分（GROUPBY の sum=売上 など）
#[derive(Debug, Clone, PartialEq)]
pub struct AggSpec {
    pub func: AggFunc,
    /// 集計する変数のスロット
    pub slot: usize,
    /// 出力の列名・型
    pub name: String,
    pub kind: Kind,
    pub data_type: DataType,
}

/// GROUPBY 1つ分（リファレンス 5章）
#[derive(Debug, Clone, PartialEq)]
pub struct GroupSpec {
    pub key_slots: Vec<usize>,
    pub aggs: Vec<AggSpec>,
    /// 文の行番号（実行時エラーの表示用）
    pub line: usize,
}

/// OUTPUT の書き出す変数（リファレンス 4.2）
#[derive(Debug, Clone, PartialEq)]
pub struct OutputCols {
    pub slots: Vec<usize>,
    /// 書き出すときの列名（slots と同じ長さ）
    pub names: Vec<String>,
    /// keep= / drop= の指定（統計・エラー表示用。例: "keep=(年月 id)"）。None なら指定なし（全部の変数）
    pub spec: Option<String>,
    /// 文の行番号
    pub line: usize,
    /// INSERT 文（足したことを、新しい版として残す）
    pub insert: bool,
}

/// コンパイル結果
/// バインド変数の型（宣言の型の名前は CSV の定義と同じ）を、変数の型の種類にする
pub fn bind_kind(ty: crate::parser::CsvType) -> Kind {
    use crate::parser::CsvType;
    match ty {
        CsvType::Str => Kind::Str,
        CsvType::Int => Kind::Int,
        CsvType::Float => Kind::Float,
        CsvType::Bool => Kind::Bool,
        CsvType::Date => Kind::Date,
        CsvType::DateTime => Kind::Timestamp,
    }
}

#[derive(Debug)]
pub struct Plan {
    /// PDV の変数（登場順）
    pub vars: Vec<Var>,
    /// STREAM で読み込む列（この順に読む）。
    /// 先頭から input_slots.len() 個が PDV に入る列、残りは where= の残りの条件だけで使う列
    pub read_columns: Vec<String>,
    /// read_columns の各列の型の種類
    pub read_kinds: Vec<Kind>,
    /// 入力のデータセットがそろって持っているはずの列（使わない列も含む。2つ目以降のデータセットを確かめるのに使う）
    pub source_columns: Vec<(String, Kind)>,
    /// 読み込んだ列 i が入る PDV のスロット（i < input_slots.len()）
    pub input_slots: Vec<usize>,
    /// STREAM の where= のうち、DataFusion に渡す部分（読み込み時に絞り込む）
    pub pushed_where: Option<DfExpr>,
    /// STREAM の where= のうち、エンジン内で評価する残り（読み込んだ行（read_columns の並び）に対して評価する）
    pub where_: Option<CExpr>,
    pub stmts: Vec<PStmt>,
    /// GROUPBY（文を前順にたどった順）
    pub groups: Vec<GroupSpec>,
    /// STREAM が仮想データセットなら、その呼び出し（作った行の keep= の値が input_slots に入る）
    pub input_vcall: Option<Box<VCall>>,
    /// parallel=file（データセットごとに並列に処理する。spec §4）
    pub parallel: bool,
    /// filename= の変数のスロット（読んでいるデータセットの名前を入れる。spec §4.1）
    pub filename_slot: Option<usize>,
    /// _PARALLEL_ID_ のスロット（並列の領域の番号。1 から。並列でなければ常に 1 で、出力しない。spec §4）
    pub parallel_id_slot: Option<usize>,
    /// RECALL（文を前順にたどった順）
    pub recalls: Vec<RecallSpec>,
    /// OUTPUT 文ごとの、書き出す変数（文を前順にたどった順。keep= / drop= を当てはめたもの）。
    /// 実行時に、同じ出力先の文をまとめて出力先ごとの並びに置き換える（exec）
    pub outputs: Vec<OutputCols>,
    /// 統計に出す注意（文の行, 文章）。ベクトルの出自が分からないまま比べた、など
    pub notes: Vec<(usize, String)>,
}

impl Plan {
    /// OUTPUT に含める変数のスロット（in= の変数を除く、登場順）
    pub fn output_slots(&self) -> Vec<usize> {
        (0..self.vars.len()).filter(|&i| !self.vars[i].is_flag).collect()
    }

    /// 指定したスロットの変数からなるスキーマ
    pub fn schema_of(&self, slots: &[usize]) -> Schema {
        Schema::new(
            slots
                .iter()
                .map(|&i| {
                    let field = Field::new(&self.vars[i].name, self.vars[i].data_type.clone(), true);
                    // ベクトルの出自は、列のメタデータに書く
                    match &self.vars[i].origin {
                        Some(origin) => origin.apply(field),
                        None => field,
                    }
                })
                .collect::<Vec<_>>(),
        )
    }
}

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// Plan エラーのメッセージ本文だけを取り出す（行番号を前に付け直すため）
fn strip_plan(e: &DataFusionError) -> String {
    match e {
        DataFusionError::Plan(m) => m.clone(),
        other => other.to_string(),
    }
}

/// 参照データ（LOOKUP / 内側 FOREACH）の種類と列の情報
#[derive(Debug, Clone)]
pub enum SourceSchema<'a> {
    /// Parquet のデータセット（スキーマ）
    Parquet(&'a Schema),
    /// 仮想データセット（組み込み・ユーザー定義。spec §3A）
    Virtual(VSource),
}

/// PDV の変数の一覧（名前 → スロット）
#[derive(Clone)]
struct Vars {
    vars: Vec<Var>,
    index: HashMap<String, usize>,
    /// 変数の並びの繰り返し（FOREACH v in (of ...)）の別名 → その回の変数のスロット（リファレンス 23.2）
    aliases: HashMap<String, usize>,
    /// 変数の並びの繰り返しで本体を写すとき、2回目以降に作り直さずに使う in= の変数の名前
    reuse_flags: HashSet<String>,
    /// 代入で型の決まった変数 → その代入（型の誤りの案内に使う）。RECALL の変数は、最初の代入を見るまで None
    made: HashMap<usize, Option<Made>>,
    /// 統計に出す注意（文の行, 文章）。ベクトルの出自が分からないまま比べた、など
    notes: Vec<(usize, String)>,
}

/// 変数の型を決めた代入
#[derive(Clone, Debug)]
struct Made {
    line: usize,
    /// 右辺が整数の定数なら、その値
    int: Option<i64>,
}

/// 名前の表（index・aliases・reuse_flags）は、大文字小文字をそろえた名前で引く（spec §3.2）。
/// 変数の書き方（Var.name）は最初に作ったときのまま
impl Vars {
    fn get(&self, name: &str) -> Option<usize> {
        let key = fold(name);
        self.aliases.get(&key).or_else(|| self.index.get(&key)).copied()
    }

    /// 別名を除いた PDV の変数
    fn slot(&self, name: &str) -> Option<usize> {
        self.index.get(&fold(name)).copied()
    }

    /// 代入したことを覚える（型を決めた最初の代入だけ）
    fn assigned(&mut self, slot: usize, new: bool, line: usize, expr: &Expr) {
        if new || matches!(self.made.get(&slot), Some(None)) {
            let int = if let Expr::Int(n) = expr { Some(*n) } else { None };
            self.made.insert(slot, Some(Made { line, int }));
        }
    }

    /// 整数の変数に実数を入れようとしたときの直し方
    fn float_hint(&self, slot: usize) -> String {
        let name = &self.vars[slot].name;
        match self.made.get(&slot) {
            Some(Some(Made { line, int: Some(n) })) => format!("。型は {line}行目の {n} で整数に決まりました。小数も入れるなら、そこを {n}.0 と書いてください"),
            Some(Some(Made { line, int: None })) => format!("。型は {line}行目の代入で整数に決まりました。小数を捨ててよければ int( ) で囲み、残すなら {line}行目の右辺に 1.0 を掛けて実数にしてください"),
            _ => format!("。「{name}」の型は、入力の列などで整数に決まっています。小数を捨ててよければ int( ) で囲み、残すなら別の名前の変数に入れてください"),
        }
    }

    /// 統計に出す注意を足す（同じ文は1回だけ。下見と本番で2回コンパイルするため）
    fn note(&mut self, line: usize, text: String) {
        if !self.notes.iter().any(|(l, t)| *l == line && *t == text) {
            self.notes.push((line, text));
        }
    }

    /// 変数 slot にベクトルを入れる: 出自（incoming）を合わせる。新しい変数なら、その出自になる。
    /// 既にある変数に、別のモデルのベクトルを入れるのはエラー（型の違いと同じ扱い）。どちらかが分からなければ、分からない、になる
    fn set_origin(&mut self, slot: usize, incoming: Option<Origin>, new: bool) -> std::result::Result<(), String> {
        let var = &mut self.vars[slot];
        if new {
            var.origin = incoming;
            return Ok(());
        }
        match (&var.origin, &incoming) {
            (Some(a), Some(b)) if !a.same(b) => Err(format!(
                "変数「{}」には、別のモデルで作ったベクトルが入っています（今: {}、入れようとしたもの: {}）。別の名前の変数に入れてください",
                var.name,
                a.label(),
                b.label()
            )),
            (Some(_), Some(_)) | (None, None) => Ok(()),
            _ => {
                var.origin = None;
                Ok(())
            }
        }
    }

    /// 式の中の cosine(変数, 変数) について、2つのベクトルの出自を確かめる（違えばエラー。分からなければ統計に出す）
    fn check_cosine(&mut self, expr: &Expr, line: usize) -> std::result::Result<(), String> {
        let mut calls = Vec::new();
        cosine_calls(expr, &mut calls);
        for (a, b) in calls {
            let origin = |name: &str| self.get(name).and_then(|s| self.vars[s].origin.clone());
            if let Some(note) = compare_origins(&a, origin(&a).as_ref(), &b, origin(&b).as_ref())? {
                self.note(line, format!("cosine: {note}"));
            }
        }
        Ok(())
    }

    fn add(&mut self, var: Var) -> usize {
        let slot = self.vars.len();
        self.index.insert(fold(&var.name), slot);
        self.vars.push(var);
        slot
    }
}

/// 式の中の、値の多いバインド変数（in ( ) の中で、ハッシュテーブルで引くもの）を集める
pub(crate) fn bind_sets(expr: &Expr, out: &mut Vec<std::sync::Arc<crate::bind_set::BindSet>>) {
    match expr {
        Expr::BindSet(set) => {
            if !out.iter().any(|s| s.name == set.name) {
                out.push(set.clone());
            }
        }
        Expr::Call(_, args) => args.iter().for_each(|a| bind_sets(a, out)),
        Expr::Neg(e) | Expr::Not(e) | Expr::IsNull(e, _) => bind_sets(e, out),
        Expr::In(e, values, _) => {
            bind_sets(e, out);
            values.iter().for_each(|v| bind_sets(v, out));
        }
        Expr::Binary(_, a, b) => {
            bind_sets(a, out);
            bind_sets(b, out);
        }
        _ => {}
    }
}

/// 式の中の cosine(変数, 変数) の、2つの変数の名前を集める
fn cosine_calls(expr: &Expr, out: &mut Vec<(String, String)>) {
    match expr {
        Expr::Call(name, args) => {
            if let ("cosine", [Expr::Var(a), Expr::Var(b)]) = (name.as_str(), args.as_slice()) {
                out.push((a.clone(), b.clone()));
            }
            args.iter().for_each(|a| cosine_calls(a, out));
        }
        Expr::Neg(e) | Expr::Not(e) | Expr::IsNull(e, _) => cosine_calls(e, out),
        Expr::In(e, values, _) => {
            cosine_calls(e, out);
            values.iter().for_each(|v| cosine_calls(v, out));
        }
        Expr::Binary(_, a, b) => {
            cosine_calls(a, out);
            cosine_calls(b, out);
        }
        _ => {}
    }
}

/// 構文木をコンパイルする。
/// - input: STREAM の入力データの種類と列
/// - lookup_sources: 各参照データ（LOOKUP / 内側 FOREACH）の種類と列（文を前順にたどった順。parser::walk_stmts）
pub fn compile(program: &Program, input: SourceSchema, lookup_sources: &[SourceSchema]) -> Result<Plan> {
    let fe = &program.stream;
    let at = |e: DataFusionError| plan_err(format!("{}行目: {}", fe.line, strip_plan(&e)));
    let ds = &fe.dataset;
    let input = match input {
        SourceSchema::Parquet(schema) => schema,
        SourceSchema::Virtual(vds) => return compile_virtual_input(program, vds, lookup_sources),
    };
    for (given, opt) in [(!fe.key.is_empty(), "key="), (fe.rows.is_some() || fe.firstrow.is_some(), "rows=")] {
        if given {
            return Err(at(plan_err(format!(
                "STREAM {ds}: {opt} は、仮想データセットにだけ書けます"
            ))));
        }
    }

    // 1. PDV に入れる列（keep= が無ければ全列、あれば keep= に書いた順）
    let mut read_columns: Vec<String> = if fe.var.is_empty() {
        input.fields().iter().map(|f| f.name().clone()).collect()
    } else {
        let mut cols: Vec<String> = Vec::new();
        for v in &fe.var {
            if input.field_with_name(v).is_err() {
                return Err(at(plan_err(format!("STREAM {ds}: keep= の列「{v}」が入力データにありません"))));
            }
            if cols.contains(v) {
                return Err(at(plan_err(format!("STREAM {ds}: keep= に「{v}」が2回書かれています"))));
            }
            cols.push(v.clone());
        }
        cols
    };
    let n_pdv = read_columns.len();

    // 2. where= の型を確認し、DataFusion に渡す部分とエンジン内で評価する残りに分ける（リファレンス 1.4）
    let label = format!("STREAM {ds}");
    let split = match &fe.where_ {
        None => SplitWhere::default(),
        Some(w) => {
            check_where(w, input, &label).map_err(at)?;
            split_where(w, input)
        }
    };

    // 3. 残りの条件だけで使う列を後ろに足す（PDV には入れない）
    if let Some(w) = &split.residual {
        let mut used = Vec::new();
        expr_vars(w, &mut used);
        for name in used {
            if !read_columns.contains(&name) {
                read_columns.push(name);
            }
        }
    }
    let data_type = |name: &str| input.field_with_name(name).unwrap().data_type().clone();
    let read_kinds: Vec<Kind> = read_columns.iter().map(|c| Kind::of(&data_type(c))).collect();

    // 4. 残りの条件をコンパイルする（番号は read_columns の並び）
    let where_ = match &split.residual {
        None => None,
        Some(w) => Some(compile_where(w, &read_columns, &read_kinds, &label).map_err(at)?),
    };
    let pushed_where = split.pushed;

    // 5. PDV に入れる列を変数にする（keep=(列 -> 変数) なら付け替えた名前。リファレンス 1.4）
    let mut vars = Vars { vars: Vec::new(), index: HashMap::new(), aliases: HashMap::new(), reuse_flags: HashSet::new(), made: HashMap::new(), notes: Vec::new() };
    let input_slots = read_columns[..n_pdv]
        .iter()
        .enumerate()
        .map(|(i, column)| {
            let data_type = data_type(column);
            let name = fe.var_names.get(i).unwrap_or(column).clone();
            let origin = input.field_with_name(column).ok().and_then(Origin::of_field);
            vars.add(Var { name, kind: Kind::of(&data_type), data_type, is_flag: false, origin })
        })
        .collect();
    let filename_slot = add_filename(&mut vars, fe).map_err(at)?;
    let parallel_id_slot = add_parallel_id(&mut vars, fe).map_err(at)?;

    let mut c = compile_body(vars, lookup_sources, &fe.body)?;
    c.parallel_id = parallel_id_slot.filter(|_| fe.parallel);
    let stmts = c.compile_stmts(&fe.body)?;
    let outputs = output_columns(&c.vars.vars, &fe.body)?;
    Ok(Plan {
        notes: std::mem::take(&mut c.vars.notes),
        outputs,
        parallel: fe.parallel,
        filename_slot,
        parallel_id_slot,
        vars: c.vars.vars,
        source_columns: read_columns.iter().cloned().zip(read_kinds.iter().cloned()).collect(),
        read_columns,

        read_kinds,
        input_slots,
        pushed_where,
        where_,
        stmts,
        groups: c.groups,
        recalls: c.recalls,
        input_vcall: None,
    })
}

/// 使わない入力の列を、読む列から外す（PDV の変数は残り、値はずっと NULL。どこからも使われないので結果は変わらない）。
/// 使う列 = 本体の文に名前が出てくる列・OUTPUT で書き出す列・エンジン内の where= で使う列。
/// OUTPUT も GROUPBY も無いステップは実行しないので、何もしない。
/// 同じ出力先の keep= は1つの文に書けば全部に効くので、出力先をまとめた後（exec::merge_outputs）に呼ぶ
pub fn drop_unused_inputs(plan: &mut Plan, body: &[Stmt]) {
    if plan.input_vcall.is_some() || (plan.outputs.is_empty() && plan.groups.is_empty()) {
        return;
    }
    let mut names = HashSet::new();
    mentioned_names(body, &mut names);
    let mut in_where = Vec::new();
    if let Some(w) = &plan.where_ {
        w.slots(&mut in_where);
    }
    let n = plan.input_slots.len();
    let mut used: Vec<usize> = (0..plan.read_columns.len())
        .filter(|&i| {
            i >= n || in_where.contains(&i) || names.contains(&fold(&plan.vars[plan.input_slots[i]].name)) || plan.outputs.iter().any(|o| o.slots.contains(&plan.input_slots[i]))
        })
        .collect();
    if used.is_empty() {
        // 行の数を知るために、1列は読む（長さの決まった型を優先）
        used.extend((0..n).find(|&i| !matches!(plan.read_kinds[i], Kind::Str)).or((n > 0).then_some(0)));
    }
    plan.read_columns = used.iter().map(|&i| plan.read_columns[i].clone()).collect();
    plan.read_kinds = used.iter().map(|&i| plan.read_kinds[i].clone()).collect();
    plan.input_slots = used.iter().filter(|&&i| i < n).map(|&i| plan.input_slots[i]).collect();
    if let Some(w) = &mut plan.where_ {
        w.renumber(&|old| used.iter().position(|&i| i == old).expect("where= の列は外さない"));
    }
}

/// 本体の文に出てくる変数の名前（値を使う所・入れる所の両方。大文字小文字をそろえた形）
fn mentioned_names(body: &[Stmt], out: &mut HashSet<String>) {
    let mut stmts = Vec::new();
    walk_stmts(body, &mut stmts);
    let mut names: Vec<String> = Vec::new();
    let spec = |s: &Lookup, names: &mut Vec<String>| {
        for k in &s.key {
            match &k.value {
                KeyValue::Var(v) => names.push(v.clone()),
                KeyValue::Const(c) => expr_vars(c, names),
            }
        }
        [&s.where_, &s.rows, &s.firstrow, &s.rows_to].into_iter().flatten().for_each(|e| expr_vars(e, names));
        names.extend(s.var_names.iter().chain(&s.in_flag).cloned());
    };
    for stmt in stmts {
        match stmt {
            Stmt::Assign(a) | Stmt::AddAssign(a) => {
                names.push(a.target.clone());
                expr_vars(&a.expr, &mut names);
            }
            Stmt::Increment(i) => names.push(i.target.clone()),
            Stmt::If(i) => expr_vars(&i.cond, &mut names),
            Stmt::Lookup(l) => spec(l, &mut names),
            Stmt::ForEach(f) => spec(&f.spec, &mut names),
            Stmt::Iterate(it) => {
                names.push(it.var.clone());
                match &it.source {
                    IterSource::Range(a, b) => [a, b].into_iter().for_each(|e| expr_vars(e, &mut names)),
                    IterSource::List(values) => values.iter().for_each(|e| expr_vars(e, &mut names)),
                    IterSource::Vars(vars) => names.extend(vars.iter().cloned()),
                }
            }
            Stmt::GroupBy(g) => names.extend(g.key.iter().chain(g.aggs.iter().flat_map(|(_, items)| items.iter().map(|i| &i.var))).cloned()),
            Stmt::Recall(r) => names.extend(r.key.iter().chain(&r.var).chain(&r.in_flag).cloned()),
            Stmt::Output(_) => {} // 書き出す列は plan.outputs で見る
        }
    }
    out.extend(names.iter().map(|n| fold(n)));
}

/// OUTPUT ごとに書き出す変数を決める（keep= / drop=。リファレンス 4.2）。
/// 指定が無ければ in= の変数を除く全部（登場順）。keep= は書いた順に並べる
fn output_columns(vars: &[Var], body: &[Stmt]) -> Result<Vec<OutputCols>> {
    // 行番号（UPDATE 文があるステップの入力に付く）は、UPDATE のほかには出さない
    let is_row = |i: usize| vars[i].name == crate::update::ROW_COLUMN;
    let with_row: Vec<usize> = (0..vars.len()).filter(|&i| !vars[i].is_flag).collect();
    let without_row: Vec<usize> = with_row.iter().copied().filter(|&i| !is_row(i)).collect();
    let mut stmts = Vec::new();
    walk_stmts(body, &mut stmts);
    let mut result = Vec::new();
    for stmt in stmts {
        let Stmt::Output(o) = stmt else { continue };
        let all = if o.update { &with_row } else { &without_row };
        let (option, names) = if o.keep.is_empty() { ("drop", &o.drop) } else { ("keep", &o.keep) };
        let label = match &o.out {
            _ if o.delete => format!("{}行目: DELETE", o.line),
            Some(out) if o.erase => format!("{}行目: ERASE {out} の key=", o.line),
            _ if o.update => format!("{}行目: UPDATE", o.line),
            Some(out) => format!("{}行目: OUTPUT {out} の {option}=", o.line),
            None => format!("{}行目: OUTPUT の {option}=", o.line),
        };
        let mut slots = Vec::new();
        for (i, name) in names.iter().enumerate() {
            if o.names.get(i).is_some_and(|n| o.names[..i].iter().any(|m| same(m, n))) && !names[..i].iter().any(|n| same(n, name)) {
                return Err(plan_err(format!("{label}: 列名「{}」が2回使われています（別の列名を付けてください）", o.names[i])));
            }
            if names[..i].iter().any(|n| same(n, name)) {
                return Err(plan_err(format!("{label}: 変数「{name}」が2回書かれています")));
            }
            let slot = all.iter().copied().find(|&s| same(&vars[s].name, name)).ok_or_else(|| {
                let hint = if same(name, PARALLEL_ID_COLUMN) && vars.iter().any(|v| v.is_flag && same(&v.name, name)) {
                    format!("{PARALLEL_ID_COLUMN} は parallel= のときだけ出力します")
                } else if vars.iter().any(|v| v.is_flag && same(&v.name, name)) {
                    "in= の変数は、もともと出力しません".to_string()
                } else {
                    let names: Vec<&str> = without_row.iter().map(|&s| vars[s].name.as_str()).collect();
                    format!("使える変数: {}", names.join(", "))
                };
                plan_err(format!("{label}: 変数「{name}」がありません（{hint}）"))
            })?;
            slots.push(slot);
        }
        let columns: Vec<usize> = match option {
            "keep" if !names.is_empty() => slots,
            _ => all.iter().copied().filter(|s| !slots.contains(s)).collect(),
        };
        if columns.is_empty() {
            return Err(plan_err(format!("{label}: 出力する変数がなくなります")));
        }
        // 付け替えていない列は、変数の書き方のまま
        let renamed = |i: usize| o.names.get(i).filter(|n| **n != o.keep[i]);
        let column_names = columns.iter().enumerate().map(|(i, &s)| renamed(i).unwrap_or(&vars[s].name).clone()).collect();
        let spec = (!names.is_empty() && !o.delete && !o.erase).then(|| {
            // 統計に出す指定には、行番号（UPDATE が自分で足したもの）は入れない
            let shown = names.len() - usize::from(o.update);
            let items: Vec<String> = names.iter().take(shown).enumerate().map(|(i, n)| renamed(i).map_or(n.clone(), |to| format!("{n} -> {to}"))).collect();
            match items.as_slice() {
                // UPDATE は、変える列（データセットの列の名前）を出す
                _ if o.update => format!("変えた列: {}", o.names[..shown].join(" ")),
                [one] if renamed(0).is_some() => format!("{option}=({one})"),
                _ => format!("{option}={}", crate::names::option_value(&items)),
            }
        });
        result.push(OutputCols { slots: columns, names: column_names, spec: spec.filter(|_| !o.insert), line: o.line, insert: o.insert });
    }
    Ok(result)
}

/// filename= の変数を PDV に加える（文字列。入力の列と同じ名前はエラー。spec §4.1）
fn add_filename(vars: &mut Vars, fe: &crate::parser::Stream) -> Result<Option<usize>> {
    let Some(name) = &fe.filename else { return Ok(None) };
    if vars.get(name).is_some() {
        return Err(plan_err(format!(
            "STREAM {}: filename= の変数「{name}」は、入力の列と同じ名前です（別の名前にしてください）",
            fe.dataset
        )));
    }
    Ok(Some(vars.add(Var { name: name.clone(), kind: Kind::Str, data_type: DataType::Utf8, is_flag: false, origin: None })))
}

/// 並列の領域の番号の列の名前（spec §4）
pub const PARALLEL_ID_COLUMN: &str = "_PARALLEL_ID_";

/// _PARALLEL_ID_（並列の領域の番号。整数）を PDV に加える（spec §4）。
/// - 並列のとき: 出力に必ず付く。入力の列と同じ名前ならエラー
/// - 並列でないとき: 常に 1 で、出力しない（RECALL の key= に書いたスクリプトを、parallel= の有無にかかわらず動かすため）。
///   スクリプトで使っているときだけ加える。
///   入力に同じ名前の列があれば、その列を使う
fn add_parallel_id(vars: &mut Vars, fe: &crate::parser::Stream) -> Result<Option<usize>> {
    if !fe.parallel && !crate::parser::mentions_var(&fe.body, PARALLEL_ID_COLUMN) {
        return Ok(None);
    }
    if vars.get(PARALLEL_ID_COLUMN).is_some() {
        if !fe.parallel {
            return Ok(None);
        }
        return Err(plan_err(format!(
            "STREAM {}: parallel= で付ける列「{PARALLEL_ID_COLUMN}」は、入力の列と同じ名前です（入力の列の名前を変えてください）",
            fe.dataset
        )));
    }
    let var = Var { name: PARALLEL_ID_COLUMN.to_string(), kind: Kind::Int, data_type: DataType::Int64, is_flag: !fe.parallel, origin: None };
    Ok(Some(vars.add(var)))
}

/// STREAM が仮想データセットのときのコンパイル（リファレンス 17章）。
/// - keep= の列が PDV の最初の変数になる（keep= が無ければ全列）
/// - key= / where= / rows= / row= には定数だけを書ける（PDV の変数はまだ無いので、変数を書くと「無い変数」のエラーになる）
/// - 引数・where= ・rows= ・row= の扱いは、LOOKUP / 内側 FOREACH と同じ（compile_virtual）
fn compile_virtual_input(program: &Program, ds: VSource, lookup_sources: &[SourceSchema]) -> Result<Plan> {
    let fe = &program.stream;
    let at = |e: DataFusionError| plan_err(format!("{}行目: {}", fe.line, strip_plan(&e)));
    if fe.parallel {
        return Err(at(plan_err(format!(
            "STREAM {}: parallel={} は Parquet のデータセットにだけ書けます（仮想データセットは1か所で作るため）",
            fe.dataset,
            if fe.rowgroup { "rowgroup" } else { "file" }
        ))));
    }
    let var: Vec<String> = if fe.var.is_empty() {
        // keep= が無ければ全部の列
        ds.columns().into_iter().map(|c| c.name).collect()
    } else {
        fe.var.clone()
    };
    let var_names = if fe.var.is_empty() { var.clone() } else { fe.var_names.clone() };
    let spec = Lookup {
        dataset: fe.dataset.clone(),
        in_flag: None,
        key: fe.key.clone(),
        var,
        var_names,
        where_: fe.where_.clone(),
        order: Vec::new(),
        rows: fe.rows.clone(),
        firstrow: fe.firstrow.clone(),
        rows_to: fe.rows_to.clone(),
        approx: None,
        line: fe.line,
    };
    let mut vars = Vars { vars: Vec::new(), index: HashMap::new(), aliases: HashMap::new(), reuse_flags: HashSet::new(), made: HashMap::new(), notes: Vec::new() };
    let (_, input_slots, _, vcall, _) = compile_virtual(&mut vars, ds, &spec, "STREAM").map_err(at)?;
    let read_kinds = vars.vars.iter().map(|v| v.kind.clone()).collect();
    let filename_slot = add_filename(&mut vars, fe).map_err(at)?;
    let parallel_id_slot = add_parallel_id(&mut vars, fe).map_err(at)?;

    let mut c = compile_body(vars, lookup_sources, &fe.body)?;
    let stmts = c.compile_stmts(&fe.body)?;
    let outputs = output_columns(&c.vars.vars, &fe.body)?;
    Ok(Plan {
        notes: std::mem::take(&mut c.vars.notes),
        outputs,
        parallel: false,
        filename_slot,
        parallel_id_slot,
        vars: c.vars.vars,
        source_columns: Vec::new(),
        read_columns: spec.var,
        read_kinds,
        input_slots,
        pushed_where: None,
        where_: None,
        stmts,
        groups: c.groups,
        recalls: c.recalls,
        input_vcall: vcall,
    })
}

/// where= をコンパイルする（リファレンス 1.4）。
/// 使えるのはそのデータセットの列だけで、変数の番号は columns の並び（読み込んだ1行の並び）。
/// label はエラー表示用（「FOREACH 明細」「LOOKUP 顧客マスタ」など）。
pub fn compile_where(w: &Expr, columns: &[String], kinds: &[Kind], label: &str) -> Result<CExpr> {
    let lookup = |name: &str| columns.iter().position(|c| c == name).map(|i| (i, kinds[i].clone()));
    let (cond, kind) = compile_expr(w, &lookup).map_err(|e| {
        let msg = strip_plan(&e).replace(
            "（入力列・keep=・この文より前の代入で作られた変数が使えます）",
            "（where= ではそのデータセットの列だけが使えます）",
        );
        plan_err(format!("{label} の where=: {msg}"))
    })?;
    if !is_condition(&kind) {
        return Err(plan_err(format!(
            "{label} の where= の条件に{}は使えません（比較の結果・真偽値・数値のみ）",
            kind.label()
        )));
    }
    Ok(cond)
}

/// where= の条件の型を、データセットの全列を使えるものとして確認する（エラーを実行前に見つけるため）
pub fn check_where(w: &Expr, schema: &Schema, label: &str) -> Result<()> {
    let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let kinds: Vec<Kind> = schema.fields().iter().map(|f| Kind::of(f.data_type())).collect();
    compile_where(w, &columns, &kinds, label).map(|_| ())
}

/// 式の中で使われている変数名を、出てきた順に（重複なしで）集める
pub fn expr_vars(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Var(name) => {
            if !out.contains(name) {
                out.push(name.clone());
            }
        }
        Expr::Neg(e) | Expr::Not(e) | Expr::IsNull(e, _) | Expr::In(e, _, _) => expr_vars(e, out),
        Expr::Call(_, args) => args.iter().for_each(|a| expr_vars(a, out)),
        Expr::Binary(_, l, r) => {
            expr_vars(l, out);
            expr_vars(r, out);
        }
        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Date(_) | Expr::DateTime(_) | Expr::Null | Expr::Bind(_) | Expr::BindSet(_) | Expr::BindNull(_) => {}
    }
}

/// コンパイル中の状態
struct Compiler<'a> {
    vars: Vars,
    /// 参照データ（LOOKUP / 内側 FOREACH）のスキーマ（文を前順にたどった順）
    lookup_sources: &'a [SourceSchema<'a>],
    /// 次の参照データ / OUTPUT の番号（文を前順にたどった順。parser::walk_stmts と同じ順）
    n_source: usize,
    n_output: usize,
    /// コンパイルした GROUPBY（番号はこの並び）
    groups: Vec<GroupSpec>,
    /// 下見（RECALL の変数の型を、最初の代入から決めるための1回目のコンパイル）。エラーの文は飛ばす
    probe: bool,
    /// 内側の繰り返しの深さ（RECALL は深さ 0 にだけ書ける）
    depth: usize,
    /// 文より前からある変数（入力の列・filename=）の数。RECALL の keep= に書けない
    n_fixed: usize,
    /// RECALL の変数の型（下見で、最初の代入から決めたもの）
    recall_types: HashMap<String, Kind>,
    /// RECALL の keep= の変数 → その RECALL の行番号（2つの RECALL に同じ変数を書くとエラー）
    recall_owner: HashMap<String, usize>,
    /// コンパイルした RECALL（番号はこの並び）
    recalls: Vec<RecallSpec>,
    /// 並列のときの _PARALLEL_ID_ のスロット（RECALL の key= に含めるか、conflict= を書く必要がある）
    parallel_id: Option<usize>,
    /// LOOKUP / 内側 FOREACH が外周の入力の列を上書きするのを知らせる（スクリプトのときだけ。.vds の本体では false）
    guard_inputs: bool,
}

impl<'a> Compiler<'a> {
    fn new(vars: Vars, lookup_sources: &'a [SourceSchema<'a>]) -> Self {
        let n_fixed = vars.vars.len();
        Compiler {
            vars,
            lookup_sources,
            n_source: 0,
            n_output: 0,
            groups: Vec::new(),
            probe: false,
            depth: 0,
            n_fixed,
            recall_types: HashMap::new(),
            recall_owner: HashMap::new(),
            recalls: Vec::new(),
            parallel_id: None,
            guard_inputs: false,
        }
    }
}

/// 自分を使う代入（`累計 = coalesce(累計, 0) + 数量;`）から、RECALL の変数の型を決める（compile_body）。
/// 最初に現れる、自分を使う代入で決める。決まらなければ None
fn self_referencing_kind(name: &str, all: &[&Stmt], vars: &Vars) -> Option<Kind> {
    const CANDIDATES: [Kind; 6] = [Kind::Int, Kind::Float, Kind::Str, Kind::Date, Kind::Timestamp, Kind::Bool];
    for stmt in all {
        let Stmt::Assign(a) = stmt else { continue };
        if !same(&a.target, name) {
            continue;
        }
        let mut used = Vec::new();
        expr_vars(&a.expr, &mut used);
        if !used.iter().any(|u| same(u, name)) {
            continue;
        }
        for kind in CANDIDATES {
            let lookup = |n: &str| if same(n, name) { Some((usize::MAX, kind.clone())) } else { vars.get(n).map(|s| (s, vars.vars[s].kind.clone())) };
            if let Ok((_, result)) = compile_expr(&a.expr, &lookup)
                && result == kind
            {
                return Some(kind);
            }
        }
    }
    None
}

/// STREAM の本体をコンパイルする。
/// RECALL があれば、先に下見をして RECALL の変数の型を決める（spec §3.8: 型はスクリプトの中で最初に現れる代入で決まる。
/// RECALL より後の代入でもよい）。下見では、まだ型の分からない変数を使う文を飛ばすので、
/// 新しく型が分かる変数が無くなるまで下見を繰り返す。
/// `累計 = coalesce(累計, 0) + 数量;` のように自分を使う代入しか無い変数は、下見では飛ばされるので、
/// その変数の型を「整数 → 実数 → 文字列 → 日付 → 日時 → 真偽値」の順に仮に置き、式の結果が同じ型になった最初のものに決める
fn compile_body<'a>(vars: Vars, lookup_sources: &'a [SourceSchema<'a>], body: &[Stmt]) -> Result<Compiler<'a>> {
    let mut all = Vec::new();
    walk_stmts(body, &mut all);
    let names: Vec<&String> = all.iter().filter_map(|s| if let Stmt::Recall(r) = s { Some(&r.var) } else { None }).flatten().collect();
    let mut types: HashMap<String, Kind> = HashMap::new();
    if !names.is_empty() {
        loop {
            let mut probe = Compiler::new(vars.clone(), lookup_sources);
            probe.probe = true;
            probe.guard_inputs = true;
            probe.recall_types = types.clone();
            let _ = probe.compile_stmts(body);
            let before = types.len();
            for name in &names {
                if let Some(slot) = probe.vars.get(name) {
                    types.entry(fold(name)).or_insert_with(|| probe.vars.vars[slot].kind.clone());
                }
            }
            if types.len() == before {
                // 自分を使う代入から決める
                for name in &names {
                    if types.contains_key(&fold(name)) {
                        continue;
                    }
                    if let Some(kind) = self_referencing_kind(name, &all, &probe.vars) {
                        types.insert(fold(name), kind);
                    }
                }
            }
            if types.len() == before {
                break;
            }
        }
    }
    let mut c = Compiler::new(vars, lookup_sources);
    c.recall_types = types;
    c.guard_inputs = true;

    Ok(c)
}

/// 集計に書いた名前が数の定数（1・0.5 など）なら、その値（sum=(1 -> 件数) の 1）
fn number_constant(text: &str) -> Option<Value> {
    if !text.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    text.parse::<i64>().ok().map(Value::Int).or_else(|| text.parse::<f64>().ok().filter(|f| f.is_finite()).map(Value::Float))
}

/// GROUPBY をコンパイルする（リファレンス 5章）。
/// - key= / 集計の変数が PDV にあること（その文より前に作られた変数）
/// - sum= / mean= は数値の変数だけ
/// - 出力の列名: 集計の列は変数名のまま。同じ変数に複数の集計があるときだけ「変数名_集計名」。重複はエラー
fn compile_group_by(vars: &Vars, g: &GroupBy) -> Result<GroupSpec> {
    let slot_of = |opt: &str, name: &str| {
        vars.get(name).ok_or_else(|| {
            plan_err(format!(
                "GROUPBY: {opt}= の変数「{name}」がありません（入力列・keep=・この文より前の代入で作られた変数が使えます）"
            ))
        })
    };

    let mut key_slots = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for k in &g.key {
        if names.iter().any(|n| same(n, k)) {
            return Err(plan_err(format!("GROUPBY: key= に「{k}」が2回書かれています")));
        }
        let slot = slot_of("key", k)?;
        if let Kind::Vector(_) = vars.vars[slot].kind {
            return Err(plan_err(format!("GROUPBY: key= にベクトルの変数は使えません（「{k}」は{}）", vars.vars[slot].kind.label())));
        }
        key_slots.push(slot);
        names.push(vars.vars[slot].name.clone());
    }

    // 同じ変数に、-> の無い集計がいくつあるか（2つ以上なら列名に集計名を付ける）
    let uses = |v: &str| g.aggs.iter().filter(|(_, items)| items.iter().any(|x| x.name.is_none() && same(&x.var, v))).count();

    let mut aggs = Vec::new();
    for (func, agg_vars) in &g.aggs {
        let opt = func.name();
        for (i, item) in agg_vars.iter().enumerate() {
            let v = &item.var;
            if agg_vars[..i].iter().any(|x| same(&x.var, v)) {
                return Err(plan_err(format!("GROUPBY: {opt}= に「{v}」が2回書かれています")));
            }
            let slot = slot_of(opt, v)?;
            let var = &vars.vars[slot];
            let numeric = matches!(var.kind, Kind::Int | Kind::Float);
            if matches!(func, AggFunc::Sum | AggFunc::Mean) && !numeric {
                return Err(plan_err(format!(
                    "GROUPBY: {opt}= は数値の変数にだけ使えます（「{v}」は{}）",
                    var.kind.label()
                )));
            }
            if let Kind::Vector(_) = var.kind {
                return Err(plan_err(format!("GROUPBY: {opt}= はベクトルの変数には使えません（「{v}」は{}）", var.kind.label())));
            }
            let (kind, data_type) = match func {
                AggFunc::Min | AggFunc::Max => (var.kind.clone(), var.data_type.clone()),
                AggFunc::Sum if var.kind == Kind::Int => (Kind::Int, DataType::Int64),
                AggFunc::Sum | AggFunc::Mean => (Kind::Float, DataType::Float64),
            };
            // -> で付けた名前。無ければ変数の書き方（最初に作ったときのまま）を使う
            let name = match &item.name {
                Some(n) => n.clone(),
                None if uses(v) > 1 => format!("{}_{opt}", var.name),
                None => var.name.clone(),
            };
            if names.iter().any(|n| same(n, &name)) {
                return Err(plan_err(format!(
                    "GROUPBY: 出力の列名「{name}」が重複しています（{opt}=({v} -> 別の列名) と書くと、名前を付けられます）"
                )));
            }
            names.push(name.clone());
            aggs.push(AggSpec { func: *func, slot, name, kind, data_type });
        }
    }
    Ok(GroupSpec { key_slots, aggs, line: g.line })
}

/// LOOKUP / 内側 FOREACH の key= / keep= / where= / in= を確認し、(key のスロット, var のスロット, in のスロット) を返す。
/// - 参照データに key= / keep= の列があること
/// - key= の列が PDV にあり、参照データ側と型の種類が同じこと
/// - keep= の変数が既にあれば型の種類が同じこと（無ければ作る）
/// - in= の変数名が既存の変数と重複しないこと
fn compile_source(
    vars: &mut Vars,
    source: &Schema,
    spec: &Lookup,
    stmt_name: &str,
) -> Result<(Vec<usize>, Vec<usize>, Option<usize>, Option<Box<Near>>)> {
    let ds = &spec.dataset;
    let source_kind = |col: &str| -> Result<(Kind, DataType)> {
        let f = source.field_with_name(col).map_err(|_| {
            plan_err(format!("{stmt_name} {ds}: 参照データに列「{col}」がありません"))
        })?;
        Ok((Kind::of(f.data_type()), f.data_type().clone()))
    };
    for (i, v) in spec.var.iter().enumerate() {
        if spec.var[..i].contains(v) {
            return Err(plan_err(format!("{stmt_name} {ds}: keep= に「{v}」が2回書かれています")));
        }
    }
    for column in &spec.order {
        let (kind, _) = source_kind(column)?;
        if let Kind::Vector(_) = kind {
            return Err(plan_err(format!("{stmt_name} {ds}: sortkey= にベクトルの列は使えません（「{column}」は{}）", kind.label())));
        }
    }
    // where= の確認（実行用のコンパイルはハッシュテーブル作成時に、読み込む列の並びで行う）
    if let Some(w) = &spec.where_ {
        check_where(w, source, &format!("{stmt_name} {ds}"))?;
    }

    let mut key_slots = Vec::new();
    let mut near: Option<Box<Near>> = None;
    for k in &spec.key {
        // 参照データ側は列名、PDV 側は変数名で調べる（key=(変数 -> 列) の対応づけ。リファレンス 2章）
        let (kind, _) = source_kind(&k.column)?;
        let var = match &k.value {
            KeyValue::Var(v) => v,
            KeyValue::Const(_) => {
                return Err(plan_err(format!(
                    "{stmt_name} {ds}: key= の右側に定数（列「{}」）を書けるのは、STREAM の仮想データセットだけです",
                    k.column
                )))
            }
        };
        // エラー表示: 同じ名前なら「列「x」」、対応づけなら「列「x」に対応する変数「y」」
        let what = if same(&k.column, var) {
            format!("列「{}」", k.column)
        } else {
            format!("列「{}」に対応する変数「{var}」", k.column)
        };
        let slot = vars
            .get(var)
            .ok_or_else(|| plan_err(format!("{stmt_name} {ds}: key= の{what}が PDV にありません")))?;
        let pdv_kind = &vars.vars[slot].kind;
        if *pdv_kind != kind {
            return Err(plan_err(format!(
                "{stmt_name} {ds}: key= の{what}の型が違います（PDV: {}、参照データ: {}）",
                pdv_kind.label(),
                kind.label()
            )));
        }
        // ベクトルの鍵: 等しい行ではなく、近い行を近い順に返す（リファレンス 19.5）
        if let Kind::Vector(_) = kind {
            if near.is_some() {
                return Err(plan_err(format!("{stmt_name} {ds}: key= に書けるベクトルの列は1つまでです（2つ目は「{}」）", k.column)));
            }
            if !spec.order.is_empty() {
                return Err(plan_err(format!("{stmt_name} {ds}: key= にベクトルの列（「{}」）があるときは、sortkey= は書けません（近い順に回します）", k.column)));
            }
            // 出自（どのモデルで作ったか）が違えばエラー。分からなければ、統計で知らせる
            let theirs = source.field_with_name(&k.column).ok().and_then(Origin::of_field);
            let note = compare_origins(var, vars.vars[slot].origin.as_ref(), &format!("{ds}.{}", k.column), theirs.as_ref())
                .map_err(|why| plan_err(format!("{stmt_name} {ds}: key= の{why}")))?;
            if let Some(note) = note {
                vars.note(spec.line, format!("{stmt_name} {ds}: key= の{note}"));
            }
            near = Some(Box::new(Near { slot, cosine: None, rows: None }));
            continue;
        }
        key_slots.push(slot);
    }

    let mut var_slots = Vec::new();
    for (i, (column, v)) in spec.var.iter().zip(&spec.var_names).enumerate() {
        // key= にベクトルがあるときの keep= の cosine は、参照データの列ではなく、その行との近さ
        let mut origin = None;
        let (kind, data_type) = match &mut near {
            Some(n) if crate::near::is_cosine(column) => {
                n.cosine = Some(i);
                (Kind::Float, DataType::Float64)
            }
            _ => {
                origin = source.field_with_name(column).ok().and_then(Origin::of_field);
                source_kind(column)?
            }
        };
        let is_vector = matches!(kind, Kind::Vector(_));
        let before = vars.vars.len();
        let slot = match vars.get(v) {
            Some(slot) => {
                let existing = &vars.vars[slot];
                if existing.is_flag {
                    return Err(plan_err(format!(
                        "{stmt_name} {ds}: keep= の「{v}」は in= の変数として宣言済みです"
                    )));
                }
                if existing.kind != kind {
                    return Err(plan_err(format!(
                        "{stmt_name} {ds}: keep= の「{v}」の型が違います（PDV: {}、参照データ: {}）",
                        existing.kind.label(),
                        kind.label()
                    )));
                }
                slot
            }
            None => vars.add(Var { name: v.clone(), kind, data_type, is_flag: false, origin: None }),
        };
        if is_vector {
            vars.set_origin(slot, origin, slot == before).map_err(|why| plan_err(format!("{stmt_name} {ds}: keep= の{why}")))?;
        }
        var_slots.push(slot);
    }

    let flag_slot = match &spec.in_flag {
        None => None,
        Some(name) => {
            // 変数の並びの繰り返しで本体を写した2回目以降は、1回目に作った in= の変数をそのまま使う
            if let (Some(slot), true) = (vars.slot(name), vars.reuse_flags.contains(&fold(name))) {
                Some(slot)
            } else if vars.get(name).is_some() {
                return Err(plan_err(format!(
                    "{stmt_name} {ds}: in={name} は、既にある変数と同じ名前です（in= の重複宣言は禁止）"
                )));
            } else {
                Some(vars.add(Var {
                    name: name.clone(),
                    kind: Kind::Int,
                    data_type: DataType::Int64,
                    is_flag: true,
                    origin: None,
                }))
            }
        }
    };
    Ok((key_slots, var_slots, flag_slot, near))
}

/// key= / keep= / in= のスロットと、仮想データセットならその呼び出し、key= にベクトルがあるならその情報
type SourceSlots = (Vec<usize>, Vec<usize>, Option<usize>, Option<Box<VCall>>, Option<Box<Near>>);

/// 参照データ（LOOKUP / 内側 FOREACH）を、種類（Parquet / 仮想データセット）に応じてコンパイルする
fn compile_ref(vars: &mut Vars, source: SourceSchema, spec: &Lookup, stmt_name: &str) -> Result<SourceSlots> {
    match source {
        SourceSchema::Parquet(schema) => {
            // FOREACH は key= を省ける（参照データの全部の行を回す）。LOOKUP は1行を選ぶので必要
            if spec.key.is_empty() && stmt_name != "FOREACH" {
                return Err(plan_err(format!("{stmt_name} には key= が必要です")));
            }
            let label = format!("{stmt_name} {}", spec.dataset);
            if spec.firstrow.is_some() && stmt_name == "FOREACH" {
                return Err(plan_err(format!("{label}: rows= に範囲（2..10）を書けるのは、仮想データセットだけです")));
            }
            if spec.firstrow.is_some() {
                return Err(plan_err(format!("{label}: row= は仮想データセットにだけ書けます")));
            }
            // 列の確認を先にする（key= の列名の誤りを、rows= のエラーより先に伝える）
            let (k, v, f, mut near) = compile_source(vars, &schema, spec, stmt_name)?;
            // rows= は、key= にベクトルがある FOREACH にも書ける（近い順に何行まで回すか）
            if spec.rows.is_some() && near.is_none() {
                return Err(plan_err(format!("{label}: rows= を書けるのは、仮想データセットと、key= にベクトルの列がある FOREACH だけです")));
            }
            if spec.rows.is_some() && stmt_name != "FOREACH" {
                return Err(plan_err(format!("{label}: LOOKUP には rows= は書けません（LOOKUP はいつも、いちばん近い1行です。近い順に複数の行を受け取るには FOREACH ... rows=n で回します）")));
            }
            let rows = match &spec.rows {
                None => None,
                Some(e) => {
                    let pdv = |n: &str| vars.get(n).map(|s| (s, vars.vars[s].kind.clone()));
                    let (expr, kind) = compile_expr(e, &pdv).map_err(|e| plan_err(format!("{label} の rows=: {}", strip_plan(&e))))?;
                    if kind != Kind::Int {
                        return Err(plan_err(format!("{label} の rows= には整数を書きます（{}になっています）", kind.label())));
                    }
                    Some(expr)
                }
            };
            // search= は、key= にベクトルの列があるときの探し方
            if spec.approx.is_some() && near.is_none() {
                return Err(plan_err(format!("{label}: search= を書けるのは、key= にベクトルの列があるときだけです")));
            }
            if spec.approx == Some(true) && stmt_name == "FOREACH" && rows.is_none() {
                return Err(plan_err(format!("{label}: search=approx の FOREACH には rows= が必要です（例: rows=10。近似では、近い順に何行まで探すかを先に決めます）")));
            }
            if let Some(n) = &mut near {
                n.rows = rows;
            }
            Ok((k, v, f, None, near))
        }
        SourceSchema::Virtual(ds) => compile_virtual(vars, ds, spec, stmt_name),
    }
}

/// 仮想データセットのSTREAM / LOOKUP / 内側 FOREACH をコンパイルする（spec §3A）。
/// - key= で引数を渡す（すべて必須。ふつうのデータセットと同じく、決まった名前のキーに対応づける）。右側は定数か PDV の変数（外周では定数だけ）
/// - where= は作った行を絞る条件だけ。名前は仮想データセットの列を先に探し、無ければ（この文より前の）PDV の変数とする
/// - rows= は FOREACH で必須（整数）。LOOKUP には書けない（1行）。row= はどちらにも書ける（省略は 1）
fn compile_virtual(
    vars: &mut Vars,
    ds: VSource,
    spec: &Lookup,
    stmt_name: &str,
) -> Result<SourceSlots> {
    let label = format!("{stmt_name} {}", spec.dataset);
    if !spec.order.is_empty() {
        return Err(plan_err(format!("{label}: 仮想データセットには sortkey= は書けません（行は、作った順に返ります。日付・時刻をさかのぼるときは、sys.desc_dfor のように、名前が desc_ で始まるシステム仮想データセットを使います）")));
    }
    // 文の書き方を見せて、列や向きを決めてもらう（sys.for の列の名前、日付・時刻の細かさ）
    let mut where_columns = Vec::new();
    if let Some(w) = &spec.where_ {
        expr_vars(w, &mut where_columns);
    }
    let ds = ds.for_statement(&spec.var, &where_columns).map_err(|e| plan_err(format!("{label}: {e}")))?;
    let mut columns = ds.columns();
    let n_cols = columns.len();
    // 受け取った行の番号（定義に同じ名前の列があれば、ふつうの列として扱う）。並びの最後に置き、値は行を渡すときに入れる
    if !columns.iter().any(|c| c.name == COUNTER) {
        // where= で絞った後に数える番号なので、絞る条件には使えない
        if where_columns.iter().any(|c| c == COUNTER) {
            return Err(plan_err(format!(
                "{label}: where= に、列「{COUNTER}」は書けません（where= で絞った後に、受け取った行を数える番号だからです。受け取る範囲は、STREAM・FOREACH では rows=2..10、LOOKUP では row=3 のように決めます）"
            )));
        }
        if spec.var.iter().any(|c| c == COUNTER) {
            columns.push(VColumn { name: COUNTER.into(), data_type: DataType::Int64 });
        }
    }
    let col_index = |name: &str| columns.iter().position(|c| c.name == name);
    let is_lookup = stmt_name == "LOOKUP";
    let n_args = ds.n_args();
    let arg_names = columns[..n_args].iter().map(|c| c.name.as_str()).collect::<Vec<_>>().join(" ");

    match (&spec.rows, is_lookup) {
        (Some(_), true) => {
            return Err(plan_err(format!(
                "{label}: 仮想データセットの LOOKUP には rows= は書けません（LOOKUP はいつも1行です。何行目かは row=3 のように書きます。複数行は FOREACH ... rows=n で回します）"
            )))
        }
        // rows=2..（終わりが無い）は、行の数が決まっているものだけ
        (None, false) if spec.firstrow.is_some() && spec.rows_to.is_none() && !ds.finite() => {
            return Err(plan_err(format!(
                "{label}: rows= の終わりを省けるのは、行の数が決まっている仮想データセットだけです（例: rows=2..10。{} は、止めるまで行を作り続けます）",
                spec.dataset
            )))
        }
        // 行の数が決まっているもの（sys.args）は、rows= を書かなければ全部の行
        (None, false) if !ds.finite() && spec.rows_to.is_none() => {
            return Err(plan_err(format!(
                "{label}: 仮想データセットの {stmt_name} には rows= が必要です（例: rows=3。where= に合った行をその数だけ受け取ったら止めます）"
            )))
        }
        _ => {}
    }

    let mut args: Vec<Option<CExpr>> = vec![None; n_args];
    let mut var_keys = Vec::new();
    for k in &spec.key {
        let Some(col) = col_index(&k.column).filter(|&c| c < n_args) else {
            // 変数の名前だけを書いた（key=受付日）が、その名前のキーは無い: どう書けばよいかを知らせる
            if n_args > 0 && col_index(&k.column).is_none() {
                let value = match &k.value {
                    KeyValue::Var(v) => v.as_str(),
                    _ => "値",
                };
                return Err(plan_err(format!(
                    "{label}: 「{}」というキーはありません（{} のキー: {arg_names}）。key=({value} -> {}) のように、キーの名前を書いて渡します",
                    k.column,
                    spec.dataset,
                    // まだ渡していないキー（無ければ先頭）
                    columns[..n_args].iter().find(|c| !spec.key.iter().any(|k| k.column == c.name)).unwrap_or(&columns[0]).name
                )));
            }
            return Err(plan_err(format!(
                "{label}: key= に書けるのは引数だけです（「{}」は {} の引数ではありません。引数: {arg_names}。作った行を絞るときは where= に書きます）",
                k.column, spec.dataset
            )));
        };
        match &k.value {
            KeyValue::Const(c) => {
                // 定数の型は引数の型と同じであること（整数から実数への変換だけ可）
                let (expr, kind) = compile_expr(c, &|_: &str| None)?;
                let col_kind = column_kind(&columns[col]);
                if kind != col_kind && !(col_kind == Kind::Float && kind == Kind::Int) {
                    return Err(plan_err(format!(
                        "{label}: key= の引数「{}」（{}）に{}の定数は使えません",
                        k.column,
                        col_kind.label(),
                        kind.label()
                    )));
                }
                args[col] = Some(expr);
            }
            _ => var_keys.push(k.clone()),
        }
    }

    // where=: 「作った行の列 + PDV」の並びでコンパイルする（keep= / in= で PDV に足す前の変数で考える）
    let filter_desc = spec.where_.as_ref().map(|e| e.to_string());
    let filter = match &spec.where_ {
        None => None,
        Some(e) => {
            let env = |name: &str| match col_index(name) {
                Some(c) => Some((c, column_kind(&columns[c]))),
                None => vars.get(name).map(|s| (n_cols + s, vars.vars[s].kind.clone())),
            };
            let (cond, kind) = compile_expr(e, &env).map_err(|e| {
                let msg = strip_plan(&e).replace(
                    "（入力列・keep=・この文より前の代入で作られた変数が使えます）",
                    "（where= ではそのデータセットの列と、この文より前の PDV の変数が使えます）",
                );
                plan_err(format!("{label} の where=: {msg}"))
            })?;
            if !is_condition(&kind) {
                return Err(plan_err(format!(
                    "{label} の where= の条件に{}は使えません（比較の結果・真偽値・数値のみ）",
                    kind.label()
                )));
            }
            Some(cond)
        }
    };

    // rows= / rows=始まり..終わり / row=: PDV に対する整数の式（外周では定数だけ）
    let count = |e: &Option<Expr>, name: &str| -> Result<Option<CExpr>> {
        let Some(e) = e else { return Ok(None) };
        let pdv = |n: &str| vars.get(n).map(|s| (s, vars.vars[s].kind.clone()));
        let (expr, kind) = compile_expr(e, &pdv).map_err(|e| plan_err(format!("{label} の {}: {}", name.trim_end(), strip_plan(&e))))?;
        if kind != Kind::Int {
            return Err(plan_err(format!("{label} の {name}には整数を書きます（{}になっています）", kind.label())));
        }
        Ok(Some(expr))
    };
    let rows = count(&spec.rows, "rows= ")?;
    let rows = if rows.is_none() && !is_lookup { Some(CExpr::Const(Value::Int(i64::MAX))) } else { rows };
    let firstrow = count(&spec.firstrow, if is_lookup { "row= " } else { "rows= の始まり" })?;
    let rows_to = count(&spec.rows_to, "rows= の終わり")?;

    // key= の PDV の変数・keep= / in= の列の確認とスロット（Parquet と同じ確認）
    let schema = Schema::new(
        columns
            .iter()
            .map(|c| {
                let field = Field::new(&c.name, c.data_type.clone(), true);
                // 文の埋め込みが作るベクトルには、出自（モデル）を付ける
                match ds.origin(&c.name) {
                    Some(origin) => origin.apply(field),
                    None => field,
                }
            })
            .collect::<Vec<_>>(),
    );
    let plain = Lookup { key: var_keys.clone(), where_: None, rows: None, firstrow: None, rows_to: None, ..spec.clone() };
    let (key_slots, var_slots, flag_slot, _) = compile_source(vars, &schema, &plain, stmt_name)?;
    for (k, &slot) in var_keys.iter().zip(&key_slots) {
        let col = col_index(&k.column).expect("引数の列は上で確かめた");
        args[col] = Some(CExpr::Slot(slot));
    }

    // 引数は key= で渡す。省いた引数は、デフォルト値があればそれを使う（spec §3A.5）
    let args = args
        .into_iter()
        .zip(&columns)
        .enumerate()
        .map(|(i, (a, c))| match (a, ds.default(i)) {
            (Some(a), _) => Ok(a),
            (None, Some(v)) => Ok(CExpr::Const(v)),
            // STREAM の key= には定数だけを書けるので、引数の型に合った定数を例に出す
            (None, None) if stmt_name == "STREAM" => {
                let example = match &c.data_type {
                    DataType::Date32 => "'2026-01-01'd",
                    DataType::Timestamp(..) => "'2026-01-01 00:00:00'dt",
                    DataType::Utf8 => "'A'",
                    DataType::Float64 => "1.5",
                    _ => "1",
                };
                Err(plan_err(format!(
                    "{label}: key= で引数「{}」を渡してください（STREAM の key= には定数を書きます。例: key=({example} -> {})）",
                    c.name, c.name
                )))
            }
            (None, None) => Err(plan_err(format!("{label}: key= で引数「{}」を渡してください（例: key=(変数 -> {})）", c.name, c.name))),
        })
        .collect::<Result<Vec<_>>>()?;

    let var_cols: Vec<usize> = spec.var.iter().map(|v| col_index(v).expect("compile_source で確認済み")).collect();
    let vcall = VCall { ds, args, label, line: spec.line, key_slots: key_slots.clone(), filter, filter_desc, var_cols, rows, firstrow, rows_to };
    Ok((key_slots, var_slots, flag_slot, Some(Box::new(vcall)), None))
}

impl Compiler<'_> {
    /// 文の並びをコンパイルする（IF の中の文は再帰的に処理する）。
    /// 下見（probe）のときは、エラーになった文を飛ばして続ける（番号は walk_stmts の数だけ進める）
    fn compile_stmts(&mut self, body: &[Stmt]) -> Result<Vec<PStmt>> {
        let mut stmts = Vec::new();
        for stmt in body {
            let before = (self.n_source, self.n_output, self.groups.len());
            match self.compile_one(stmt) {
                Ok(s) => stmts.extend(s),
                Err(_) if self.probe => {
                    let mut all = Vec::new();
                    walk_stmts(std::slice::from_ref(stmt), &mut all);
                    let count = |f: fn(&Stmt) -> bool| all.iter().filter(|s| f(s)).count();
                    self.n_source = before.0 + count(|s| matches!(s, Stmt::Lookup(_) | Stmt::ForEach(_)));
                    self.n_output = before.1 + count(|s| matches!(s, Stmt::Output(_)));
                    self.groups.truncate(before.2);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(stmts)
    }

    /// 繰り返し（内側 FOREACH・値の繰り返し）の本体をコンパイルする（RECALL を書けない深さを数える）
    fn compile_loop_body(&mut self, body: &[Stmt]) -> Result<Vec<PStmt>> {
        self.depth += 1;
        let r = self.compile_stmts(body);
        self.depth -= 1;
        r
    }

    /// 文1つをコンパイルする（変数の並びの繰り返しは複数の文になる）
    fn compile_one(&mut self, stmt: &Stmt) -> Result<Vec<PStmt>> {
        let mut stmts = Vec::new();
        {
            if let Stmt::If(i) = stmt {
                let at = |e: DataFusionError| plan_err(format!("{}行目: {}", i.line, strip_plan(&e)));
                self.vars.check_cosine(&i.cond, i.line).map_err(|why| at(plan_err(why)))?;
                let vars = &self.vars;
                let lookup = |name: &str| vars.get(name).map(|s| (s, vars.vars[s].kind.clone()));
                let (cond, kind) = compile_expr(&i.cond, &lookup).map_err(at)?;
                if !is_condition(&kind) {
                    return Err(at(plan_err(format!(
                        "IF の条件に{}は使えません（比較の結果・真偽値・数値のみ）",
                        kind.label()
                    ))));
                }
                // 参照データ・OUTPUT の番号は walk_stmts と同じく then → else の順に付ける
                let then = self.compile_stmts(&i.then)?;
                let else_ = self.compile_stmts(&i.else_)?;
                stmts.push(PStmt::If { cond, then, else_, line: i.line });
                return Ok(stmts);
            }
            if let Stmt::ForEach(f) = stmt {
                // 番号は本体より先に付ける（前順）
                let index = self.n_source;
                self.n_source += 1;
                let (key_slots, var_slots, flag_slot, vcall, near) =
                    compile_ref(&mut self.vars, self.lookup_sources[index].clone(), &f.spec, "FOREACH")
                        .map_err(|e| plan_err(format!("{}行目: {}", f.line, strip_plan(&e))))?;
                let overwrite = self.overwrite_of(&f.spec, "FOREACH", &key_slots, &var_slots);
                let body = self.compile_loop_body(&f.body)?;
                stmts.push(PStmt::ForEach { index, key_slots, var_slots, flag_slot, vcall, overwrite, near, body, line: f.line });
                return Ok(stmts);
            }
            if let Stmt::Iterate(Iterate { var, source: IterSource::Vars(names), body, line }) = stmt {
                self.depth += 1;
                let r = self.compile_var_iterate(var, names, body, *line);
                self.depth -= 1;
                return r;
            }
            if let Stmt::Iterate(it) = stmt {
                let at = |e: DataFusionError| plan_err(format!("{}行目: {}", it.line, strip_plan(&e)));
                let (slot, source) = self.compile_iter_source(it).map_err(at)?;
                let body = self.compile_loop_body(&it.body)?;
                stmts.push(PStmt::Iterate { slot, source, body, line: it.line, var: it.var.clone() });
                return Ok(stmts);
            }
            if let Stmt::Recall(r) = stmt {
                if let Some(s) = self.compile_recall(r).map_err(|e| plan_err(format!("{}行目: {}", r.line, strip_plan(&e))))? {
                    stmts.push(s);
                }
                return Ok(stmts);
            }
            stmts.extend(self.compile_simple(stmt)?);
        }
        Ok(stmts)
    }

    /// RECALL をコンパイルする（spec §3.8）。下見のときは in= の変数と、型の分かった keep= の変数だけを作り、文は作らない
    fn compile_recall(&mut self, r: &Recall) -> Result<Option<PStmt>> {
        if self.depth > 0 {
            return Err(plan_err("RECALL は STREAM の中に書きます（FOREACH の繰り返しの中には書けません）".into()));
        }
        let mut key_slots: Vec<usize> = Vec::new();
        for k in &r.key {
            let slot = self.vars.get(k).ok_or_else(|| {
                plan_err(format!(
                    "RECALL: key= の変数「{k}」がありません（入力列・keep=・この文より前の代入で作られた変数が使えます）"
                ))
            })?;
            key_slots.push(slot);
        }
        let id = PARALLEL_ID_COLUMN;
        if r.conflict.is_some() && r.key.is_empty() {
            return Err(plan_err(format!(
                "RECALL: キーの無い RECALL には conflict= を書けません（並列の領域が2つ以上あれば必ずぶつかるため）。並列の領域ごとの値にするなら key={id} と書きます"
            )));
        }
        if r.conflict.is_some() && r.key.iter().any(|k| k == id) {
            return Err(plan_err(format!(
                "RECALL: key= に {id} を含めたときは conflict= を書けません（{id} で領域ごとに分けるか、conflict= で分けずに数えるかのどちらかです）"
            )));
        }
        let mut conflict = None;
        if let Some(id_slot) = self.parallel_id
            && !r.key.iter().any(|k| k == id)
        {
            match r.conflict {
                Some(c) => {
                    // 領域ごとに覚える（スレッドをまたいで値を共有できないため）。ぶつかったかは実行後に調べる
                    key_slots.insert(0, id_slot);
                    conflict = Some(c);
                }
                None if r.key.is_empty() => {
                    return Err(plan_err(format!(
                        "parallel= では、RECALL は並列の領域（parallel=file ならファイル、parallel=rowgroup なら Row Group）ごとに値を持ちます。key= に {id} を書いてください（例: RECALL key={id} keep={};）。領域ごとの値（行番号なら領域の中の番号）になります",
                        crate::names::option_value(&r.var)
                    )));
                }
                None => {
                    return Err(plan_err(format!(
                        "parallel= では、RECALL は並列の領域（parallel=file ならファイル、parallel=rowgroup なら Row Group）ごとに値を持ちます。領域ごとに数えるなら key= に {id} を含めてください（例: RECALL key=({id} {}) keep={};）。領域で分けずに数えるなら conflict=error か conflict=box を書きます（同じキーが2つの領域に出てきたら、error はエラーで止め、box はパンドラの箱で知らせます）",
                        r.key.join(" "),
                        crate::names::option_value(&r.var)
                    )));
                }
            }
        }
        let mut var_slots = Vec::new();
        for (i, v) in r.var.iter().enumerate() {
            if r.var[..i].iter().any(|x| same(x, v)) {
                return Err(plan_err(format!("RECALL: keep= に「{v}」が2回書かれています")));
            }
            if r.key.iter().any(|k| same(k, v)) {
                return Err(plan_err(format!("RECALL: 「{v}」が key= と keep= の両方に書かれています")));
            }
            if let Some(&line) = self.recall_owner.get(&fold(v)) {
                return Err(plan_err(format!("RECALL: keep= の「{v}」は、ほかの RECALL（{line}行目）にも書かれています")));
            }
            let slot = match self.vars.get(v) {
                Some(slot) if slot < self.n_fixed => {
                    return Err(plan_err(format!(
                        "RECALL: keep= の「{v}」は入力の列です（読み込んだ値と覚えた値のどちらを使うか決められません）"
                    )))
                }
                Some(slot) => slot,
                None => match self.recall_types.get(&fold(v)) {
                    Some(kind) => {
                        let data_type = kind.canonical_type();
                        let slot = self.vars.add(Var { name: v.clone(), kind: kind.clone(), data_type, is_flag: false, origin: None });
                        self.vars.made.insert(slot, None);
                        slot
                    }
                    None if self.probe => continue,
                    None => {
                        return Err(plan_err(format!("RECALL: keep= の「{v}」に代入がありません（型が決まりません）")))
                    }
                },
            };
            var_slots.push(slot);
        }
        let flag_slot = match &r.in_flag {
            None => None,
            Some(name) => match self.vars.get(name) {
                Some(slot) if self.probe => Some(slot),
                Some(_) => {
                    return Err(plan_err(format!(
                        "RECALL: in={name} は、既にある変数と同じ名前です（in= の重複宣言は禁止）"
                    )))
                }
                None => Some(self.vars.add(Var {
                    name: name.clone(),
                    kind: Kind::Int,
                    data_type: DataType::Int64,
                    is_flag: true,
                    origin: None,
                })),
            },
        };
        if self.probe {
            return Ok(None);
        }
        for v in &r.var {
            self.recall_owner.insert(fold(v), r.line);
        }
        let index = self.recalls.len();
        self.recalls.push(RecallSpec { line: r.line, key_slots: key_slots.clone(), var_slots: var_slots.clone(), conflict, key_names: r.key.clone() });
        Ok(Some(PStmt::Recall { index, key_slots, var_slots, flag_slot, line: r.line }))
    }

    /// 変数の並びの繰り返し（FOREACH v in (of ...)。リファレンス 23.2）をコンパイルする。
    /// 本体を変数ごとに1回ずつコンパイルして並べる（v はその回の変数の別名）。実行時の仕組みは要らない。
    /// 本体の参照データ・OUTPUT・GROUPBY は、どの回も同じ番号を使う（walk_stmts では本体を1回だけ数える）。
    fn compile_var_iterate(&mut self, alias: &str, names: &[String], body: &[Stmt], line: usize) -> Result<Vec<PStmt>> {
        let at = |m: String| plan_err(format!("{line}行目: FOREACH {alias} in (of ...): {m}"));
        if self.vars.aliases.contains_key(&fold(alias)) {
            return Err(at(format!("「{alias}」は外側の繰り返しで別名として使っています。別の名前にしてください")));
        }
        if self.vars.slot(alias).is_some() {
            return Err(at(format!(
                "「{alias}」は PDV にある変数の名前です。別名には PDV に無い名前を使ってください"
            )));
        }
        // 並べる変数は、この文より前に PDV にあり、すべて同じ型であること
        let mut slots = Vec::new();
        for name in names {
            let Some(slot) = self.vars.slot(name) else {
                return Err(at(format!("変数「{name}」がありません（並べる変数は、この文より前に PDV にある必要があります）")));
            };
            let v = &self.vars.vars[slot];
            if v.is_flag {
                return Err(at(format!("「{name}」は in= の変数なので、並べられません")));
            }
            let first = &self.vars.vars[slots.first().copied().unwrap_or(slot)];
            if v.kind != first.kind {
                return Err(at(format!(
                    "並べる変数の型をそろえてください（「{}」は{}、「{name}」は{}です）",
                    first.name,
                    first.kind.label(),
                    v.kind.label()
                )));
            }
            slots.push(slot);
        }
        // GROUPBY に別名を書くと回ごとに集計の内容が変わるので、書けない
        let mut all = Vec::new();
        walk_stmts(body, &mut all);
        for s in all {
            if let Stmt::GroupBy(g) = s {
                let uses = g.key.iter().chain(g.aggs.iter().flat_map(|(_, v)| v.iter().map(|a| &a.var))).any(|n| same(n, alias));
                if uses {
                    return Err(plan_err(format!(
                        "{}行目: GROUPBY に繰り返しの別名「{alias}」は書けません（並べた変数の名前を直接書いてください）",
                        g.line
                    )));
                }
            }
        }

        let (n_source, n_output, n_groups) = (self.n_source, self.n_output, self.groups.len());
        let n_vars = self.vars.vars.len();
        let reuse_before = self.vars.reuse_flags.clone();
        let mut stmts = Vec::new();
        for (i, &slot) in slots.iter().enumerate() {
            // どの回も同じ番号から付け直す
            self.n_source = n_source;
            self.n_output = n_output;
            self.groups.truncate(n_groups);
            self.vars.aliases.insert(fold(alias), slot);
            let compiled = self.compile_stmts(body);
            self.vars.aliases.remove(&fold(alias));
            stmts.extend(compiled?);
            if i == 0 {
                // 1回目に作った in= の変数は、2回目以降は作り直さずに使う
                let flags: Vec<String> =
                    self.vars.vars[n_vars..].iter().filter(|v| v.is_flag).map(|v| fold(&v.name)).collect();
                self.vars.reuse_flags.extend(flags);
            }
        }
        self.vars.reuse_flags = reuse_before;
        Ok(stmts)
    }

    /// 繰り返しの値の並びをコンパイルし、繰り返す変数を決める（リファレンス 23.1）。
    /// 変数が無ければ作り、あれば型が合うことを確かめる。値の式は変数を作る前の PDV で考える。
    fn compile_iter_source(&mut self, it: &Iterate) -> Result<(usize, PIter)> {
        let vars = &self.vars;
        let lookup = |name: &str| vars.get(name).map(|s| (s, vars.vars[s].kind.clone()));
        let label = format!("FOREACH {} in", it.var);
        let (source, kind) = match &it.source {
            IterSource::Range(from, to) => {
                let (from, fk) = compile_expr(from, &lookup)?;
                let (to, tk) = compile_expr(to, &lookup)?;
                if fk != tk || !matches!(fk, Kind::Int | Kind::Date) {
                    return Err(plan_err(format!(
                        "{label} ( 開始 .. 終了 ) の開始と終了は、どちらも整数か、どちらも日付にしてください（開始は{}、終了は{}です）",
                        fk.label(),
                        tk.label()
                    )));
                }
                (PIter::Range(from, to), fk)
            }
            IterSource::Vars(_) => unreachable!("compile_var_iterate で処理済み"),
            IterSource::List(values) => {
                let mut compiled = Vec::new();
                let mut kinds = Vec::new();
                for v in values {
                    let (c, k) = compile_expr(v, &lookup)?;
                    compiled.push(c);
                    kinds.push(k);
                }
                let numeric = kinds.iter().all(|k| matches!(k, Kind::Int | Kind::Float));
                let kind = if numeric && kinds.contains(&Kind::Float) {
                    Kind::Float
                } else if kinds.iter().all(|k| *k == kinds[0]) {
                    kinds[0].clone()
                } else {
                    let list = kinds.iter().map(Kind::label).collect::<Vec<_>>().join("・");
                    return Err(plan_err(format!(
                        "{label} ( 値, 値, ... ) の値の型をそろえてください（{list}が混ざっています）"
                    )));
                };
                let to_float = kind == Kind::Float && kinds.contains(&Kind::Int);
                (PIter::List { values: compiled, to_float }, kind)
            }
        };

        let slot = match self.vars.get(&it.var) {
            Some(slot) => {
                let v = &self.vars.vars[slot];
                if v.is_flag {
                    return Err(plan_err(format!("{label}: 「{}」は in= の変数なので、繰り返しには使えません", it.var)));
                }
                if v.kind != kind {
                    return Err(plan_err(format!(
                        "{label}: 変数「{}」（{}）に{}の値は入れられません",
                        it.var,
                        v.kind.label(),
                        kind.label()
                    )));
                }
                slot
            }
            None => {
                let data_type = kind.canonical_type();
                self.vars.add(Var { name: it.var.clone(), kind, data_type, is_flag: false, origin: None })
            }
        };
        Ok((slot, source))
    }

    /// keep= のうち外周の入力の列（文より前からある変数）を上書きするものを調べる（spec §9）
    fn overwrite_of(&self, spec: &Lookup, stmt_name: &str, key_slots: &[usize], var_slots: &[usize]) -> Option<Box<Overwrite>> {
        if !self.guard_inputs {
            return None;
        }
        let mut columns = Vec::new();
        let mut names = Vec::new();
        for ((&slot, column), name) in var_slots.iter().zip(&spec.var).zip(&spec.var_names) {
            if slot < self.n_fixed {
                columns.push((
                    slot,
                    format!("見つからなかったため、入力の列「{name}」を NULL にしました。別の名前で受け取るには keep=({column} -> 新{name}) と書きます"),
                ));
                names.push(name.clone());
            }
        }
        if columns.is_empty() {
            return None;
        }
        let keys = key_slots.iter().map(|&s| (s, self.vars.vars[s].name.clone())).collect();
        Some(Box::new(Overwrite { line: spec.line, label: format!("{stmt_name} {}", spec.dataset), columns, names, keys }))
    }

    /// IF 以外の文を1つコンパイルする（ふつうは1つの文になる。sum=(1 -> 件数) の GROUPBY は、定数を入れる文が前に付く）
    fn compile_simple(&mut self, stmt: &Stmt) -> Result<Vec<PStmt>> {
        let Compiler { vars, lookup_sources, n_source, n_output, groups, .. } = self;
        let mut stmts: Vec<PStmt> = Vec::new();
        match stmt {
            Stmt::If(_) => unreachable!("compile_stmts で処理済み"),
            Stmt::ForEach(_) | Stmt::Iterate(_) | Stmt::Recall(_) => unreachable!("compile_one で処理済み"),
            Stmt::Lookup(spec) => {
                let (key_slots, var_slots, flag_slot, vcall, near) =
                    compile_ref(vars, lookup_sources[*n_source].clone(), spec, "LOOKUP")
                        .map_err(|e| plan_err(format!("{}行目: {}", spec.line, strip_plan(&e))))?;
                let overwrite = self.overwrite_of(spec, "LOOKUP", &key_slots, &var_slots);
                stmts.push(PStmt::Lookup { index: self.n_source, key_slots, var_slots, flag_slot, vcall, overwrite, near, line: spec.line });
                self.n_source += 1;
            }
            Stmt::Output(o) => {
                // UPDATE・DELETE は、その行の処理をそこで終える（1つの行は、更新か削除のどちらか1回だけ）
                stmts.push(PStmt::Output { index: *n_output, line: o.line, end_row: o.update });
                *n_output += 1;
            }
            Stmt::GroupBy(g) => {
                // sum=(1 -> 件数): 数の定数は、その値を入れた見えない変数（名前は、書いた数そのもの）を作って足す。
                // 「件数 = 1; … sum=件数」と同じ動き。見えない変数は、OUTPUT には出ない
                for (func, items) in &g.aggs {
                    for item in items {
                        let Some(value) = number_constant(&item.var) else { continue };
                        let at = |m: String| plan_err(format!("{}行目: GROUPBY: {m}", g.line));
                        if *func != AggFunc::Sum {
                            return Err(at(format!("{}= に数の定数「{}」は書けません（定数を書けるのは sum= だけです。例: sum=(1 -> 件数)）", func.name(), item.var)));
                        }
                        if item.name.is_none() {
                            return Err(at(format!("sum= の定数「{0}」には、-> で列名を付けます（例: sum=({0} -> 件数)）", item.var)));
                        }
                        let slot = match vars.get(&item.var) {
                            Some(slot) => slot,
                            None => {
                                let kind = if matches!(value, Value::Int(_)) { Kind::Int } else { Kind::Float };
                                let data_type = kind.canonical_type();
                                vars.add(Var { name: item.var.clone(), kind, data_type, is_flag: true, origin: None })
                            }
                        };
                        stmts.push(PStmt::Assign { slot, expr: CExpr::Const(value), to_float: false, line: g.line });
                    }
                }
                let spec = compile_group_by(vars, g)
                    .map_err(|e| plan_err(format!("{}行目: {}", g.line, strip_plan(&e))))?;
                stmts.push(PStmt::GroupBy { index: groups.len(), line: g.line });
                groups.push(spec);
            }
            Stmt::Assign(a) => {
                let at = |e: DataFusionError| plan_err(format!("{}行目: {}", a.line, strip_plan(&e)));
                // 変数 = null;: 既にある変数を NULL にする（型はその変数の型。spec §3.2）
                if a.expr == Expr::Null {
                    let Some(slot) = vars.get(&a.target) else {
                        return Err(at(plan_err(format!(
                            "変数「{}」がまだ無いので、null を代入しても型が決まりません（先に値を代入するか、keep= などで作ってください）",
                            a.target
                        ))));
                    };
                    return Ok(vec![PStmt::Assign { slot, expr: CExpr::Const(Value::Null), to_float: false, line: a.line }]);
                }
                vars.check_cosine(&a.expr, a.line).map_err(|why| at(plan_err(why)))?;
                let lookup = |name: &str| vars.get(name).map(|s| (s, vars.vars[s].kind.clone()));
                let (expr, kind) = compile_expr(&a.expr, &lookup).map_err(at)?;
                // ベクトルの変数をそのまま写すときは、出自も写す（写し = 商品ベクトル;）
                let copied = match (&kind, &a.expr) {
                    (Kind::Vector(_), Expr::Var(from)) => Some(vars.get(from).and_then(|s| vars.vars[s].origin.clone())),
                    (Kind::Vector(_), _) => Some(None),
                    _ => None,
                };

                let before = vars.vars.len();
                let (slot, to_float) = match vars.get(&a.target) {
                    Some(slot) => {
                        let target = &vars.vars[slot].kind;
                        if *target == kind {
                            (slot, false)
                        } else if *target == Kind::Float && kind == Kind::Int {
                            (slot, true)
                        } else {
                            return Err(at(plan_err(format!(
                                "変数「{}」（{}）に{}の値は代入できません{}",
                                a.target,
                                target.label(),
                                kind.label(),
                                if *target == Kind::Int && kind == Kind::Float { vars.float_hint(slot) } else { String::new() }
                            ))));
                        }
                    }
                    None => {
                        let data_type = kind.canonical_type();
                        let slot = vars.add(Var { name: a.target.clone(), kind, data_type, is_flag: false, origin: None });
                        (slot, false)
                    }
                };
                if let Some(origin) = copied {
                    vars.set_origin(slot, origin, slot == before).map_err(|why| at(plan_err(why)))?;
                }
                vars.assigned(slot, slot == before, a.line, &a.expr);
                stmts.push(PStmt::Assign { slot, expr, to_float, line: a.line });
            }
            Stmt::Increment(inc) => {
                // 変数 ++; は 変数 += 1; と同じ
                let stmt = compile_add_assign(vars, &inc.target, &Expr::Int(1), "++", inc.line)?;
                stmts.push(stmt);
            }
            Stmt::AddAssign(a) => {
                let stmt = compile_add_assign(vars, &a.target, &a.expr, "+=", a.line)?;
                stmts.push(stmt);
            }
        }
        Ok(stmts)
    }
}

/// 加算文（変数 += 式; / 変数 ++;）をコンパイルする。
/// - 変数・式とも整数か実数であること
/// - 変数が無ければ式の型で新しく作る
/// - 整数の変数に実数の式は加算できない（代入と同じルール）
fn compile_add_assign(vars: &mut Vars, target: &str, expr: &Expr, op: &str, line: usize) -> Result<PStmt> {
    let at = |e: DataFusionError| plan_err(format!("{line}行目: {}", strip_plan(&e)));
    let lookup = |name: &str| vars.get(name).map(|s| (s, vars.vars[s].kind.clone()));
    let (cexpr, kind) = compile_expr(expr, &lookup).map_err(at)?;
    if !matches!(kind, Kind::Int | Kind::Float) {
        return Err(at(plan_err(format!("{op} の右辺に{}は使えません（整数・実数のみ）", kind.label()))));
    }

    let before = vars.vars.len();
    let slot = match vars.get(target) {
        Some(slot) => {
            let target_kind = &vars.vars[slot].kind;
            match (target_kind, &kind) {
                (Kind::Float, _) | (Kind::Int, Kind::Int) => slot,
                (Kind::Int, _) => {
                    return Err(at(plan_err(format!(
                        "変数「{target}」（整数）に実数を {op} で加算することはできません{}", vars.float_hint(slot)
                    ))))
                }
                _ => {
                    return Err(at(plan_err(format!(
                        "変数「{target}」（{}）に {op} は使えません（整数・実数のみ）",
                        target_kind.label()
                    ))))
                }
            }
        }
        None => {
            let data_type = kind.canonical_type();
            vars.add(Var { name: target.to_string(), kind, data_type, is_flag: false, origin: None })
        }
    };
    vars.assigned(slot, slot == before, line, expr);
    let target_float = vars.vars[slot].kind == Kind::Float;
    Ok(PStmt::AddAssign { slot, expr: cexpr, target_float, line })
}

// ---------------------------------------------------------------------------
// ユーザ仮想データセット（.vds）の本体（リファレンス 18章）
// ---------------------------------------------------------------------------

/// 結果の列1つ（key= の引数・keep= の列）
#[derive(Debug, Clone, PartialEq)]
pub struct VdsColumnPlan {
    pub name: String,
    /// 本体の PDV のスロット
    pub slot: usize,
    pub kind: Kind,
    /// key= の引数のデフォルト値（spec §3A.5）。keep= の列と、デフォルト値の無い引数は None
    pub default: Option<Value>,
}

/// コンパイル済みの .vds の定義
#[derive(Debug, Clone)]
pub struct VdsPlan {
    /// 本体の PDV（先頭から key= の引数、_STEP_、本体で作る変数）
    pub vars: Vec<Var>,
    pub stmts: Vec<PStmt>,
    /// 結果の列（key= の引数 → keep= の列の順）
    pub columns: Vec<VdsColumnPlan>,
    /// 先頭から何列が key= の引数か
    pub n_keys: usize,
    /// _STEP_ のスロット
    pub step_slot: usize,
    /// 本体の中の参照データ（sys の仮想データセット。文を前順にたどった順）
    pub sources: Vec<SysDs>,
}

fn kind_of(ty: VdsType) -> Kind {
    match ty {
        VdsType::Int => Kind::Int,
        VdsType::Float => Kind::Float,
        VdsType::Str => Kind::Str,
        VdsType::Bool => Kind::Bool,
        VdsType::Date => Kind::Date,
    }
}

/// key= の引数のデフォルト値を、引数の型の値にする（spec §3A.5）。
/// 書けるのは整数・実数・文字列・日付の定数（数値は前に - を付けてよい）。float の引数には整数の定数も書ける
fn default_value(c: &VdsColumn) -> Result<Option<Value>> {
    let Some(e) = &c.default else { return Ok(None) };
    let constant = match e {
        Expr::Int(i) => Some(Value::Int(*i)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Neg(inner) => match inner.as_ref() {
            Expr::Int(i) => i.checked_neg().map(Value::Int),
            Expr::Float(f) => Some(Value::Float(-f)),
            _ => None,
        },
        Expr::Str(s) => Some(Value::Str(s.as_str().into())),
        Expr::Date(d) => Some(Value::Date(*d)),
        _ => None,
    };
    let what = format!("key= の引数「{}」のデフォルト値", c.name);
    let Some(v) = constant else {
        return Err(plan_err(format!(
            "{what}には定数を書きます（整数・実数・文字列・日付の定数。変数・関数・計算・null は書けません）"
        )));
    };
    let v = match (c.ty, v) {
        (VdsType::Bool, _) => {
            return Err(plan_err(format!("{what}: 真偽値の引数にはデフォルト値を書けません（真偽値の定数が無いため）")));
        }
        (VdsType::Float, Value::Int(i)) => Value::Float(i as f64),
        (VdsType::Int, v @ Value::Int(_)) | (VdsType::Float, v @ Value::Float(_)) | (VdsType::Str, v @ Value::Str(_)) | (VdsType::Date, v @ Value::Date(_)) => v,
        (ty, v) => {
            return Err(plan_err(format!("{what}の型が合いません（引数は{}、デフォルト値は {}）", ty.label(), show_value(&v))));
        }
    };
    Ok(Some(v))
}

/// .vds の定義1つをコンパイルする。
/// - 本体の PDV は key= の引数と _STEP_ から始まる（増分ごとに値を入れて実行する）
/// - 引数と _STEP_ には代入できない（呼び出し側・エンジンが決める値）
/// - 本体から参照できるのは sys の仮想データセットだけ（Parquet の参照は【未決】spec §9）
/// - keep= の列は本体で作られていること。OUTPUT; が1つ以上あること
pub fn compile_vds(def: &VdsDef) -> Result<VdsPlan> {
    let at = |line: usize, msg: String| plan_err(format!("{line}行目: {msg}"));
    let mut vars = Vars { vars: Vec::new(), index: HashMap::new(), aliases: HashMap::new(), reuse_flags: HashSet::new(), made: HashMap::new(), notes: Vec::new() };
    let mut columns = Vec::new();
    for c in &def.keys {
        let kind = kind_of(c.ty);
        let default = default_value(c).map_err(|e| at(def.line, strip_plan(&e)))?;
        let slot = vars.add(Var { name: c.name.clone(), data_type: kind.canonical_type(), kind: kind.clone(), is_flag: false, origin: None });
        columns.push(VdsColumnPlan { name: c.name.clone(), slot, kind, default });
    }
    let step_slot = vars.add(Var { name: STEP_VAR.to_string(), data_type: DataType::Int64, kind: Kind::Int, is_flag: false, origin: None });

    // 引数・_STEP_ への代入、参照データ、OUTPUT; の確認
    let mut all = Vec::new();
    walk_stmts(&def.body, &mut all);
    let fixed = |name: &str| -> Option<String> {
        if def.keys.iter().any(|k| same(&k.name, name)) {
            Some(format!("key= の引数「{name}」には代入できません（呼び出し側から渡される値です）"))
        } else if same(name, STEP_VAR) {
            Some(format!("{STEP_VAR} には代入できません（エンジンが 0, 1, 2, ... と数える増分です）"))
        } else {
            None
        }
    };
    let mut sources = Vec::new();
    let mut has_output = false;
    for s in &all {
        let (target, line) = match s {
            Stmt::Assign(a) => (Some(&a.target), a.line),
            Stmt::Increment(i) => (Some(&i.target), i.line),
            Stmt::Iterate(it) => (Some(&it.var), it.line),
            Stmt::Lookup(l) | Stmt::ForEach(InnerForEach { spec: l, .. }) => {
                match resolve_sys(&l.dataset)? {
                    Some(b) if b.finite() => {
                        return Err(at(l.line, format!("仮想データセットの定義の中からは {} を参照できません（同じ引数なら必ず同じ行を返すため。値は呼び出し側から key= で渡します）", l.dataset)))
                    }
                    Some(b) => sources.push(b),
                    None => {
                        return Err(at(
                            l.line,
                            format!("仮想データセットの定義の中からは {} を参照できません（今は sys の仮想データセットだけ参照できます）", l.dataset),
                        ))
                    }
                }
                (None, l.line)
            }
            Stmt::Output(_) => {
                has_output = true;
                (None, 0)
            }
            _ => (None, 0),
        };
        if let Some(msg) = target.and_then(|t| fixed(t)) {
            return Err(at(line, msg));
        }
    }
    if !has_output {
        return Err(at(def.line, "DATASET の本体に OUTPUT; がありません（OUTPUT; で1行を返します）".into()));
    }

    let schemas: Vec<SourceSchema> = sources.iter().map(|&b| SourceSchema::Virtual(VSource::sys(b))).collect();
    // 本体の LOOKUP / FOREACH の列名を、大文字小文字を区別せずに直す（spec §3.2）
    let mut body = def.body.clone();
    resolve_body(&mut body, &schemas, &mut 0, &mut Vec::new())?;
    let mut c = Compiler::new(vars, &schemas);
    let stmts = c.compile_stmts(&body)?;

    for v in &def.vars {
        let slot = c.vars.get(v).ok_or_else(|| {
            at(def.line, format!("keep= の「{v}」が本体で作られていません（本体で {v} = 式; のように値を入れてください）"))
        })?;
        columns.push(VdsColumnPlan { name: v.clone(), slot, kind: c.vars.vars[slot].kind.clone(), default: None });
    }
    Ok(VdsPlan { vars: c.vars.vars, stmts, columns, n_keys: def.keys.len(), step_slot, sources })
}

// ---------------------------------------------------------------------------
// データの側の名前（列名）を、大文字小文字を区別せずに本当の列名に直す（spec §3.2）

/// 大文字小文字だけ違う列のあるデータセットを読んだことの知らせ（パンドラの箱に入れる）
#[derive(Debug, Clone, PartialEq)]
pub struct CaseNote {
    pub line: usize,
    /// 文の説明（例: STREAM 例.データ）
    pub stmt: String,
    /// どの列をどの名前で読んだか
    pub detail: String,
}

/// パンドラの箱に書く文
pub const CASE_NOTE: &str = "大文字小文字だけ違う列があります（取り込み先などでは同じ列とみなされることがあります）";

/// スクリプトの列名（keep= / key= / where=）を、データセットの本当の列名に直したコピーを返す。
/// - 書いたとおりの列を先に探し、無ければ大文字小文字を区別せずに探す
/// - 大文字小文字だけ違う列が2つ以上あり、どちらか決まらなければエラー
/// - そのような列を PDV に入れるときは、keep=(列 -> 変数) の付け替えを求める
/// - 見つからない名前はそのまま残す（コンパイルで「列がありません」のエラーになる）
pub fn resolve_columns(program: &Program, input: &SourceSchema, lookup_sources: &[SourceSchema]) -> Result<(Program, Vec<CaseNote>)> {
    let mut program = program.clone();
    let mut notes = Vec::new();
    let fe = &mut program.stream;
    let label = format!("STREAM {}", fe.dataset);
    let at = |line: usize, m: String| plan_err(format!("{line}行目: {m}"));
    let columns = source_columns(input);
    let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
    let parquet = matches!(input, SourceSchema::Parquet(_));
    resolve_drop(&cols, &label, fe).map_err(|m| at(fe.line, m))?;
    if parquet
        && fe.var.is_empty()
        && let Some(g) = case_groups(&cols).first()
    {
        let names: Vec<String> = g.iter().map(|c| format!("「{c}」")).collect();
        let arrows: Vec<String> = g.iter().enumerate().map(|(i, c)| format!("{c} -> 名前{}", i + 1)).collect();
        return Err(at(
            fe.line,
            format!(
                "{label}: 大文字小文字だけ違う列{}があります。keep= で読む列を書き、keep=({}) のように別の名前に付け替えてください",
                names.join(""),
                arrows.join(" ")
            ),
        ));
    }
    resolve_spec_names(&cols, &label, &mut fe.var, &mut fe.var_names, &mut fe.key, &mut [], &mut fe.where_)
        .map_err(|m| at(fe.line, m))?;
    if parquet {
        let read: Vec<(String, String)> = if fe.var.is_empty() {
            columns.iter().map(|c| (c.clone(), c.clone())).collect()
        } else {
            fe.var.iter().cloned().zip(fe.var_names.iter().cloned()).collect()
        };
        notes.extend(case_note(&cols, &read, &label, fe.line));
    }
    let mut n = 0;
    resolve_body(&mut fe.body, lookup_sources, &mut n, &mut notes)?;
    Ok((program, notes))
}

/// STREAM の drop= を、残りの列の keep= に置き換える
fn resolve_drop(cols: &[&str], label: &str, fe: &mut crate::parser::Stream) -> std::result::Result<(), String> {
    if fe.drop.is_empty() {
        return Ok(());
    }
    let mut dropped: Vec<&str> = Vec::new();
    for name in &fe.drop {
        let c = match find(cols, name) {
            Found::One(c) => c,
            Found::None => return Err(format!("{label}: drop= の列「{name}」が入力データにありません（使える列: {}）", cols.join(", "))),
            Found::Ambiguous(hits) => {
                let names: Vec<String> = hits.iter().map(|c| format!("「{c}」")).collect();
                return Err(format!("{label}: drop= の「{name}」は、大文字小文字だけ違う列{}のどちらか決まりません（列名を書いたとおりの大文字小文字で書いてください）", names.join("")));
            }
        };
        if dropped.contains(&c) {
            return Err(format!("{label}: drop= に「{name}」が2回書かれています"));
        }
        dropped.push(c);
    }
    fe.var = cols.iter().filter(|c| !dropped.contains(c)).map(|c| c.to_string()).collect();
    if fe.var.is_empty() {
        return Err(format!("{label}: drop= で全部の列を外しています"));
    }
    fe.var_names = fe.var.clone();
    fe.drop.clear();
    Ok(())
}

/// 本体の LOOKUP / 内側 FOREACH の列名を直す（参照データは文を前順にたどった順。walk_stmts と同じ）
fn resolve_body(body: &mut [Stmt], sources: &[SourceSchema], n: &mut usize, notes: &mut Vec<CaseNote>) -> Result<()> {
    for stmt in body {
        match stmt {
            Stmt::Lookup(l) => resolve_lookup(l, "LOOKUP", sources, n, notes)?,
            Stmt::ForEach(f) => {
                resolve_lookup(&mut f.spec, "FOREACH", sources, n, notes)?;
                resolve_body(&mut f.body, sources, n, notes)?;
            }
            Stmt::If(i) => {
                resolve_body(&mut i.then, sources, n, notes)?;
                resolve_body(&mut i.else_, sources, n, notes)?;
            }
            Stmt::Iterate(it) => resolve_body(&mut it.body, sources, n, notes)?,
            _ => {}
        }
    }
    Ok(())
}

fn resolve_lookup(l: &mut Lookup, stmt_name: &str, sources: &[SourceSchema], n: &mut usize, notes: &mut Vec<CaseNote>) -> Result<()> {
    let Some(source) = sources.get(*n) else { return Ok(()) };
    *n += 1;
    let label = format!("{stmt_name} {}", l.dataset);
    let columns = source_columns(source);
    let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
    let parquet = matches!(source, SourceSchema::Parquet(_));
    resolve_spec_names(&cols, &label, &mut l.var, &mut l.var_names, &mut l.key, &mut l.order, &mut l.where_)
        .map_err(|m| plan_err(format!("{}行目: {m}", l.line)))?;
    if parquet {
        let read: Vec<(String, String)> = l.var.iter().cloned().zip(l.var_names.iter().cloned()).collect();
        notes.extend(case_note(&cols, &read, &label, l.line));
    }
    Ok(())
}

fn source_columns(source: &SourceSchema) -> Vec<String> {
    match source {
        SourceSchema::Parquet(schema) => schema.fields().iter().map(|f| f.name().clone()).collect(),
        SourceSchema::Virtual(ds) => ds.columns().into_iter().map(|c| c.name).collect(),
    }
}

/// 1つの文の keep= / key= / sortkey= / where= の列名を直す。エラーは行番号の無いメッセージで返す
#[allow(clippy::too_many_arguments)]
fn resolve_spec_names(
    cols: &[&str],
    label: &str,
    var: &mut [String],
    var_names: &mut [String],
    key: &mut [KeyPair],
    order: &mut [String],
    where_: &mut Option<Expr>,
) -> std::result::Result<(), String> {
    let groups = case_groups(cols);
    let ambiguous = |opt: &str, name: &str, hits: &[&str]| {
        let names: Vec<String> = hits.iter().map(|c| format!("「{c}」")).collect();
        format!("{label}: {opt} の「{name}」は、大文字小文字だけ違う列{}のどちらか決まりません（列名を書いたとおりの大文字小文字で書いてください）", names.join(""))
    };
    let resolve = |opt: &str, name: &str| -> std::result::Result<Option<String>, String> {
        match find(cols, name) {
            Found::One(c) => Ok(Some(c.to_string())),
            Found::None => Ok(None),
            Found::Ambiguous(hits) => Err(ambiguous(opt, name, &hits)),
        }
    };
    for (column, name) in var.iter_mut().zip(var_names.iter_mut()) {
        let renamed = column != name;
        let Some(actual) = resolve("keep=", column)? else { continue };
        if !renamed {
            // 付け替えていなければ、変数の名前もファイルの書き方にする
            if let Some(g) = groups.iter().find(|g| g.contains(&actual.as_str())) {
                let others: Vec<String> = g.iter().filter(|c| **c != actual).map(|c| format!("「{c}」")).collect();
                return Err(format!(
                    "{label}: 列「{actual}」には、大文字小文字だけ違う列{}があります。keep=({actual} -> 別の名前) のように付け替えて読んでください",
                    others.join("")
                ));
            }
            *name = actual.clone();
        }
        *column = actual;
    }
    for k in key.iter_mut() {
        if let Some(actual) = resolve("key=", &k.column)? {
            k.column = actual;
        }
    }
    for column in order.iter_mut() {
        if let Some(actual) = resolve("sortkey=", column)? {
            *column = actual;
        }
    }
    if let Some(w) = where_ {
        rename_expr_vars(w, &mut |name: &str| resolve("where=", name))?;
    }
    Ok(())
}

/// 式の中の変数名を、f が返す名前に置き換える（None ならそのまま）
fn rename_expr_vars(
    expr: &mut Expr,
    f: &mut dyn FnMut(&str) -> std::result::Result<Option<String>, String>,
) -> std::result::Result<(), String> {
    match expr {
        Expr::Var(name) => {
            if let Some(actual) = f(name)? {
                *name = actual;
            }
        }
        Expr::Neg(e) | Expr::Not(e) | Expr::IsNull(e, _) | Expr::In(e, _, _) => rename_expr_vars(e, f)?,
        Expr::Call(_, args) => {
            for a in args {
                rename_expr_vars(a, f)?;
            }
        }
        Expr::Binary(_, l, r) => {
            rename_expr_vars(l, f)?;
            rename_expr_vars(r, f)?;
        }
        Expr::Int(_) | Expr::Float(_) | Expr::Str(_) | Expr::Date(_) | Expr::DateTime(_) | Expr::Null | Expr::Bind(_) | Expr::BindSet(_) | Expr::BindNull(_) => {}
    }
    Ok(())
}

/// 大文字小文字だけ違う列のあるデータセットを読んだときの知らせ。read は (列, 入れた変数)
fn case_note(cols: &[&str], read: &[(String, String)], label: &str, line: usize) -> Option<CaseNote> {
    let groups = case_groups(cols);
    if groups.is_empty() {
        return None;
    }
    let parts: Vec<String> = groups
        .iter()
        .map(|g| {
            g.iter()
                .map(|c| match read.iter().find(|(col, _)| col == c) {
                    Some((_, name)) if name == c => format!("{c}（そのまま読んだ）"),
                    Some((_, name)) => format!("{c} → {name}"),
                    None => format!("{c}（読まなかった）"),
                })
                .collect::<Vec<_>>()
                .join("、")
        })
        .collect();
    Some(CaseNote { line, stmt: label.to_string(), detail: parts.join(" ／ ") })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;
    use crate::value::Value;

    fn schema(cols: &[(&str, DataType)]) -> Schema {
        Schema::new(
            cols.iter()
                .map(|(n, t)| Field::new(*n, t.clone(), true))
                .collect::<Vec<_>>(),
        )
    }

    fn detail() -> Schema {
        schema(&[("id", DataType::Utf8View), ("売上", DataType::Int64)])
    }

    fn master() -> Schema {
        schema(&[
            ("id", DataType::Utf8),
            ("名前", DataType::Utf8),
            ("日時", DataType::Int64),
        ])
    }

    fn compile_src(src: &str, lookups: &[&Schema]) -> Result<Plan> {
        let sources: Vec<SourceSchema> = lookups.iter().map(|s| SourceSchema::Parquet(s)).collect();
        compile(&parse(src).unwrap(), SourceSchema::Parquet(&detail()), &sources)
    }

    /// 参照データがすべてシステム仮想データセット b のスクリプトをコンパイルする
    fn compile_builtin(src: &str, b: SysDs, n: usize) -> Result<Plan> {
        compile(&parse(src).unwrap(), SourceSchema::Parquet(&detail()), &vec![SourceSchema::Virtual(VSource::sys(b)); n])
    }

    /// 参照データがすべて sys.for のスクリプトをコンパイルする
    fn compile_for(src: &str, n: usize) -> Result<Plan> {
        compile_builtin(src, SysDs::For, n)
    }

    fn vcall_of(stmt: &PStmt) -> &VCall {
        match stmt {
            PStmt::Lookup { vcall: Some(v), .. } | PStmt::ForEach { vcall: Some(v), .. } => v,
            other => panic!("仮想データセットの呼び出しのはず: {other:?}"),
        }
    }

    #[test]
    fn 変数名の大文字小文字は区別しない() {
        // TOTAL は Total と同じ変数（書き方は最初に作ったときの Total）。入力の列 売上 を ID・売上 以外の書き方でも使える
        let p = compile_src(
            "STREAM d; Total = 売上; TOTAL = total + 1; Id2 = ID; OUTPUT o keep=(TOTAL id2); GROUPBY g key=ID2 sum=total; RUN;",
            &[],
        )
        .unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["id", "売上", "Total", "Id2"]);
        assert_eq!(p.outputs[0].slots, [2, 3]);
        let g = &p.groups[0];
        assert_eq!(g.aggs[0].name, "Total");
        // 同じ変数に2つの集計なら 変数名_集計名（変数の書き方で）
        let p = compile_src("STREAM d; GROUPBY g key=ID sum=売上 MAX=売上; RUN;", &[]).unwrap();
        let names: Vec<&str> = p.groups[0].aggs.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["売上_sum", "売上_max"]);
        // RECALL・FOREACH in (of ...)・in= も同じ
        let p = compile_for(
            "STREAM d; RECALL key=ID keep=累計X in=あり; 累計x = coalesce(累計X, 0) + 売上; Ａ = 1; FOREACH v in (of ａ); V = 2; END; FOREACH sys.for keep=i in=F rows=1; END; RUN;",
            1,
        )
        .unwrap();
        assert!(p.vars.iter().filter(|v| v.name.eq_ignore_ascii_case("累計x")).count() == 1);
        for (src, msg) in [
            ("STREAM d; x = 1; OUTPUT o keep=(x X); RUN;", "変数「X」が2回書かれています"),
            ("STREAM d; GROUPBY g key=(id ID); RUN;", "key= に「ID」が2回書かれています"),
            ("STREAM d; x = 1; GROUPBY g key=id sum=(x X); RUN;", "sum= に「X」が2回書かれています"),
            ("STREAM d; x = 1; FOREACH X in (of 売上); END; RUN;", "「X」は PDV にある変数の名前です"),
            ("STREAM d; RECALL key=ID keep=(c C); c = 1; RUN;", "keep= に「C」が2回書かれています"),
            ("STREAM d; RECALL key=id keep=ID; RUN;", "「ID」が key= と keep= の両方に書かれています"),
            ("STREAM d; FOREACH sys.for keep=i in=f rows=1; END; FOREACH sys.for keep=j in=F rows=1; END; RUN;", "in=F は、既にある変数と同じ名前です"),
        ] {
            let e = match compile_for(src, 2) {
                Ok(_) => panic!("{src}: エラーのはず"),
                Err(e) => e.to_string(),
            };
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn 仮想データセットの呼び出し() {
        // 売上 のスロットは 1。where= は作った行の列（keep= に書いた j の 1 つ）の後ろに PDV（1 + スロット）
        let p = compile_for(
            "STREAM d; FOREACH sys.for keep=j where=(j > 売上 and j ^= 5) rows=売上..(売上 + 5); END; RUN;",
            1,
        )
        .unwrap();
        let v = vcall_of(&p.stmts[0]);
        assert!(v.args.is_empty());
        assert!(v.filter.is_some());
        assert_eq!(v.filter_desc.as_deref(), Some("j > 売上 and j ^= 5"));
        assert_eq!(v.firstrow, Some(CExpr::Slot(1)));
        assert!(v.rows_to.is_some());
        assert_eq!(v.var_cols, vec![0]);
        // j は PDV に入る
        assert!(p.vars.iter().any(|x| x.name == "j"));
        // LOOKUP: where= と row= を書ける、rows= は無い
        let p = compile_for("STREAM d; LOOKUP sys.for keep=i in=f where=(i > 10) row=3; RUN;", 1).unwrap();
        let v = vcall_of(&p.stmts[0]);
        assert!(v.rows.is_none() && v.filter.is_some() && v.firstrow.is_some());
        // 引数のある組み込み（sys.dfor）: key= の変数は引数になる
        let p = compile_builtin("STREAM d;\n  日 = '2026-01-01'd;\n  LOOKUP sys.dfor keep=date key=(日 -> start_date);\nRUN;", SysDs::Date, 1).unwrap();
        let v = vcall_of(&p.stmts[1]);
        assert_eq!(v.args, vec![CExpr::Slot(2)]);
        assert_eq!(v.key_slots, vec![2]);
    }

    #[test]
    fn エラー_仮想データセットの呼び出し() {
        for (src, msg) in [
            ("FOREACH sys.for keep=i; END;", "FOREACH sys.for: 仮想データセットの FOREACH には rows= が必要です"),
            ("LOOKUP sys.for keep=i rows=2;", "LOOKUP sys.for: 仮想データセットの LOOKUP には rows= は書けません（LOOKUP はいつも1行です。何行目かは row=3 のように書きます"),
            ("FOREACH sys.for keep=i sortkey=i rows=2; END;", "FOREACH sys.for: 仮想データセットには sortkey= は書けません"),
            ("FOREACH sys.for keep=i key=(売上 -> i) rows=2; END;", "key= に書けるのは引数だけです（「i」は sys.for の引数ではありません。引数: 。作った行を絞るときは where= に書きます）"),
            ("FOREACH sys.for keep=i rows=id; END;", "FOREACH sys.for の rows= には整数を書きます（文字列になっています）"),
            ("FOREACH sys.for keep=i rows=1.5..2; END;", "FOREACH sys.for の rows= の始まりには整数を書きます（実数になっています）"),
            ("FOREACH sys.for keep=i rows=1..2.5; END;", "FOREACH sys.for の rows= の終わりには整数を書きます（実数になっています）"),
            ("FOREACH sys.for keep=i rows=2..; END;", "rows= の終わりを省けるのは、行の数が決まっている仮想データセットだけです"),
            ("FOREACH sys.for keep=i where=(無い > 1) rows=1; END;", "FOREACH sys.for の where=: "),
        ] {
            let e = compile_for(&format!("STREAM d;\n  {src}\nRUN;"), 1).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
            assert!(e.contains("2行目"), "{src}: {e}");
        }
        // sys.for は、keep= に書いた名前が列になる（好きな名前を書ける）
        compile_for("STREAM d;\n  FOREACH sys.for keep=値 where=(値 > 1) rows=1; END;\nRUN;", 1).unwrap();
        // 引数のある組み込み
        for (src, msg) in [
            ("LOOKUP sys.dfor keep=date;", "key= で引数「start_date」を渡してください"),
            ("LOOKUP sys.dfor keep=date key=(売上 -> start_date);", "型が違います"),
            // 名前だけを書いて、キーに無ければ、書き方を知らせる
            ("LOOKUP sys.dfor keep=date key=売上;", "「売上」というキーはありません（sys.dfor のキー: start_date）。key=(売上 -> start_date) のように"),
        ] {
            let e = compile_builtin(&format!("STREAM d;\n  {src}\nRUN;"), SysDs::Date, 1).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
        // Parquet には rows= / row= は書けない
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=id row=1; RUN;", &[&master()]).unwrap_err().to_string();
        assert!(e.contains("LOOKUP m: row= は仮想データセットにだけ書けます"), "{e}");
        let e = compile_src("STREAM d rows=1; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("STREAM d: rows= は、仮想データセットにだけ書けます"), "{e}");
    }

    #[test]
    fn vds_の引数は名前で渡す() {
        let def = crate::parser::parse_vds(
            "DATASET key=(店 str 基準日 date) keep=(日付 経過日数);\n  日付 = 基準日 + _STEP_;\n  経過日数 = _STEP_;\n  OUTPUT;\nEND;",
        )
        .unwrap()
        .remove(0);
        let user = VSource::User(std::sync::Arc::new(crate::virtual_ds::UserVds {
            name: "暦.期間".into(),
            file: "期間.vds".into(),
            plan: compile_vds(&def).unwrap(),
        }));
        // PDV: 受付日（日付）、店（文字列）、支店（文字列）
        let compile_with = |keys: &str| {
            let src = format!(
                "STREAM d;\n  受付日 = '2026-12-25'd; 店 = 'a'; 支店 = 'b';\n  FOREACH 暦.期間 keep=(日付 経過日数) key={keys} where=(日付 > 基準日) rows=3; END;\nRUN;"
            );
            compile(&parse(&src).unwrap(), SourceSchema::Parquet(&detail()), &[SourceSchema::Virtual(user.clone())])
        };
        let args_of = |p: &Plan| {
            let PStmt::ForEach { vcall: Some(v), .. } = &p.stmts[3] else { panic!("仮想データセットの FOREACH のはず") };
            v.args.iter().map(|a| match a { CExpr::Slot(s) => p.vars[*s].name.clone(), other => format!("{other:?}") }).collect::<Vec<_>>()
        };
        // 名前で
        assert_eq!(args_of(&compile_with("(店 受付日 -> 基準日)").unwrap()), ["店", "受付日"]);
        assert_eq!(args_of(&compile_with("(受付日 -> 基準日 支店 -> 店)").unwrap()), ["支店", "受付日"]);
        // 型が合わなければエラー（支店 は文字列、基準日 は日付）
        let e = compile_with("(店 支店 -> 基準日)").unwrap_err().to_string();
        assert!(e.contains("型が違います"), "{e}");
        // キーに無い名前だけを書いたら、まだ渡していないキーで、書き方を知らせる
        let e = compile_with("(店 受付日)").unwrap_err().to_string();
        assert!(e.contains("FOREACH 暦.期間: 「受付日」というキーはありません（暦.期間 のキー: 店 基準日）。key=(受付日 -> 基準日) のように"), "{e}");
    }

    #[test]
    fn vds_の本体() {
        let src = "DATASET key=(基準日 date) keep=(年月 月初 経過);
  日付 = 基準日 + _STEP_;
  年月 = year(日付) * 100 + month(日付);
  LOOKUP sys.dfor keep=(month_start -> 月初) key=(日付 -> start_date);
  経過 = _STEP_;
  IF 経過 >= 0 THEN OUTPUT;
END;";
        let def = crate::parser::parse_vds(src).unwrap().remove(0);
        let p = compile_vds(&def).unwrap();
        let cols: Vec<(&str, usize, &Kind)> = p.columns.iter().map(|c| (c.name.as_str(), c.slot, &c.kind)).collect();
        // スロット: 基準日 0、_STEP_ 1、日付 2、年月 3、月初 4、経過 5
        assert_eq!(cols, [("基準日", 0, &Kind::Date), ("年月", 3, &Kind::Int), ("月初", 4, &Kind::Date), ("経過", 5, &Kind::Int)]);
        assert_eq!(p.n_keys, 1);
        assert_eq!(p.step_slot, 1);
        assert_eq!(p.sources, [SysDs::Date]);
    }

    #[test]
    fn エラー_vds_の本体() {
        let head = "DATASET key=(k int) keep=(x);\n";
        for (body, msg) in [
            ("  x = 1;\nEND;", "1行目: DATASET の本体に OUTPUT; がありません"),
            ("  OUTPUT;\nEND;", "1行目: keep= の「x」が本体で作られていません（本体で x = 式; のように値を入れてください）"),
            ("  x = 1;\n  k = 2;\n  OUTPUT;\nEND;", "3行目: key= の引数「k」には代入できません（呼び出し側から渡される値です）"),
            ("  x = 1;\n  IF x THEN _STEP_ = _STEP_ + 1;\n  OUTPUT;\nEND;", "3行目: _STEP_ には代入できません（エンジンが 0, 1, 2, ... と数える増分です）"),
            ("  x = 1;\n  k ++;\n  OUTPUT;\nEND;", "3行目: key= の引数「k」には代入できません"),
            ("  FOREACH _STEP_ in (1 .. 3); END;\n  x = 1;\n  OUTPUT;\nEND;", "2行目: _STEP_ には代入できません"),
            ("  LOOKUP 暦.祝日 keep=名前 key=(x -> 日付);\n  x = 1;\n  OUTPUT;\nEND;", "2行目: 仮想データセットの定義の中からは 暦.祝日 を参照できません（今は sys の仮想データセットだけ参照できます）"),
            ("  x = 無い + 1;\n  OUTPUT;\nEND;", "2行目:"),
        ] {
            let def = crate::parser::parse_vds(&format!("{head}{body}")).unwrap().remove(0);
            let e = compile_vds(&def).unwrap_err().to_string();
            assert!(e.contains(msg), "{body}: {e}");
        }
    }

    #[test]
    fn vds_のデフォルト値() {
        let def = crate::parser::parse_vds(
            "DATASET key=(基準日 date = '2026-12-01'd 向き int = -1 率 float = 2 店 str = '本社' 区分 int) keep=(日付);\n  日付 = 基準日 + _STEP_;\n  OUTPUT;\nEND;",
        )
        .unwrap()
        .remove(0);
        let plan = compile_vds(&def).unwrap();
        let defaults: Vec<Option<Value>> = plan.columns.iter().map(|c| c.default.clone()).collect();
        // float の引数の整数の定数は実数にする。keep= の列は None
        assert_eq!(
            defaults,
            [Some(Value::Date(20788)), Some(Value::Int(-1)), Some(Value::Float(2.0)), Some(Value::Str("本社".into())), None, None]
        );
        let user = VSource::User(std::sync::Arc::new(crate::virtual_ds::UserVds { name: "暦.歩く".into(), file: "歩く.vds".into(), plan }));
        let compile_with = |keys: &str| {
            let src = format!("STREAM d;\n  n = 3;\n  FOREACH 暦.歩く keep=日付 {keys} rows=3; END;\nRUN;");
            compile(&parse(&src).unwrap(), SourceSchema::Parquet(&detail()), &[SourceSchema::Virtual(user.clone())])
        };
        let args_of = |p: &Plan| {
            let PStmt::ForEach { vcall: Some(v), .. } = &p.stmts[1] else { panic!("仮想データセットの FOREACH のはず") };
            v.args
                .iter()
                .map(|a| match a {
                    CExpr::Slot(s) => p.vars[*s].name.clone(),
                    CExpr::Const(v) => show_value(v),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
        };
        // 省いた引数はデフォルト値、渡した引数はその値
        assert_eq!(args_of(&compile_with("key=(n -> 区分)").unwrap()), ["2026-12-01", "-1", "2", "'本社'", "n"]);
        assert_eq!(args_of(&compile_with("key=(n -> 区分 n -> 向き)").unwrap()), ["2026-12-01", "n", "2", "'本社'", "n"]);
        // デフォルト値の無い引数は省けない
        let e = compile_with("").unwrap_err().to_string();
        assert!(e.contains("FOREACH 暦.歩く: key= で引数「区分」を渡してください"), "{e}");
    }

    #[test]
    fn エラー_vds_のデフォルト値() {
        for (key, msg) in [
            ("k int = x", "1行目: key= の引数「k」のデフォルト値には定数を書きます"),
            ("k int = 1 + 1", "1行目: key= の引数「k」のデフォルト値には定数を書きます"),
            ("k date = today()", "1行目: key= の引数「k」のデフォルト値には定数を書きます"),
            ("k int = null", "1行目: key= の引数「k」のデフォルト値には定数を書きます"),
            ("k int = 'a'", "1行目: key= の引数「k」のデフォルト値の型が合いません（引数は整数、デフォルト値は 'a'）"),
            ("k int = 1.5", "1行目: key= の引数「k」のデフォルト値の型が合いません（引数は整数、デフォルト値は 1.5）"),
            ("k date = 20000", "の型が合いません（引数は日付、デフォルト値は 20000）"),
            ("k bool = 1", "1行目: key= の引数「k」のデフォルト値: 真偽値の引数にはデフォルト値を書けません（真偽値の定数が無いため）"),
        ] {
            let def = crate::parser::parse_vds(&format!("DATASET key=({key}) keep=(x);\n  x = 1;\n  OUTPUT;\nEND;")).unwrap().remove(0);
            let e = compile_vds(&def).unwrap_err().to_string();
            assert!(e.contains(msg), "{key}: {e}");
        }
    }

    #[test]
    fn null_の代入と判定() {
        let p = compile_src("STREAM d;\n  x = 1.5;\n  x = null;\n  y = x is null;\n  IF 売上 is not null THEN 売上 = NULL;\nRUN;", &[]).unwrap();
        assert!(matches!(&p.stmts[1], PStmt::Assign { slot: 2, expr: CExpr::Const(Value::Null), .. }));
        let kinds: Vec<&Kind> = p.vars.iter().map(|v| &v.kind).collect();
        assert_eq!(kinds, [&Kind::Str, &Kind::Int, &Kind::Float, &Kind::Bool]);

        for (src, msg) in [
            // 比較に null を書くと常に不明なので、is null を案内する
            ("IF 売上 = null THEN x = 1;", "2行目: null は「変数 = null;」の形の代入にだけ書けます（NULL かどうかの判定には x is null / x is not null を使います）"),
            ("x = 売上 + null;", "null は「変数 = null;」の形の代入にだけ書けます"),
            // 型が決まらない
            ("新しい変数 = null;", "2行目: 変数「新しい変数」がまだ無いので、null を代入しても型が決まりません"),
        ] {
            let e = compile_src(&format!("STREAM d;\n  {src}\nRUN;"), &[]).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn 繰り返しの変数() {
        let p = compile_src(
            "STREAM d;
  FOREACH i in (1 .. 売上);
    FOREACH dt in ('2026-01-01'd .. '2026-01-03'd); END;
    FOREACH v in (1, 2.5, 売上); END;
  END;
  FOREACH 売上 in (1 .. 3); END;
RUN;",
            &[],
        )
        .unwrap();
        let kinds: Vec<(&str, &Kind)> = p.vars.iter().map(|v| (v.name.as_str(), &v.kind)).collect();
        assert_eq!(
            kinds,
            [("id", &Kind::Str), ("売上", &Kind::Int), ("i", &Kind::Int), ("dt", &Kind::Date), ("v", &Kind::Float)]
        );
        let PStmt::Iterate { slot: 2, body, .. } = &p.stmts[0] else { panic!("繰り返しのはず: {:?}", p.stmts[0]) };
        let PStmt::Iterate { source: PIter::List { to_float: true, .. }, .. } = &body[1] else { panic!("実数の並びのはず") };
        // 既にある変数（入力列の 売上）も繰り返しに使える
        assert!(matches!(&p.stmts[1], PStmt::Iterate { slot: 1, .. }));
    }

    #[test]
    fn 変数の並びの繰り返しは本体を変数ごとに写す() {
        let m = master();
        let p = compile_src(
            "STREAM d;
  a1 = 1; a2 = 2;
  FOREACH v in (of a1-a2);
    v = v * 10;
    LOOKUP m keep=名前 key=(id -> id) in=有;
    OUTPUT o;
  END;
  OUTPUT o2;
RUN;",
            &[&m],
        )
        .unwrap();
        // 別名 v は PDV に乗らない。in= の変数は1つだけ
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["id", "売上", "a1", "a2", "名前", "有"]);
        // 代入 2 + （代入・LOOKUP・OUTPUT）× 2 + OUTPUT
        assert_eq!(p.stmts.len(), 9);
        let assign_slots: Vec<usize> = p.stmts[2..]
            .iter()
            .filter_map(|s| match s {
                PStmt::Assign { slot, .. } => Some(*slot),
                _ => None,
            })
            .collect();
        assert_eq!(assign_slots, [2, 3]); // 1回目は a1、2回目は a2
        // LOOKUP・OUTPUT はどの回も同じ番号。後ろの OUTPUT は次の番号
        let indexes: Vec<(&str, usize)> = p.stmts
            .iter()
            .filter_map(|s| match s {
                PStmt::Lookup { index, .. } => Some(("LOOKUP", *index)),
                PStmt::Output { index, .. } => Some(("OUTPUT", *index)),
                _ => None,
            })
            .collect();
        assert_eq!(indexes, [("LOOKUP", 0), ("OUTPUT", 0), ("LOOKUP", 0), ("OUTPUT", 0), ("OUTPUT", 1)]);
    }

    #[test]
    fn エラー_変数の並びの繰り返し() {
        for (src, msg) in [
            ("FOREACH v in (of a1-a3); END;", "3行目: FOREACH v in (of ...): 変数「a3」がありません（並べる変数は、この文より前に PDV にある必要があります）"),
            ("FOREACH v in (of a1 s); END;", "並べる変数の型をそろえてください（「a1」は整数、「s」は文字列です）"),
            ("FOREACH 売上 in (of a1 a2); END;", "「売上」は PDV にある変数の名前です。別名には PDV に無い名前を使ってください"),
            ("FOREACH v in (of a1 a2); FOREACH v in (of a1); END; END;", "「v」は外側の繰り返しで別名として使っています"),
            ("FOREACH v in (of a1 a2); GROUPBY g key=v; END;", "3行目: GROUPBY に繰り返しの別名「v」は書けません"),
            ("FOREACH v in (of a1 a2); v = 'x'; END;", "変数「v」（整数）に文字列の値は代入できません"),
        ] {
            let e = compile_src(&format!("STREAM d;\n  a1 = 1; a2 = 2; s = 'x';\n  {src}\nRUN;"), &[]).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
        // 繰り返しの後では v は使えない
        let e = compile_src("STREAM d; a1 = 1; FOREACH v in (of a1); END; x = v; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("変数「v」がありません"), "{e}");
    }

    #[test]
    fn エラー_繰り返し() {
        for (src, msg) in [
            ("FOREACH i in (1 .. '2026-01-01'd); END;", "2行目: FOREACH i in ( 開始 .. 終了 ) の開始と終了は、どちらも整数か、どちらも日付にしてください（開始は整数、終了は日付です）"),
            ("FOREACH i in (1.5 .. 3.5); END;", "開始は実数、終了は実数です"),
            ("FOREACH i in (1, 'a'); END;", "2行目: FOREACH i in ( 値, 値, ... ) の値の型をそろえてください（整数・文字列が混ざっています）"),
            ("FOREACH id in (1 .. 3); END;", "2行目: FOREACH id in: 変数「id」（文字列）に整数の値は入れられません"),
            ("FOREACH i in (1 .. 上限); END;", "変数「上限」がありません"),
            // 自分自身は範囲の式では使えない（範囲を計算する時点ではまだ無い）
            ("FOREACH i in (1 .. i); END;", "変数「i」がありません"),
        ] {
            let e = compile_src(&format!("STREAM d;\n  {src}\nRUN;"), &[]).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    /// STREAM がシステム仮想データセット b のスクリプトをコンパイルする（参照データは無し）
    fn compile_outer(src: &str, b: SysDs) -> Result<Plan> {
        compile(&parse(src).unwrap(), SourceSchema::Virtual(VSource::sys(b)), &[])
    }

    #[test]
    fn 外周の仮想データセット() {
        // keep= を省略すると全列（sys.for は i の 1 つ）。作った行の列が PDV の最初の変数になる
        let p = compile_outer("STREAM sys.for where=(i ^= 2) rows=2..4; x = i * 2; RUN;", SysDs::For).unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["i", "x"]);
        let v = p.input_vcall.as_ref().unwrap();
        assert_eq!(v.rows_to, Some(CExpr::Const(Value::Int(4))));
        assert_eq!(v.firstrow, Some(CExpr::Const(Value::Int(2))));
        // key=(定数 -> 引数) は引数の値になる
        let p = compile_outer("STREAM sys.dfor keep=date key=('2026-01-01'd -> start_date) rows=3; RUN;", SysDs::Date).unwrap();
        let v = p.input_vcall.as_ref().unwrap();
        assert!(matches!(v.args[..], [CExpr::Const(Value::Date(_))]));
        assert!(v.key_slots.is_empty());
    }

    #[test]
    fn エラー_外周の仮想データセット() {
        // 外周では PDV の変数はまだ無い
        let e = compile_outer("STREAM sys.for where=(i <= 上限) rows=3; RUN;", SysDs::For).unwrap_err().to_string();
        assert!(e.contains("上限"), "{e}");
        let e = compile_outer("STREAM sys.for rows=n2; RUN;", SysDs::For).unwrap_err().to_string();
        assert!(e.contains("1行目: STREAM sys.for の rows=: "), "{e}");
        let e = compile_outer("STREAM sys.dfor keep=date key=(1 -> 値) rows=3; RUN;", SysDs::Date).unwrap_err().to_string();
        // キーの名前は決まっている（好きな名前は付けられない）
        assert!(e.contains("1行目: STREAM sys.dfor: 「値」というキーはありません（sys.dfor のキー: start_date）"), "{e}");
        let e = compile_outer("STREAM sys.dfor keep=date key=('a' -> start_date) rows=3; RUN;", SysDs::Date).unwrap_err().to_string();
        assert!(e.contains("key= の引数「start_date」（日付）に文字列の定数は使えません"), "{e}");
        // Parquet の STREAM には key= を書けない
        let e = compile_src("STREAM d key=id; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("STREAM d: key= は、仮想データセットにだけ書けます"), "{e}");
        // 仮想データセットの LOOKUP / 内側 FOREACH の key= は引数なので、右側に定数を書ける
        let p = compile_builtin("STREAM d; LOOKUP sys.dfor keep=date key=('2026-01-01'd -> start_date); RUN;", SysDs::Date, 1).unwrap();
        assert!(matches!(vcall_of(&p.stmts[0]).args[..], [CExpr::Const(Value::Date(_))]));
    }

    #[test]
    fn エラー_parquet_の参照データには_key_が必要() {
        let m = master();
        let e = compile_src("STREAM d;\n LOOKUP m keep=名前;\nRUN;", &[&m]).unwrap_err().to_string();
        assert!(e.contains("2行目: LOOKUP には key= が必要です"), "{e}");
        // FOREACH は key= を省ける（全部の行を回す）
        assert!(compile_src("STREAM d;\n FOREACH m keep=名前; END;\nRUN;", &[&m]).is_ok());
    }

    #[test]
    fn 外周の_var_は書いた順() {
        let p = compile_src("STREAM d keep=(売上 id); RUN;", &[]).unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["売上", "id"]);
        assert_eq!(p.read_columns, ["売上", "id"]);
        assert!(p.where_.is_none());
    }

    #[test]
    fn 外周の_where_は_var_に無い列も使えて_pdv_には入らない() {
        // 全部 DataFusion に渡せる条件: エンジン側では id を読む必要がない
        let p = compile_src("STREAM d keep=売上 where=(id = 'x' and 売上 > 0); RUN;", &[]).unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["売上"]);
        assert_eq!(p.read_columns, ["売上"]);
        assert_eq!(p.input_slots, [0]);
        assert!(p.pushed_where.is_some());
        assert!(p.where_.is_none());

        // 整数の計算を含む部分はエンジン内で評価する: そのために id を読むが PDV には入れない
        let p = compile_src("STREAM d keep=売上 where=(id = 'x' and 売上 + 1 > 0); RUN;", &[]).unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["売上"]);
        assert_eq!(p.read_columns, ["売上"]);
        assert_eq!(p.pushed_where.as_ref().unwrap().to_string(), "id = Utf8(\"x\")");
        assert!(p.where_.is_some());

        let p = compile_src("STREAM d keep=id where=(売上 * 2 > 0); RUN;", &[]).unwrap();
        assert_eq!(p.read_columns, ["id", "売上"]);
        assert!(p.pushed_where.is_none() && p.where_.is_some());
    }

    #[test]
    fn エラー_外周の_var_に無い列() {
        let e = compile_src("STREAM d keep=(売上 zz);\nRUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("1行目"), "{e}");
        assert!(e.contains("keep= の列「zz」が入力データにありません"), "{e}");
    }

    #[test]
    fn エラー_外周の_var_の重複() {
        let e = compile_src("STREAM d keep=(売上 売上); RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("keep= に「売上」が2回"), "{e}");
    }

    #[test]
    fn エラー_where_で入力データに無い変数() {
        // 代入で作る変数は where= では使えない（where= は PDV に入る前に評価する）
        let e = compile_src("STREAM d where=(x = 1); x = 1; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("where=: 変数「x」がありません"), "{e}");
        assert!(e.contains("そのデータセットの列だけ"), "{e}");
    }

    #[test]
    fn エラー_where_の条件が文字列() {
        let e = compile_src("STREAM d where=(id); RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("where= の条件に文字列は使えません"), "{e}");
    }

    #[test]
    fn lookup_の_where_は_var_に無い列も使える() {
        let m = master();
        assert!(compile_src("STREAM d; LOOKUP m keep=名前 where=(日時 > 0) key=id; RUN;", &[&m]).is_ok());
    }

    #[test]
    fn エラー_lookup_の_where_で_pdv_の変数() {
        // 売上 は PDV（外周の入力列）にあるが、参照データの列ではない
        let m = master();
        let e = compile_src("STREAM d; LOOKUP m keep=名前 where=(売上 > 0) key=id; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("LOOKUP m の where=: 変数「売上」がありません"), "{e}");
    }

    #[test]
    fn エラー_内側_foreach_の_where_が文字列() {
        let m = master();
        let e = compile_src("STREAM d;\n FOREACH m keep=名前 where=(名前) key=id; END;\nRUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("2行目"), "{e}");
        assert!(e.contains("FOREACH m の where= の条件に文字列は使えません"), "{e}");
    }

    #[test]
    fn エラー_lookup_の_var_の重複() {
        let m = master();
        let e = compile_src("STREAM d; LOOKUP m keep=(名前 名前) key=id; RUN;", &[&m]).unwrap_err().to_string();
        assert!(e.contains("keep= に「名前」が2回"), "{e}");
    }

    #[test]
    fn 変数とスロット() {
        let m = master();
        let p = compile_src("STREAM d; LOOKUP m keep=名前 in=a key=id; OUTPUT o; RUN;", &[&m])
            .unwrap();
        let names: Vec<&str> = p.vars.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["id", "売上", "名前", "a"]);
        assert_eq!(p.input_slots, [0, 1]);
        assert_eq!(
            p.stmts,
            [
                PStmt::Lookup { index: 0, key_slots: vec![0], var_slots: vec![2], flag_slot: Some(3), vcall: None, overwrite: None, near: None, line: 1 },
                PStmt::Output { index: 0, line: 1, end_row: false },
            ]
        );
        // OUTPUT には in= の変数を含めない
        assert_eq!(p.output_slots(), [0, 1, 2]);
    }

    #[test]
    fn 文字列の型の違い_utf8_と_utf8view_は同じ種類() {
        let m = master();
        assert!(compile_src("STREAM d; LOOKUP m keep=名前 key=id; RUN;", &[&m]).is_ok());
    }

    #[test]
    fn 既存の変数への_var_は同じスロット() {
        let m = master();
        let p = compile_src("STREAM d; LOOKUP m keep=名前 key=id; LOOKUP m keep=名前 key=id; RUN;", &[&m, &m])
            .unwrap();
        assert_eq!(p.vars.len(), 3);
    }

    #[test]
    fn エラー_in_の重複宣言() {
        let m = master();
        let e = compile_src("STREAM d; LOOKUP m keep=名前 in=a key=id; LOOKUP m keep=名前 in=a key=id; RUN;", &[&m, &m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("重複宣言"), "{e}");
    }

    #[test]
    fn エラー_in_が既存の変数と同じ名前() {
        let m = master();
        let e = compile_src("STREAM d; LOOKUP m keep=名前 in=売上 key=id; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("重複宣言"), "{e}");
    }

    #[test]
    fn エラー_var_の型が違う() {
        let m = schema(&[("id", DataType::Utf8), ("売上", DataType::Utf8)]);
        let e = compile_src("STREAM d; LOOKUP m keep=売上 key=id; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("型が違います"), "{e}");
    }

    #[test]
    fn エラー_key_の型が違う() {
        let m = schema(&[("id", DataType::Int64), ("名前", DataType::Utf8)]);
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=id; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("key= の列「id」の型が違います"), "{e}");
    }

    #[test]
    fn key_の対応づけ_列と変数の名前が違う() {
        // 参照データの列 cd と PDV の変数 id を対応づける
        let m = schema(&[("cd", DataType::Utf8), ("名前", DataType::Utf8)]);
        let p = compile_src("STREAM d; LOOKUP m keep=名前 key=(id -> cd); RUN;", &[&m]).unwrap();
        let id = p.vars.iter().position(|v| v.name == "id").unwrap();
        let PStmt::Lookup { key_slots, .. } = &p.stmts[0] else { panic!("LOOKUP のはず") };
        assert_eq!(key_slots, &[id]);
        // 参照データの列 cd は PDV に入らない
        assert!(p.vars.iter().all(|v| v.name != "cd"));
    }

    #[test]
    fn エラー_key_の対応づけ() {
        let m = schema(&[("cd", DataType::Utf8), ("n", DataType::Int64), ("名前", DataType::Utf8)]);
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=(無い -> cd); RUN;", &[&m]).unwrap_err().to_string();
        assert!(e.contains("key= の列「cd」に対応する変数「無い」が PDV にありません"), "{e}");
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=(id -> n); RUN;", &[&m]).unwrap_err().to_string();
        assert!(e.contains("key= の列「n」に対応する変数「id」の型が違います"), "{e}");
        // 左側（参照データの列）が無い
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=(id -> id); RUN;", &[&m]).unwrap_err().to_string();
        assert!(e.contains("id"), "{e}");
    }

    #[test]
    fn エラー_key_が_pdv_に無い() {
        let m = schema(&[("cd", DataType::Utf8), ("名前", DataType::Utf8)]);
        let e = compile_src("STREAM d; LOOKUP m keep=名前 key=cd; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("PDV にありません"), "{e}");
    }

    fn kinds(p: &Plan) -> Vec<(&str, Kind)> {
        p.vars.iter().map(|v| (v.name.as_str(), v.kind.clone())).collect()
    }

    #[test]
    fn 代入で新しい変数_型は右辺で決まる() {
        let p = compile_src("STREAM d; 税込 = 売上 * 1.1; 件数 ++; 区分 = '通常'; RUN;", &[]).unwrap();
        assert_eq!(
            kinds(&p)[2..],
            [("税込", Kind::Float), ("件数", Kind::Int), ("区分", Kind::Str)]
        );
        // 新しい変数も OUTPUT に含まれる
        assert_eq!(p.output_slots(), [0, 1, 2, 3, 4]);
    }

    #[test]
    fn 実数の変数に整数を代入できる() {
        let p = compile_src("STREAM d; x = 0.0; x = 売上; RUN;", &[]).unwrap();
        assert!(matches!(p.stmts[1], PStmt::Assign { to_float: true, .. }));
    }

    #[test]
    fn 後の文では前の代入で作った変数を使える() {
        assert!(compile_src("STREAM d; x = 1; y = x + 1; RUN;", &[]).is_ok());
    }

    #[test]
    fn in_の変数を式で使える() {
        let m = master();
        assert!(compile_src("STREAM d; LOOKUP m keep=名前 in=a key=id; x = a + 1; RUN;", &[&m]).is_ok());
    }

    #[test]
    fn エラー_型の合わない代入() {
        let e = compile_src("STREAM d;\n 売上 = 'x';\nRUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("2行目"), "{e}");
        assert!(e.contains("変数「売上」（整数）に文字列の値は代入できません"), "{e}");
    }

    #[test]
    fn エラー_整数の変数に実数は代入できない() {
        let e = compile_src("STREAM d; 売上 = 売上 / 2; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("実数の値は代入できません"), "{e}");
    }

    /// どの代入で整数に決まったかと、直し方まで出す
    #[test]
    fn エラー_整数の変数に実数_直し方() {
        for (src, hint) in [
            ("STREAM d; 売上 = 1.5; RUN;", "入力の列など"),
            ("STREAM d;\n x = 0;\n x = 1.5; RUN;", "2行目の 0 で整数に決まりました。小数も入れるなら、そこを 0.0"),
            ("STREAM d;\n x = 売上 * 2;\n x = 1.5; RUN;", "2行目の代入で整数に決まりました"),
            ("STREAM d;\n x = 0;\n x = 3;\n x += 0.5; RUN;", "2行目の 0 で"),
            ("STREAM d;\n RECALL keep=累計 in=あり;\n IF あり = 0 THEN 累計 = 0;\n 累計 = 累計 + 0.5; RUN;", "3行目の 0 で"),
        ] {
            let e = compile_src(src, &[]).unwrap_err().to_string();
            assert!(e.contains(hint), "{src}: {e}");
        }
        assert!(compile_src("STREAM d; x = 0.0; x = 1.5; y = 売上 * 1.0; y = 1.5; 売上 = int(1.5); RUN;", &[]).is_ok());
    }

    #[test]
    fn エラー_代入より前に使う() {
        let e = compile_src("STREAM d;\n y = x;\n x = 1;\nRUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("2行目"), "{e}");
        assert!(e.contains("変数「x」がありません"), "{e}");
    }

    #[test]
    fn 加算文で新しい変数_型は右辺で決まる() {
        let p = compile_src("STREAM d; 累計 += 売上; 平均用 += 売上 / 2; RUN;", &[]).unwrap();
        assert_eq!(kinds(&p)[2..], [("累計", Kind::Int), ("平均用", Kind::Float)]);
    }

    #[test]
    fn 加算文_実数の変数に整数を加算できる() {
        let p = compile_src("STREAM d; x = 0.5; x += 売上; RUN;", &[]).unwrap();
        assert!(matches!(p.stmts[1], PStmt::AddAssign { target_float: true, .. }));
    }

    #[test]
    fn エラー_加算文_整数の変数に実数() {
        let e = compile_src("STREAM d; 売上 += 0.5; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("整数）に実数を += で加算することはできません"), "{e}");
    }

    #[test]
    fn エラー_加算文_右辺が文字列() {
        let e = compile_src("STREAM d; x += id; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("+= の右辺に文字列は使えません"), "{e}");
    }

    #[test]
    fn エラー_文字列に加算() {
        let e = compile_src("STREAM d; id ++; RUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("++ は使えません"), "{e}");
    }

    #[test]
    fn if_の中の_lookup_と_output_も番号が付く() {
        let m = master();
        let p = compile_src(
            "STREAM d;
               OUTPUT o1;
               IF 売上 > 0 then do;
                 LOOKUP m keep=名前 in=a key=id;
                 IF a then OUTPUT o2;
               END;
               LOOKUP m keep=日時 key=id;
               OUTPUT o3;
             RUN;",
            &[&m, &m],
        )
        .unwrap();
        let PStmt::If { then, .. } = &p.stmts[1] else { panic!("IF のはず") };
        assert!(matches!(then[0], PStmt::Lookup { index: 0, .. }));
        let PStmt::If { then: inner, .. } = &then[1] else { panic!("IF のはず") };
        assert!(matches!(inner[0], PStmt::Output { index: 1, line: 5, .. }));
        assert!(matches!(p.stmts[2], PStmt::Lookup { index: 1, .. }));
        assert!(matches!(p.stmts[3], PStmt::Output { index: 2, line: 8, .. }));
    }

    #[test]
    fn 内側の_foreach_は_lookup_と共通の番号_本体より先() {
        let m = master();
        let p = compile_src(
            "STREAM d;
               FOREACH m keep=名前 in=b key=id;
                 LOOKUP m keep=日時 key=id;
               END;
               LOOKUP m keep=名前 in=a key=id;
             RUN;",
            &[&m, &m, &m],
        )
        .unwrap();
        let PStmt::ForEach { index: 0, body, flag_slot: Some(_), .. } = &p.stmts[0] else {
            panic!("内側 FOREACH（番号 0）のはず: {:?}", p.stmts[0])
        };
        assert!(matches!(body[0], PStmt::Lookup { index: 1, .. }));
        assert!(matches!(p.stmts[1], PStmt::Lookup { index: 2, .. }));
    }

    #[test]
    fn エラー_内側の_foreach_の_in_重複() {
        let m = master();
        let e = compile_src(
            "STREAM d;\n LOOKUP m keep=名前 in=b key=id;\n FOREACH m keep=名前 in=b key=id; END;\nRUN;",
            &[&m, &m],
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("3行目"), "{e}");
        assert!(e.contains("FOREACH m: in=b"), "{e}");
    }

    #[test]
    fn if_の中で作った変数は外でも使える() {
        assert!(compile_src("STREAM d; IF 売上 > 0 then x = 1; y = x; RUN;", &[]).is_ok());
    }

    #[test]
    fn エラー_if_の条件が文字列() {
        let e = compile_src("STREAM d;\n IF id then x = 1;\nRUN;", &[]).unwrap_err().to_string();
        assert!(e.contains("2行目"), "{e}");
        assert!(e.contains("IF の条件に文字列は使えません"), "{e}");
    }

    #[test]
    fn ベクトルの出自() {
        use crate::value::vector_type;
        let origin = |tag: &str| Origin { model: format!("作者/{tag}"), sha256: tag.repeat(64) };
        let vector = |name: &str, o: Option<&str>| {
            let field = Field::new(name, vector_type(3), true);
            match o {
                Some(tag) => origin(tag).apply(field),
                None => field,
            }
        };
        let table = |name: &str, o: Option<&str>| Schema::new(vec![Field::new("id", DataType::Utf8, true), vector(name, o)]);
        let run = |input: &Schema, lookups: &[&Schema], body: &str| {
            let sources: Vec<SourceSchema> = lookups.iter().map(|s| SourceSchema::Parquet(s)).collect();
            compile(&parse(&format!("STREAM d;\n{body}\nRUN;")).unwrap(), SourceSchema::Parquet(input), &sources)
        };
        let (a, b, unknown) = (table("問い", Some("a")), table("分類", Some("b")), table("分類", None));
        let same = table("分類", Some("a"));
        const NEAR: &str = "LOOKUP m key=(問い -> 分類) keep=(id -> 名前);\nOUTPUT o;";
        // 同じモデル: 注意は無い。入力の列の出自は、変数に付き、書き出す列のメタデータになる
        let p = run(&a, &[&same], NEAR).unwrap();
        assert!(p.notes.is_empty(), "{:?}", p.notes);
        let out = p.schema_of(&p.outputs[0].slots);
        assert_eq!(Origin::of_field(out.field_with_name("問い").unwrap()), Some(origin("a")));
        assert_eq!(Origin::of_field(out.field_with_name("id").unwrap()), None);
        // 違うモデル: エラー
        let e = strip_plan(&run(&a, &[&b], NEAR).unwrap_err());
        assert!(e.contains("key= の「問い」と「m.分類」は、別のモデルで作ったベクトルなので、比べても意味のある値になりません"), "{e}");
        assert!(e.contains("作者/a（sha256:aaaaaaaaaaaa…）") && e.contains("作者/b（sha256:bbbbbbbbbbbb…）"), "{e}");
        // どちらかが分からない: 動かして、統計に出す（1回だけ）
        let p = run(&a, &[&unknown], NEAR).unwrap();
        assert_eq!(p.notes.len(), 1);
        assert!(p.notes[0].0 == 2 && p.notes[0].1.contains("同じモデルで作ったベクトルか確かめられません") && p.notes[0].1.contains("出自が分かりません"), "{:?}", p.notes);
        // 名前が違っても、ハッシュが同じなら同じモデル
        let renamed = Schema::new(vec![Field::new("id", DataType::Utf8, true), Origin { model: "別の名前".into(), sha256: "a".repeat(64) }.apply(Field::new("分類", vector_type(3), true))]);
        assert!(run(&a, &[&renamed], NEAR).unwrap().notes.is_empty());
        // cosine(変数, 変数): keep= で受け取ったベクトルにも出自が付く。写した変数にも付く
        const COS: &str = "LOOKUP m key=id keep=(分類);\n写し = 問い;\n近さ = cosine(写し, 分類);\nOUTPUT o;";
        assert!(run(&a, &[&same], COS).unwrap().notes.is_empty());
        let e = strip_plan(&run(&a, &[&b], COS).unwrap_err());
        assert!(e.contains("4行目: 「写し」と「分類」は、別のモデルで作ったベクトルなので"), "{e}");
        let p = run(&a, &[&unknown], COS).unwrap();
        assert!(p.notes.len() == 1 && p.notes[0].1.starts_with("cosine: 「写し」"), "{:?}", p.notes);
        let p = run(&a, &[&same], "IF cosine(問い, 問い) > 0.5 THEN OUTPUT o;").unwrap();
        assert!(p.notes.is_empty());
        // 同じ変数に、別のモデルのベクトルは入れられない
        let e = strip_plan(&run(&a, &[&b], "LOOKUP m key=id keep=(分類 -> 問い);\nOUTPUT o;").unwrap_err());
        assert!(e.contains("keep= の変数「問い」には、別のモデルで作ったベクトルが入っています"), "{e}");
        let e = strip_plan(&run(&a, &[&b], "LOOKUP m key=id keep=(分類);\n写し = 問い;\n写し = 分類;\nOUTPUT o;").unwrap_err());
        assert!(e.contains("4行目: 変数「写し」には、別のモデルで作ったベクトルが入っています"), "{e}");
        // 出自の分からないベクトルを入れた変数は、分からない、になる
        let p = run(&a, &[&unknown], "LOOKUP m key=id keep=(分類);\n写し = 問い;\n写し = 分類;\nOUTPUT o;").unwrap();
        let out = p.schema_of(&p.outputs[0].slots);
        assert_eq!(Origin::of_field(out.field_with_name("写し").unwrap()), None);
        assert_eq!(Origin::of_field(out.field_with_name("問い").unwrap()), Some(origin("a")));
    }

    #[test]
    fn group_by_の_sum_に数の定数() {
        let ok = |body: &str| compile_src(&format!("STREAM d;\n{body}\nRUN;"), &[]);
        // 定数を入れる文が、GROUPBY の直前に付く。見えない変数は OUTPUT に出ない
        let p = ok("GROUPBY a key=id sum=(1 -> 件数 0.5 -> 半分);\nOUTPUT b;").unwrap();
        assert!(matches!(&p.stmts[0], PStmt::Assign { expr: CExpr::Const(Value::Int(1)), .. }));
        assert!(matches!(&p.stmts[1], PStmt::Assign { expr: CExpr::Const(Value::Float(_)), .. }));
        assert!(matches!(&p.stmts[2], PStmt::GroupBy { .. }));
        let names: Vec<&str> = p.groups[0].aggs.iter().map(|a| a.name.as_str()).collect();
        assert_eq!(names, ["件数", "半分"]);
        assert_eq!((p.groups[0].aggs[0].kind.clone(), p.groups[0].aggs[1].kind.clone()), (Kind::Int, Kind::Float));
        assert!(p.vars.iter().filter(|v| v.name == "1" || v.name == "0.5").all(|v| v.is_flag));
        assert!(!p.outputs.iter().any(|o| o.slots.iter().any(|&s| p.vars[s].is_flag)));
        // 列名は省けない。定数は sum= だけ
        let e = |body: &str| strip_plan(&ok(body).unwrap_err());
        assert!(e("GROUPBY a key=id sum=1;").contains("sum= の定数「1」には、-> で列名を付けます"));
        assert!(e("GROUPBY a key=id mean=(1 -> x);").contains("mean= に数の定数「1」は書けません"));
    }

    #[test]
    fn エラー_参照データに列が無い() {
        let m = master();
        let e = compile_src("STREAM d; LOOKUP m keep=住所 key=id; RUN;", &[&m])
            .unwrap_err()
            .to_string();
        assert!(e.contains("列「住所」がありません"), "{e}");
    }

    fn group_of(src: &str) -> Result<GroupSpec> {
        compile_src(src, &[]).map(|p| p.groups[0].clone())
    }

    #[test]
    fn group_by_の列名を付け替える() {
        let names = |aggs: &str| group_of(&format!("STREAM d; x = 1.5; GROUPBY o key=id {aggs}; RUN;")).map(|g| g.aggs.iter().map(|a| a.name.clone()).collect::<Vec<_>>());
        // -> を付けたものは数えないので、残りの1つは変数名のまま
        assert_eq!(names("sum=(売上 x) mean=(売上 -> 売上平均) max=(売上 -> 最高)").unwrap(), ["売上", "x", "売上平均", "最高"]);
        assert_eq!(names("sum=(売上 -> 売上) min=売上 max=x").unwrap_err().to_string().matches("min=(売上 -> 別の列名)").count(), 1);
        assert_eq!(names("sum=売上 max=売上 mean=(売上 -> 平均)").unwrap(), ["売上_sum", "売上_max", "平均"]);
        assert!(names("mean=(売上 -> ID)").unwrap_err().to_string().contains("出力の列名「ID」が重複しています"));
        let error = |aggs: &str| crate::parser::parse(&format!("STREAM d; GROUPBY o key=id {aggs}; RUN;")).unwrap_err().message;
        assert!(error("mean=(売上 <- 平均)").contains("mean= は「変数 -> 列名」の向きで書きます"));
        assert!(error("mean=(売上 = 平均)").contains("mean=( ) の中は「変数 -> 列名」と書きます"));
        assert!(error("mean=(売上 -> )").contains("出力の列名が必要です"));
    }

    #[test]
    fn group_by_の出力列の名前と型() {
        let g = group_of("STREAM d; x = 1.5; GROUPBY o key=売上 sum=(売上 x) max=(売上 id) mean=(x 売上); RUN;")
            .unwrap();
        let cols: Vec<(&str, &DataType)> = g.aggs.iter().map(|a| (a.name.as_str(), &a.data_type)).collect();
        assert_eq!(
            cols,
            [
                ("売上_sum", &DataType::Int64),
                ("x_sum", &DataType::Float64),
                ("売上_max", &DataType::Int64),
                ("id", &DataType::Utf8View),
                ("x_mean", &DataType::Float64),
                ("売上_mean", &DataType::Float64),
            ]
        );
    }

    #[test]
    fn group_by_のエラー() {
        let err = |src: &str| group_of(src).unwrap_err().to_string();
        let e = err("STREAM d; GROUPBY o key=id sum=id; RUN;");
        assert!(e.contains("数値の変数にだけ"), "{e}");
        let e = err("STREAM d; GROUPBY o key=id sum=後; x = 1; RUN;");
        assert!(e.contains("「後」がありません"), "{e}");
        let e = err("STREAM d; GROUPBY o key=id max=id; RUN;");
        assert!(e.contains("列名「id」が重複"), "{e}");
        let e = err("STREAM d; GROUPBY o key=(id id); RUN;");
        assert!(e.contains("key= に「id」が2回"), "{e}");
        let e = err("STREAM d; GROUPBY o key=id sum=(売上 売上); RUN;");
        assert!(e.contains("sum= に「売上」が2回"), "{e}");
        assert!(e.contains("行目"), "{e}");
    }
}
