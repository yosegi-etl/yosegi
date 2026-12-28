//! 式のコンパイル（型の決定・変数名 → スロット）と計算（spec §3.2「PDV の詳細」）。
//!
//! 型のルール:
//! - 整数 (+ - *) 整数 → 整数、整数と実数が混ざると実数、/ は常に実数
//! - 四則演算・単項マイナスは整数・実数のみ（文字列などはコンパイル時にエラー）
//! - 日付は 日付 ± 整数 → 日付、日付 - 日付 → 整数（日数）だけ（リファレンス 9章）
//! - 日時は 日時 ± 数値（秒） → 日時、日時 - 日時 → 実数（秒）だけ（spec §3.9）
//!
//! 計算のルール（NULL は SQL 方式。spec §3.2）:
//! - NULL を含む演算・比較の結果は NULL（比較なら「不明」）
//! - and / or / not は SQL の3値論理（NULL は不明）。x is null は真か偽
//! - 0 で割った結果は NULL（SAS から引き継いだ便利なルール）
//! - 整数のオーバーフローはエラー

use std::cell::RefCell;
use std::cmp::Ordering;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use datafusion::error::{DataFusionError, Result};

use crate::parser::{BinOp, Expr};
use crate::date;
use crate::pandora::show_value;
use crate::value::{compare_non_null, Kind, SmallStr, StrBuilder, Value};
use std::fmt::Write as _;

/// コンパイル済みの式（変数はスロット番号で参照する）
#[derive(Debug, Clone, PartialEq)]
pub enum CExpr {
    Const(Value),
    Slot(usize),
    Neg(Box<CExpr>),
    Not(Box<CExpr>),
    Binary(BinOp, Box<CExpr>, Box<CExpr>),
    /// 関数の呼び出し（リファレンス 9章）
    Call(Func, Vec<CExpr>),
    /// text(値, 書式)。書式はコンパイル時に読み取っておく（定数）
    Text(Box<CExpr>, std::sync::Arc<crate::text_format::Format>),
    /// x is null（true なら x is not null）
    IsNull(Box<CExpr>, bool),
    /// x in (値, …)（true なら x not in (値, …)）。値は NULL でない定数
    In(Box<CExpr>, InValues, bool),
}

/// in ( ) の値の並び。多いときは小さい順に並べておき、二分探索で引く（1 行ごとに全部と比べない）
#[derive(Debug, Clone, PartialEq)]
pub struct InValues {
    values: Vec<Value>,
    sorted: bool,
    /// 値の多いバインド変数（ハッシュテーブル）
    tables: Vec<crate::bind_set::BindTable>,
}

impl InValues {
    /// これより多ければ、並べておく
    const LINEAR: usize = 8;

    fn new(mut values: Vec<Value>, tables: Vec<crate::bind_set::BindTable>) -> Self {
        // 整数と実数が混ざっているときは、並べない（大きな整数を実数にそろえると、順番が 1 つに決まらないため）
        let same = values.windows(2).all(|w| std::mem::discriminant(&w[0]) == std::mem::discriminant(&w[1]));
        let sorted = values.len() > Self::LINEAR && same && values.iter().all(|v| compare_non_null(v, v).is_some());
        if sorted {
            values.sort_by(|a, b| compare_non_null(a, b).unwrap_or(Ordering::Equal));
        }
        Self { values, sorted, tables }
    }

    fn contains(&self, x: &Value) -> Result<bool> {
        if !self.tables.is_empty() {
            // 非数（NaN）は、定数と比べるときと同じく、エラーにする
            if compare_non_null(x, x).is_none() {
                return Err(DataFusionError::Execution(format!("値を比較できません: {x:?}")));
            }
            if self.tables.iter().any(|t| t.contains(x)) {
                return Ok(true);
            }
        }
        let compare = |v: &Value| compare_non_null(x, v).ok_or_else(|| DataFusionError::Execution(format!("値を比較できません: {x:?} と {v:?}")));
        if !self.sorted {
            for v in &self.values {
                if compare(v)? == Ordering::Equal {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let (mut from, mut to) = (0, self.values.len());
        while from < to {
            let mid = (from + to) / 2;
            match compare(&self.values[mid])? {
                Ordering::Equal => return Ok(true),
                Ordering::Less => to = mid,
                Ordering::Greater => from = mid + 1,
            }
        }
        Ok(false)
    }
}

impl CExpr {
    /// 式に出てくる変数の番号を集める
    pub fn slots(&self, out: &mut Vec<usize>) {
        match self {
            CExpr::Const(_) => {}
            CExpr::Slot(s) => out.push(*s),
            CExpr::Neg(e) | CExpr::Not(e) | CExpr::IsNull(e, _) | CExpr::In(e, _, _) | CExpr::Text(e, _) => e.slots(out),
            CExpr::Binary(_, l, r) => {
                l.slots(out);
                r.slots(out);
            }
            CExpr::Call(_, args) => args.iter().for_each(|a| a.slots(out)),
        }
    }

    /// 変数の番号を付け直す
    pub fn renumber(&mut self, f: &impl Fn(usize) -> usize) {
        match self {
            CExpr::Const(_) => {}
            CExpr::Slot(s) => *s = f(*s),
            CExpr::Neg(e) | CExpr::Not(e) | CExpr::IsNull(e, _) | CExpr::In(e, _, _) | CExpr::Text(e, _) => e.renumber(f),
            CExpr::Binary(_, l, r) => {
                l.renumber(f);
                r.renumber(f);
            }
            CExpr::Call(_, args) => args.iter_mut().for_each(|a| a.renumber(f)),
        }
    }
}

/// 組み込みの関数（リファレンス 9章）
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Func {
    Coalesce,
    Abs,
    Round,
    Int,
    Mod,
    Length,
    Upcase,
    Lowcase,
    Strip,
    Substr,
    Index,
    Replace,
    Split,
    /// capture(文字列, 正規表現, 何番目): 正規表現に合った所の、何番目かの ( ) の中身
    Capture,
    /// match(文字列, 正規表現): 正規表現に合う所があるか
    Match,
    Zfill,
    Str,
    Num,
    Date,
    Year,
    Month,
    Day,
    Weekday,
    Qtr,
    Week,
    Ymd,
    Hour,
    Minute,
    Second,
    Datepart,
    Dhms,
    Datetime,
    /// add_months(日付, n): n か月後の同じ日（無い日はその月の末日）
    AddMonths,
    /// add_dates(日付, n): n 日後
    AddDates,
    /// intck(単位, 開始, 終了, 数え方)。単位と数え方はコンパイル時に決める（定数）。true なら満で数える
    Intck(date::Unit, bool),
    /// cosine(ベクトル, ベクトル): コサイン類似度（向きの近さ。1 に近いほど似ている）
    Cosine,
    /// 整数を実数にする（利用者は書けない。coalesce で整数と実数が混ざったときに型をそろえる）
    ToFloat,
}

/// コサイン類似度（内積 ÷ 長さの積）。どちらかの長さが 0 なら None。
/// 8個ずつ別々に足す（足す順番を決めておくと、コンパイラが一度に8個ずつ計算する命令にできる）
pub(crate) fn cosine(a: &[f32], b: &[f32]) -> Option<f64> {
    let (mut dot, mut aa, mut bb) = ([0f32; 8], [0f32; 8], [0f32; 8]);
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            dot[i] += x[i] * y[i];
            aa[i] += x[i] * x[i];
            bb[i] += y[i] * y[i];
        }
    }
    let sum = |v: [f32; 8]| v.iter().map(|x| *x as f64).sum::<f64>();
    let (mut dot, mut aa, mut bb) = (sum(dot), sum(aa), sum(bb));
    for (x, y) in ra.iter().zip(rb) {
        dot += (*x * *y) as f64;
        aa += (*x * *x) as f64;
        bb += (*y * *y) as f64;
    }
    let norm = (aa * bb).sqrt();
    (norm > 0.0 && norm.is_finite()).then(|| (dot / norm).clamp(-1.0, 1.0))
}

/// ベクトルの長さの2乗。足す順番は cosine と同じ（別々に計算しても、cosine と同じ値になる）
pub(crate) fn sq_norm(a: &[f32]) -> f64 {
    let mut aa = [0f32; 8];
    let ca = a.chunks_exact(8);
    let ra = ca.remainder();
    for x in ca {
        for i in 0..8 {
            aa[i] += x[i] * x[i];
        }
    }
    aa.iter().map(|x| *x as f64).sum::<f64>() + ra.iter().map(|x| (*x * *x) as f64).sum::<f64>()
}

/// 内積。足す順番は cosine と同じ
pub(crate) fn dot(a: &[f32], b: &[f32]) -> f64 {
    let mut d = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            d[i] += x[i] * y[i];
        }
    }
    d.iter().map(|x| *x as f64).sum::<f64>() + ra.iter().zip(rb).map(|(x, y)| (*x * *y) as f64).sum::<f64>()
}

/// 使える関数の名前（エラーの案内用。リファレンス 9章の表の順）
pub(crate) const FUNC_NAMES: &str = "coalesce, abs, round, int, mod, length, upcase, lowcase, strip, substr, index, replace, split, capture, match, zfill, text, str, num, date, year, month, day, weekday, qtr, week, ymd, hour, minute, second, datepart, dhms, datetime, add_months, add_dates, intck, today, cosine";

impl Func {
    /// 関数名（小文字）から関数を探す
    fn find(name: &str) -> Option<Func> {
        Some(match name {
            "coalesce" => Func::Coalesce,
            "abs" => Func::Abs,
            "round" => Func::Round,
            "int" => Func::Int,
            "mod" => Func::Mod,
            "cosine" => Func::Cosine,
            "length" => Func::Length,
            "upcase" => Func::Upcase,
            "lowcase" => Func::Lowcase,
            "strip" => Func::Strip,
            "substr" => Func::Substr,
            "index" => Func::Index,
            "replace" => Func::Replace,
            "split" => Func::Split,
            "capture" => Func::Capture,
            "match" => Func::Match,
            "zfill" => Func::Zfill,
            "str" => Func::Str,
            "num" => Func::Num,
            "date" => Func::Date,
            "year" => Func::Year,
            "month" => Func::Month,
            "day" => Func::Day,
            "weekday" => Func::Weekday,
            "qtr" => Func::Qtr,
            "week" => Func::Week,
            "ymd" => Func::Ymd,
            "hour" => Func::Hour,
            "minute" => Func::Minute,
            "second" => Func::Second,
            "add_months" => Func::AddMonths,
            "add_dates" => Func::AddDates,
            "datepart" => Func::Datepart,
            "dhms" => Func::Dhms,
            "datetime" => Func::Datetime,
            _ => return None,
        })
    }

    /// 引数の数の範囲（最小, 最大）。最大が None なら上限なし
    fn arity(self) -> (usize, Option<usize>) {
        match self {
            Func::Coalesce => (2, None),
            Func::Round => (1, Some(2)),
            Func::Substr => (2, Some(3)),
            Func::Mod | Func::Index | Func::Zfill | Func::Cosine | Func::Match | Func::AddMonths | Func::AddDates => (2, Some(2)),
            Func::Ymd | Func::Replace | Func::Split | Func::Capture => (3, Some(3)),
            Func::Dhms => (4, Some(4)),
            Func::Intck(..) => (0, None), // compile_date_func で確かめる
            _ => (1, Some(1)),
        }
    }

    /// 使い方の表示（エラー用）
    fn usage(self) -> &'static str {
        match self {
            Func::Coalesce => "coalesce(値, 値, ...)",
            Func::Abs => "abs(数値)",
            Func::Round => "round(数値) / round(数値, 単位)",
            Func::Int => "int(数値) / int(文字列)",
            Func::Mod => "mod(数値, 割る数)",
            Func::Cosine => "cosine(ベクトル, ベクトル)",
            Func::Length => "length(文字列)",
            Func::Upcase => "upcase(文字列)",
            Func::Lowcase => "lowcase(文字列)",
            Func::Strip => "strip(文字列)",
            Func::Substr => "substr(文字列, 開始, 長さ) / substr(文字列, 開始)",
            Func::Index => "index(文字列, 探す文字列)",
            Func::Replace => "replace(文字列, 元, 新)",
            Func::Split => "split(文字列, 区切り, 何番目)",
            Func::Capture => "capture(文字列, 正規表現, 何番目)",
            Func::Match => "match(文字列, 正規表現)",
            Func::Zfill => "zfill(整数・文字列, 桁数)",
            Func::Str => "str(数値・日付・日時)",
            Func::Num => "num(文字列)",
            Func::Date => "date(文字列)",
            Func::Year => "year(日付・日時)",
            Func::Month => "month(日付・日時)",
            Func::Day => "day(日付・日時)",
            Func::Weekday => "weekday(日付・日時)",
            Func::Qtr => "qtr(日付・日時)",
            Func::Week => "week(日付・日時)",
            Func::Ymd => "ymd(年, 月, 日)",
            Func::Hour => "hour(日時)",
            Func::Minute => "minute(日時)",
            Func::Second => "second(日時)",
            Func::Datepart => "datepart(日時)",
            Func::Dhms => "dhms(日付, 時, 分, 秒)",
            Func::Datetime => "datetime(文字列)",
            Func::AddMonths => "add_months(日付, 月数)",
            Func::AddDates => "add_dates(日付, 日数)",
            Func::Intck(..) => "intck(単位, 開始, 終了, 数え方)",
            Func::ToFloat => "",
        }
    }

    /// 引数の型から結果の型を決める。合わなければ Err((何番目の引数か（0 から）, 必要な型))
    fn result_kind(self, kinds: &[Kind]) -> std::result::Result<Kind, (usize, &'static str)> {
        let need = |i: usize, ok: bool, what: &'static str| if ok { Ok(()) } else { Err((i, what)) };
        let all = |want: &Kind, what: &'static str| {
            kinds.iter().enumerate().try_for_each(|(i, k)| need(i, k == want, what))
        };
        let numeric = if kinds.contains(&Kind::Float) { Kind::Float } else { Kind::Int };
        match self {
            Func::Coalesce => {
                if !kinds.iter().all(is_numeric) {
                    for (i, k) in kinds.iter().enumerate().skip(1) {
                        need(i, *k == kinds[0], "最初の引数と同じ型")?;
                    }
                    return Ok(kinds[0].clone());
                }
                Ok(numeric)
            }
            Func::Abs => {
                need(0, is_numeric(&kinds[0]), "数値")?;
                Ok(kinds[0].clone())
            }
            Func::Cosine => {
                need(0, matches!(kinds[0], Kind::Vector(_)), "ベクトル")?;
                need(1, matches!(kinds[1], Kind::Vector(_)), "ベクトル")?;
                need(1, kinds[1] == kinds[0], "1つ目と同じ長さのベクトル")?;
                Ok(Kind::Float)
            }
            Func::Round | Func::Mod => {
                kinds.iter().enumerate().try_for_each(|(i, k)| need(i, is_numeric(k), "数値"))?;
                Ok(numeric)
            }
            Func::Int => {
                need(0, is_numeric(&kinds[0]) || kinds[0] == Kind::Str, "数値か文字列")?;
                Ok(Kind::Int)
            }
            Func::Length => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Int)
            }
            Func::Upcase | Func::Lowcase | Func::Strip | Func::Replace => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Str)
            }
            Func::Split | Func::Capture => {
                need(0, kinds[0] == Kind::Str, "文字列")?;
                need(1, kinds[1] == Kind::Str, "文字列")?;
                need(2, kinds[2] == Kind::Int, "整数")?;
                Ok(Kind::Str)
            }
            Func::Match => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Bool)
            }
            Func::Substr => {
                need(0, kinds[0] == Kind::Str, "文字列")?;
                kinds.iter().enumerate().skip(1).try_for_each(|(i, k)| need(i, *k == Kind::Int, "整数"))?;
                Ok(Kind::Str)
            }
            Func::Zfill => {
                need(0, matches!(kinds[0], Kind::Int | Kind::Str), "整数・文字列")?;
                need(1, kinds[1] == Kind::Int, "整数")?;
                Ok(Kind::Str)
            }
            Func::Index => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Int)
            }
            Func::Str => {
                need(0, is_numeric(&kinds[0]) || matches!(kinds[0], Kind::Date | Kind::Timestamp | Kind::Str), "数値・日付・日時・文字列")?;
                Ok(Kind::Str)
            }
            Func::Num => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Float)
            }
            Func::Date => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Date)
            }
            Func::Year | Func::Month | Func::Day | Func::Weekday | Func::Qtr | Func::Week => {
                need(0, matches!(kinds[0], Kind::Date | Kind::Timestamp), "日付か日時")?;
                Ok(Kind::Int)
            }
            Func::Hour | Func::Minute | Func::Second => {
                all(&Kind::Timestamp, "日時")?;
                Ok(Kind::Int)
            }
            Func::Datepart => {
                all(&Kind::Timestamp, "日時")?;
                Ok(Kind::Date)
            }
            Func::Dhms => {
                need(0, kinds[0] == Kind::Date, "日付")?;
                need(1, kinds[1] == Kind::Int, "整数")?;
                need(2, kinds[2] == Kind::Int, "整数")?;
                need(3, is_numeric(&kinds[3]), "数値")?;
                Ok(Kind::Timestamp)
            }
            Func::Datetime => {
                all(&Kind::Str, "文字列")?;
                Ok(Kind::Timestamp)
            }
            Func::Ymd => {
                all(&Kind::Int, "整数")?;
                Ok(Kind::Date)
            }
            Func::ToFloat => Ok(Kind::Float),
            Func::AddMonths | Func::AddDates => {
                need(0, kinds[0] == Kind::Date, "日付")?;
                need(1, kinds[1] == Kind::Int, "整数")?;
                Ok(Kind::Date)
            }
            Func::Intck(..) => Ok(Kind::Int),
        }
    }

    /// 計算する。引数に NULL があれば NULL（呼び出し側で確認済み。coalesce は呼び出し側で計算する）
    fn eval(self, args: &[&Value]) -> Result<Value> {
        let int = |v: &Value| match v {
            Value::Int(i) => *i,
            other => unreachable!("コンパイル時に整数であることを確認済み: {other:?}"),
        };
        fn text(v: &Value) -> &str {
            match v {
                Value::Str(s) => s.as_str(),
                other => unreachable!("コンパイル時に文字列であることを確認済み: {other:?}"),
            }
        }
        // 大文字・小文字にした文字列。英数字（ASCII）だけなら、その場で変える（短ければメモリを確保しない）
        fn change_case(s: &str, upper: bool) -> Value {
            if !s.is_ascii() {
                return Value::Str(SmallStr::from(if upper { s.to_uppercase() } else { s.to_lowercase() }.as_str()));
            }
            let mut b = StrBuilder::new();
            for c in s.bytes() {
                b.push(char::from(if upper { c.to_ascii_uppercase() } else { c.to_ascii_lowercase() }));
            }
            Value::Str(b.finish())
        }
        let string = |s: &str| Value::Str(SmallStr::from(s));
        // 日付か日時の引数の日付（1970-01-01 からの日数）
        let day_of = || match &args[0] {
            Value::Date(d) => *d,
            Value::Timestamp(t) => date::datetime_date(*t).expect("日時の日付は日付の範囲に入る"),
            other => unreachable!("コンパイル時に日付か日時であることを確認済み: {other:?}"),
        };
        let ymd = || date::to_ymd(day_of());
        let hms = || match &args[0] {
            Value::Timestamp(t) => date::datetime_hms(*t),
            other => unreachable!("コンパイル時に日時であることを確認済み: {other:?}"),
        };
        let shown = || {
            let list: Vec<String> = args.iter().map(|v| show_value(v)).collect();
            format!("{}({})", self.name(), list.join(", "))
        };
        Ok(match self {
            Func::Coalesce => unreachable!("coalesce は呼び出し側で計算する"),
            Func::ToFloat => match &args[0] {
                Value::Int(i) => Value::Float(*i as f64),
                other => (*other).clone(),
            },
            Func::Abs => match &args[0] {
                Value::Int(i) => Value::Int(i.checked_abs().ok_or_else(|| {
                    DataFusionError::Execution("整数の計算（abs）で桁あふれが起きました".into())
                })?),
                other => Value::Float(as_f64(other).abs()),
            },
            Func::Round => {
                let unit = args.get(1).map_or(Value::Int(1), |v| (*v).clone());
                match (&args[0], &unit) {
                    (Value::Int(x), Value::Int(u)) if *u > 0 => {
                        let (q, r) = (x / u, x % u);
                        let q = if r.unsigned_abs() * 2 >= *u as u64 { q + x.signum() } else { q };
                        Value::Int(q.checked_mul(*u).ok_or_else(|| {
                            DataFusionError::Execution("整数の計算（round）で桁あふれが起きました".into())
                        })?)
                    }
                    (x, u) if as_f64(u) > 0.0 => Value::Float(round_to(as_f64(x), as_f64(u))),
                    _ => {
                        note(Note::BadArg, shown);
                        Value::Null
                    }
                }
            }
            Func::Int => match &args[0] {
                Value::Int(i) => Value::Int(*i),
                Value::Float(f) => float_to_int(*f, shown),
                v => match parse_number(text(v)) {
                    Some(Value::Float(f)) => float_to_int(f, shown),
                    Some(n) => n,
                    None => {
                        note(Note::BadConvert, shown);
                        Value::Null
                    }
                },
            },
            // どちらかが NULL か、長さが 0（全部の数値が 0）のベクトルなら NULL
            Func::Cosine => match (&args[0], &args[1]) {
                (Value::Vector(a), Value::Vector(b)) => cosine(a, b).map_or(Value::Null, Value::Float),
                _ => Value::Null,
            },
            Func::Mod => match (&args[0], &args[1]) {
                (Value::Int(_), Value::Int(0)) => {
                    note(Note::DivZero, shown);
                    Value::Null
                }
                // 結果の符号は割られる数と同じ（SAS の mod と同じ）
                (Value::Int(a), Value::Int(b)) => Value::Int(a.checked_rem(*b).unwrap_or(0)),
                (a, b) if as_f64(b) == 0.0 => {
                    let _ = a;
                    note(Note::DivZero, shown);
                    Value::Null
                }
                (a, b) => Value::Float(as_f64(a) % as_f64(b)),
            },
            Func::Length => Value::Int(text(args[0]).chars().count() as i64),
            Func::Upcase => change_case(text(args[0]), true),
            Func::Lowcase => change_case(text(args[0]), false),
            // 全角の空白も除く
            Func::Strip => string(text(args[0]).trim()),
            Func::Split => {
                // 区切りで分けた n 番目（1 から）。区切りが空・n が 1 より小さいときは範囲外。n 番目が無ければ NULL
                let (s, sep, n) = (text(args[0]), text(args[1]), int(args[2]));
                if sep.is_empty() || n < 1 {
                    note(Note::BadArg, shown);
                    Value::Null
                } else {
                    s.split(sep).nth((n - 1) as usize).map_or(Value::Null, string)
                }
            }
            // 正規表現は、同じ書き方なら 1 回だけ組み立てて使い回す（regex_of）。
            // 書き方の誤り（変数で渡したとき。定数ならコンパイル時にエラー）と、無い番号の ( ) は範囲外
            Func::Capture => match (regex_of(text(args[1])), int(args[2])) {
                (Some(re), n) if n >= 0 && (n as usize) < re.captures_len() => {
                    re.captures(text(args[0])).and_then(|c| c.get(n as usize)).map_or(Value::Null, |m| string(m.as_str()))
                }
                _ => {
                    note(Note::BadArg, shown);
                    Value::Null
                }
            },
            Func::Match => match regex_of(text(args[1])) {
                Some(re) => Value::Bool(re.is_match(text(args[0]))),
                None => {
                    note(Note::BadArg, shown);
                    Value::Null
                }
            },
            Func::Substr => {
                let s = text(args[0]);
                let start = int(args[1]);
                let len = args.get(2).map(|v| int(v));
                if start < 1 || len.is_some_and(|n| n < 0) {
                    note(Note::BadArg, shown);
                    Value::Null
                } else {
                    // 文字の位置をバイトの位置にして、元の文字列から切り出す（範囲を超えた分は無視する）
                    let byte_at = |chars: usize| s.char_indices().nth(chars).map_or(s.len(), |(i, _)| i);
                    let from = byte_at((start - 1) as usize);
                    let rest = &s[from..];
                    match len {
                        Some(n) => string(&rest[..rest.char_indices().nth(n as usize).map_or(rest.len(), |(i, _)| i)]),
                        None => string(rest),
                    }
                }
            }
            Func::Zfill => {
                let number;
                let s = match args[0] {
                    Value::Int(n) => {
                        number = n.to_string();
                        number.as_str()
                    }
                    v => text(v),
                };
                let width = int(args[1]);
                if !(0..=1000).contains(&width) {
                    note(Note::BadArg, shown); // 桁数の間違いで、巨大な文字列を作らないように
                    Value::Null
                } else {
                    // 符号は先頭に残す（-7 → -07）
                    let (sign, digits) = match s.strip_prefix(['-', '+']) {
                        Some(rest) => (&s[..1], rest),
                        None => ("", s),
                    };
                    let zeros = "0".repeat((width as usize).saturating_sub(s.chars().count()));
                    string(&format!("{sign}{zeros}{digits}"))
                }
            }
            Func::Index => {
                let (s, t) = (text(args[0]), text(args[1]));
                match s.find(t) {
                    Some(pos) if !t.is_empty() => Value::Int(s[..pos].chars().count() as i64 + 1),
                    _ => Value::Int(0),
                }
            }
            Func::Replace => {
                let (s, from, to) = (text(args[0]), text(args[1]), text(args[2]));
                if from.is_empty() { string(s) } else { string(&s.replace(from, to)) }
            }
            Func::Str => match &args[0] {
                Value::Int(i) => {
                    let mut b = StrBuilder::new();
                    let _ = write!(b, "{i}");
                    Value::Str(b.finish())
                }
                Value::Float(f) => {
                    let mut b = StrBuilder::new();
                    let _ = write!(b, "{f}");
                    Value::Str(b.finish())
                }
                Value::Date(d) => string(&date::format_ymd(*d)),
                Value::Timestamp(t) => string(&date::format_datetime(*t)),
                other => (*other).clone(),
            },
            Func::Num => match parse_number(text(args[0])) {
                Some(n) => Value::Float(as_f64(&n)),
                None => {
                    note(Note::BadConvert, shown);
                    Value::Null
                }
            },
            Func::Date => match parse_date(text(args[0])) {
                Some(d) => Value::Date(d),
                None => {
                    note(Note::BadConvert, shown);
                    Value::Null
                }
            },
            Func::Year => Value::Int(ymd().0),
            Func::Month => Value::Int(ymd().1),
            Func::Day => Value::Int(ymd().2),
            Func::Qtr => Value::Int((ymd().1 - 1) / 3 + 1),
            Func::Weekday => Value::Int(date::weekday(day_of())),
            Func::Week => Value::Int(date::iso_week(day_of())),
            Func::Hour => Value::Int(hms().0),
            Func::Minute => Value::Int(hms().1),
            Func::Second => Value::Int(hms().2),
            Func::Datepart => Value::Date(day_of()),
            // 範囲を超えた時・分・秒は繰り上がる（SAS の dhms と同じ）
            Func::Dhms => {
                let Value::Date(d) = &args[0] else { unreachable!("コンパイル時に日付であることを確認済み") };
                let (h, m) = (int(args[1]), int(args[2]));
                let seconds = (h as f64) * 3600.0 + (m as f64) * 60.0 + as_f64(args[3]);
                datetime_plus(*d as i64 * date::MICROS_PER_DAY, seconds, shown)
            }
            Func::Datetime => match date::parse_datetime(&normalize_digits(text(args[0]))) {
                Some(t) => Value::Timestamp(t),
                None => {
                    note(Note::BadConvert, shown);
                    Value::Null
                }
            },
            Func::AddMonths | Func::AddDates => {
                let (Value::Date(d), n) = (&args[0], int(args[1])) else { unreachable!("コンパイル時に日付であることを確認済み") };
                match if self == Func::AddMonths { date::add_months(*d, n) } else { date::add_dates(*d, n) } {
                    Some(days) => {
                        if self == Func::AddMonths && date::to_ymd(days).2 != date::to_ymd(*d).2 {
                            note(Note::MonthEnd, || format!("add_months({}, {n}) = {}", date::format_ymd(*d), date::format_ymd(days)));
                        }
                        Value::Date(days)
                    }
                    None => {
                        note(Note::DateRange, || format!("{}({}, {n})", self.name(), date::format_ymd(*d)));
                        Value::Null
                    }
                }
            }
            Func::Intck(unit, continuous) => match (&args[0], &args[1]) {
                (Value::Date(a), Value::Date(b)) => Value::Int(date::intck(unit, *a, *b, continuous)),
                _ => unreachable!("コンパイル時に日付であることを確認済み"),
            },
            // 存在しない日付は NULL にして、パンドラの箱に入れる（リファレンス 9章）
            Func::Ymd => {
                let (y, m, d) = (int(args[0]), int(args[1]), int(args[2]));
                match date::from_ymd(y, m, d) {
                    Some(days) => Value::Date(days),
                    None => {
                        note(Note::BadDate, || format!("ymd({y}, {m}, {d})"));
                        Value::Null
                    }
                }
            }
        })
    }

    /// 関数名（箱の例の表示用）
    fn name(self) -> &'static str {
        let usage = self.usage();
        &usage[..usage.find('(').unwrap_or(usage.len())]
    }
}

/// 組み立てた正規表現を覚えておく数（これを超えたら、いったん空にする。変数で渡す書き方が増え続けても、メモリを使い切らない）
const REGEX_CACHE: usize = 256;

thread_local! {
    /// 組み立てた正規表現（スレッドごと。書き方 → 正規表現。誤りのある書き方は None で覚える）
    static REGEXES: std::cell::RefCell<std::collections::HashMap<String, Option<std::rc::Rc<regex::Regex>>>> = Default::default();
}

/// 正規表現 pattern を組み立てたもの。同じ書き方は、スレッドごとに 1 回だけ組み立てる（行ごとには組み立てない）。書き方に誤りがあれば None
fn regex_of(pattern: &str) -> Option<std::rc::Rc<regex::Regex>> {
    REGEXES.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(found) = cache.get(pattern) {
            return found.clone();
        }
        if cache.len() >= REGEX_CACHE {
            cache.clear();
        }
        let made = regex::Regex::new(pattern).ok().map(std::rc::Rc::new);
        cache.insert(pattern.to_string(), made.clone());
        made
    })
}

/// capture・match の正規表現が定数なら、コンパイル時に確かめる（書き方の誤り・無い番号の ( )）
fn check_regex(func: Func, args: &[CExpr]) -> Result<()> {
    let Some(CExpr::Const(Value::Str(pattern))) = args.get(1) else { return Ok(()) };
    let pattern: &str = pattern;
    let re = regex::Regex::new(pattern).map_err(|e| {
        let why = e.to_string();
        plan_err(format!("関数 {} の正規表現「{pattern}」の書き方に誤りがあります: {}", func.name(), why.lines().last().unwrap_or(&why).trim()))
    })?;
    if let (Func::Capture, Some(CExpr::Const(Value::Int(n)))) = (func, args.get(2)) {
        if *n < 0 || *n as usize >= re.captures_len() {
            return Err(plan_err(format!(
                "関数 capture の 3 番目の引数（何番目の ( ) か）が {n} ですが、正規表現「{pattern}」の ( ) は {} 個です（0 は、合った所の全体）",
                re.captures_len() - 1
            )));
        }
    }
    Ok(())
}

/// x を unit の倍数に丸める（0.5 は 0 から遠い方へ。SAS の round と同じ）
fn round_to(x: f64, unit: f64) -> f64 {
    let q = x / unit;
    let f = q.floor();
    // ちょうど 0.5 の付近は、2進数の誤差（2.675 / 0.01 = 267.4999…）を吸収して 0 から遠い方へ
    let n = if ((q - f) - 0.5).abs() <= 1e-12 * q.abs().max(1.0) {
        if q >= 0.0 { f + 1.0 } else { f }
    } else {
        q.round()
    };
    // 単位が 10 のべき（0.01 など）なら割り算で戻し、0.30000000000000004 のような誤差を避ける
    let k = (-unit.log10()).round();
    let r = if k > 0.0 && k < 300.0 && (unit * 10f64.powf(k) - 1.0).abs() < 1e-9 {
        n / 10f64.powf(k)
    } else {
        n * unit
    };
    r + 0.0 // -0.0 を 0.0 にする
}

/// 実数の小数を切り捨てて整数にする。整数に入らなければ NULL
fn float_to_int(f: f64, example: impl FnOnce() -> String) -> Value {
    let t = f.trunc();
    if t.is_finite() && (i64::MIN as f64..-(i64::MIN as f64)).contains(&t) {
        Value::Int(t as i64)
    } else {
        note(Note::IntRange, example);
        Value::Null
    }
}

/// 全角の数字・記号を半角にし、前後の空白を除く（num / int / date で文字列を読むとき）
fn normalize_digits(s: &str) -> String {
    s.trim()
        .chars()
        .map(|c| match c {
            '０'..='９' => char::from_u32(c as u32 - '０' as u32 + '0' as u32).unwrap(),
            '－' => '-',
            '＋' => '+',
            '．' => '.',
            '／' => '/',
            _ => c,
        })
        .collect()
}

/// 文字列を数値として読む（整数なら Int、小数・指数なら Float）。読めなければ None
fn parse_number(s: &str) -> Option<Value> {
    let s = normalize_digits(s);
    if s.is_empty() || !s.chars().all(|c| c.is_ascii_digit() || matches!(c, '+' | '-' | '.' | 'e' | 'E')) {
        return None;
    }
    if let Ok(i) = s.parse::<i64>() {
        return Some(Value::Int(i));
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite()).map(Value::Float)
}

/// 文字列を日付として読む（2026-01-31 / 2026/01/31 / 20260131）。読めなければ None
fn parse_date(s: &str) -> Option<i32> {
    let s = normalize_digits(s);
    let parts: Vec<&str> = if s.len() == 8 && s.chars().all(|c| c.is_ascii_digit()) {
        vec![&s[..4], &s[4..6], &s[6..]]
    } else {
        s.split(['-', '/']).collect()
    };
    let [y, m, d] = parts.as_slice() else { return None };
    let num = |p: &str| (!p.is_empty() && p.chars().all(|c| c.is_ascii_digit())).then(|| p.parse::<i64>().ok()).flatten();
    date::from_ymd(num(y)?, num(m)?, num(d)?)
}

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

fn op_label(op: BinOp) -> &'static str {
    match op {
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

fn is_numeric(k: &Kind) -> bool {
    matches!(k, Kind::Int | Kind::Float)
}

fn is_comparison(op: BinOp) -> bool {
    matches!(op, BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge)
}

/// 条件（IF・and・or・not）として使える型か: 真偽値か数値
pub fn is_condition(k: &Kind) -> bool {
    matches!(k, Kind::Bool) || is_numeric(k)
}

/// 3値論理での値: 真 / 偽 / 不明（None）。数値は 0 が偽、それ以外が真
fn tri(v: &Value) -> Option<bool> {
    match v {
        Value::Null => None,
        other => Some(truthy(other)),
    }
}

/// 条件としての真偽（SAS と同じく、数値は 0 と NULL 以外が真。NULL は偽）
pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Int(i) => *i != 0,
        Value::Float(f) => *f != 0.0,
        _ => false,
    }
}

/// intck / today をコンパイルする（リファレンス 9章）。
/// 単位・数え方は文字列の定数で書き、ここで決める（打ち間違いを実行前にエラーにするため）。
/// today() はスクリプトでは実行の前に日付の定数に置き換えてあるので、ここに来るのは仮想データセットの定義の中
fn compile_date_func(name: &str, args: &[Expr], lookup: &dyn Fn(&str) -> Option<(usize, Kind)>) -> Result<(CExpr, Kind)> {
    if name == "today" {
        return Err(plan_err(if args.is_empty() {
            "today() は仮想データセットの定義の中では使えません（同じ引数なら必ず同じ行を返すため。今日の日付は呼び出し側から key= で渡します）".into()
        } else {
            "today() には引数を書きません".into()
        }));
    }
    let usage = "intck(単位, 開始, 終了) / intck(単位, 開始, 終了, 数え方)";
    if args.len() != 3 && args.len() != 4 {
        return Err(plan_err(format!("関数 intck の引数の数が違います（3〜4 個必要です。{usage}）")));
    }
    let constant = |e: &Expr, what: &str| match e {
        Expr::Str(s) => Ok(s.clone()),
        _ => Err(plan_err(format!("関数 intck の{what}は、'月' のように文字列の定数で書きます（{usage}）"))),
    };
    let unit_name = constant(&args[0], "単位")?;
    let unit = date::Unit::from_name(&unit_name).ok_or_else(|| {
        plan_err(format!("関数 intck の単位「{unit_name}」はありません（日 / 週 / 月 / 四半期 / 年。day / week / month / quarter / year でもよい）"))
    })?;
    let option = args.get(3).map(|e| constant(e, "数え方")).transpose()?;
    let mut compiled = Vec::new();
    for (i, arg) in args[1..3].iter().enumerate() {
        let (c, kind) = compile_expr(arg, lookup)?;
        if kind != Kind::Date {
            return Err(plan_err(format!("関数 intck の {} 番目の引数は日付です（{}が渡されています。{usage}）", i + 2, kind.label())));
        }
        compiled.push(c);
    }
    let continuous = match option.as_deref().map(str::to_ascii_lowercase).as_deref() {
        None | Some("d" | "discrete") => false,
        Some("満" | "c" | "continuous") => true,
        Some(o) => {
            return Err(plan_err(format!(
                "関数 intck の数え方「{o}」はありません（'満' で満でいくつか。省略すると区切りをまたいだ回数。SAS の 'c' / 'd' でもよい）"
            )))
        }
    };
    Ok((CExpr::Call(Func::Intck(unit, continuous), compiled), Kind::Int))
}

/// text(値, 書式) をコンパイルする（リファレンス 9章）。書式は文字列の定数で書き、ここで読み取る（使えない書式を実行前にエラーにするため）
fn compile_text(args: &[Expr], lookup: &dyn Fn(&str) -> Option<(usize, Kind)>) -> Result<(CExpr, Kind)> {
    use crate::text_format::{parse, Target};
    const USAGE: &str = "text(値, 書式)。例: text(売上日, 'yyyy/mm/dd')、text(金額, '#,##0')";
    let [value, format] = args else {
        return Err(plan_err(format!("関数 text の引数の数が違います（2 個必要です。{USAGE}）")));
    };
    let Expr::Str(format) = format else {
        return Err(plan_err(format!("関数 text の書式は、'yyyy/mm/dd' のように文字列の定数で書きます（{USAGE}）")));
    };
    let (c, kind) = compile_expr(value, lookup)?;
    let target = match kind {
        Kind::Int | Kind::Float => Target::Number,
        Kind::Date => Target::Date,
        Kind::Timestamp => Target::DateTime,
        Kind::Str => {
            return Err(plan_err("関数 text の 1 番目の引数は、数値・日付・日時です（文字列が渡されています。先に num( )・date( ) などで直します）".into()));
        }
        _ => return Err(plan_err(format!("関数 text の 1 番目の引数は、数値・日付・日時です（{}が渡されています。{USAGE}）", kind.label()))),
    };
    let parsed = parse(format, target).map_err(|why| plan_err(format!("関数 text の書式「{format}」: {why}")))?;
    Ok((CExpr::Text(Box::new(c), std::sync::Arc::new(parsed)), Kind::Str))
}

/// text(値, 書式) を計算する。NULL なら NULL
fn eval_text(v: &Value, format: &crate::text_format::Format) -> Value {
    use crate::text_format::{date_text, Format};
    let mut s = String::new();
    match (v, format) {
        (Value::Int(i), Format::Number(f)) => f.int(*i, &mut s),
        (Value::Float(x), Format::Number(f)) => f.float(*x, &mut s),
        (Value::Date(d), Format::Date(p)) => date_text(p, *d, (0, 0, 0), &mut s),
        (Value::Timestamp(t), Format::Date(p)) => match date::datetime_date(*t) {
            Some(d) => date_text(p, d, date::datetime_hms(*t), &mut s),
            None => return Value::Null,
        },
        _ => return Value::Null,
    }
    Value::Str(SmallStr::from(s.as_str()))
}

/// 式をコンパイルし、(コンパイル済みの式, 結果の型) を返す。
/// lookup は変数名から (スロット, 型) を返す関数。
pub fn compile_expr(
    expr: &Expr,
    lookup: &dyn Fn(&str) -> Option<(usize, Kind)>,
) -> Result<(CExpr, Kind)> {
    Ok(match expr {
        Expr::Int(v) => (CExpr::Const(Value::Int(*v)), Kind::Int),
        Expr::Float(v) => (CExpr::Const(Value::Float(*v)), Kind::Float),
        Expr::Str(s) => (CExpr::Const(Value::Str(SmallStr::from(s.as_str()))), Kind::Str),
        Expr::Date(d) => (CExpr::Const(Value::Date(*d)), Kind::Date),
        Expr::DateTime(t) => (CExpr::Const(Value::Timestamp(*t)), Kind::Timestamp),
        // 値の多いバインド変数は、in ( ) の中にだけ置く（replace_binds_expr）ので、ここには来ない
        Expr::BindSet(set) => return Err(plan_err(format!("バインド変数 @{} は、in ( ) の中でだけ、値の並びとして使えます", set.name))),
        Expr::Bind(name) => {
            return Err(plan_err(format!("バインド変数 @{name} は、ここでは使えません（ステップの中の式と where= で使います）")));
        }
        // まだ値が入っていないバインド変数は、型の付いた NULL
        Expr::BindNull(ty) => (CExpr::Const(Value::Null), crate::compile::bind_kind(*ty)),
        Expr::Null => {
            return Err(plan_err(
                "null は「変数 = null;」の形の代入にだけ書けます（NULL かどうかの判定には x is null / x is not null を使います）"
                    .into(),
            ))
        }
        Expr::IsNull(inner, not) => {
            let (c, _) = compile_expr(inner, lookup)?;
            (CExpr::IsNull(Box::new(c), *not), Kind::Bool)
        }
        Expr::In(inner, values, not) => {
            let (c, kind) = compile_expr(inner, lookup)?;
            let mut consts = Vec::with_capacity(values.len());
            let mut tables = Vec::new();
            for v in values {
                // 値は定数だけ（構文で確認済み）なので、変数は出てこない
                let (vc, vk) = match v {
                    Expr::BindSet(set) => (None, crate::compile::bind_kind(set.ty)),
                    v => compile_expr(v, &|_| None).map(|(c, k)| (Some(c), k))?,
                };
                if !((is_numeric(&kind) && is_numeric(&vk)) || kind == vk) {
                    return Err(plan_err(format!(
                        "{}と{}は比べられません（in の値 {v}。( ) の中には、左側と同じ型の定数を書きます）",
                        kind.label(),
                        vk.label()
                    )));
                }
                match (vc, v) {
                    (Some(c), _) => consts.push(c.eval(&[])?),
                    (None, Expr::BindSet(set)) => tables.push(set.table(kind == Kind::Float)),
                    _ => {}
                }
            }
            (CExpr::In(Box::new(c), InValues::new(consts, tables), *not), Kind::Bool)
        }
        Expr::Call(name, args) if name == "text" => compile_text(args, lookup)?,
        Expr::Call(name, args) if matches!(name.as_str(), "intck" | "today") => {
            compile_date_func(name, args, lookup)?
        }
        Expr::Call(name, args) => {
            let func = Func::find(name)
                .ok_or_else(|| plan_err(format!("関数「{name}」はありません（使える関数: {FUNC_NAMES}）")))?;
            let (min, max) = func.arity();
            if args.len() < min || max.is_some_and(|m| args.len() > m) {
                let count = match max {
                    Some(m) if m == min => format!("{min} 個"),
                    Some(m) => format!("{min}〜{m} 個"),
                    None => format!("{min} 個以上"),
                };
                return Err(plan_err(format!(
                    "関数 {name} の引数の数が違います（{count}必要です。{}）",
                    func.usage()
                )));
            }
            let mut compiled = Vec::with_capacity(args.len());
            let mut kinds = Vec::with_capacity(args.len());
            for arg in args {
                let (c, kind) = compile_expr(arg, lookup)?;
                compiled.push(c);
                kinds.push(kind);
            }
            let result = func.result_kind(&kinds).map_err(|(i, want)| {
                plan_err(format!(
                    "関数 {name} の {} 番目の引数は{want}です（{}が渡されています。{}）",
                    i + 1,
                    kinds[i].label(),
                    func.usage()
                ))
            })?;
            // coalesce で整数と実数が混ざれば、整数を実数にしてそろえる
            if func == Func::Coalesce && result == Kind::Float {
                for (c, k) in compiled.iter_mut().zip(&kinds) {
                    if *k == Kind::Int {
                        *c = CExpr::Call(Func::ToFloat, vec![std::mem::replace(c, CExpr::Const(Value::Null))]);
                    }
                }
            }
            if matches!(func, Func::Capture | Func::Match) {
                check_regex(func, &compiled)?;
            }
            (CExpr::Call(func, compiled), result)
        }
        Expr::Var(name) => {
            let (slot, kind) = lookup(name).ok_or_else(|| {
                plan_err(format!(
                    "変数「{name}」がありません（入力列・keep=・この文より前の代入で作られた変数が使えます）"
                ))
            })?;
            (CExpr::Slot(slot), kind)
        }
        Expr::Neg(inner) => {
            let (c, kind) = compile_expr(inner, lookup)?;
            if !is_numeric(&kind) {
                return Err(plan_err(format!("単項マイナスは{}には使えません", kind.label())));
            }
            (CExpr::Neg(Box::new(c)), kind)
        }
        Expr::Not(inner) => {
            let (c, kind) = compile_expr(inner, lookup)?;
            if !is_condition(&kind) {
                return Err(plan_err(format!("not は{}には使えません（真偽値・数値のみ）", kind.label())));
            }
            (CExpr::Not(Box::new(c)), Kind::Bool)
        }
        Expr::Binary(op, l, r) if is_comparison(*op) => {
            let (lc, lk) = compile_expr(l, lookup)?;
            let (rc, rk) = compile_expr(r, lookup)?;
            if let Some(k) = [&lk, &rk].into_iter().find(|k| matches!(k, Kind::Vector(_))) {
                return Err(plan_err(format!(
                    "{}は比較できません（演算子 {}。NULL かどうかは x is null / x is not null で調べます）",
                    k.label(),
                    op_label(*op)
                )));
            }
            let comparable = (is_numeric(&lk) && is_numeric(&rk)) || lk == rk;
            if matches!((&lk, &rk), (Kind::Date, Kind::Timestamp) | (Kind::Timestamp, Kind::Date)) {
                return Err(plan_err(format!(
                    "{}と{}は比較できません（演算子 {}。datepart(日時) で日付にするか、dhms(日付, 0, 0, 0) で日時にしてから比べます）",
                    lk.label(),
                    rk.label(),
                    op_label(*op)
                )));
            }
            if !comparable {
                return Err(plan_err(format!(
                    "{}と{}は比較できません（演算子 {}）",
                    lk.label(),
                    rk.label(),
                    op_label(*op)
                )));
            }
            (CExpr::Binary(*op, Box::new(lc), Box::new(rc)), Kind::Bool)
        }
        Expr::Binary(BinOp::Concat, l, r) => {
            let (lc, lk) = compile_expr(l, lookup)?;
            let (rc, rk) = compile_expr(r, lookup)?;
            for k in [&lk, &rk] {
                if *k != Kind::Str {
                    return Err(plan_err(format!(
                        "演算子 || は文字列にだけ使えます（{}が渡されています。数値・日付は str(x) で文字列にします）",
                        k.label()
                    )));
                }
            }
            (CExpr::Binary(BinOp::Concat, Box::new(lc), Box::new(rc)), Kind::Str)
        }
        Expr::Binary(op @ (BinOp::And | BinOp::Or), l, r) => {
            let (lc, lk) = compile_expr(l, lookup)?;
            let (rc, rk) = compile_expr(r, lookup)?;
            for k in [&lk, &rk] {
                if !is_condition(k) {
                    return Err(plan_err(format!(
                        "{} は{}には使えません（真偽値・数値のみ）",
                        op_label(*op),
                        k.label()
                    )));
                }
            }
            (CExpr::Binary(*op, Box::new(lc), Box::new(rc)), Kind::Bool)
        }
        Expr::Binary(op, l, r) => {
            let (lc, lk) = compile_expr(l, lookup)?;
            let (rc, rk) = compile_expr(r, lookup)?;
            // 日時の計算（spec §3.9）: 日時 ± 数値（秒） → 日時、日時 - 日時 → 実数（秒）
            if lk == Kind::Timestamp || rk == Kind::Timestamp {
                let kind = match (op, &lk, &rk) {
                    (BinOp::Add, Kind::Timestamp, k) | (BinOp::Add, k, Kind::Timestamp) if is_numeric(k) => Kind::Timestamp,
                    (BinOp::Sub, Kind::Timestamp, k) if is_numeric(k) => Kind::Timestamp,
                    (BinOp::Sub, Kind::Timestamp, Kind::Timestamp) => Kind::Float,
                    _ => {
                        return Err(plan_err(format!(
                            "{}と{}の計算（演算子 {}）はできません（日時で使えるのは 日時 ± 数値（秒） と 日時 - 日時 です）",
                            lk.label(),
                            rk.label(),
                            op_label(*op)
                        )))
                    }
                };
                return Ok((CExpr::Binary(*op, Box::new(lc), Box::new(rc)), kind));
            }
            // 日付の計算（リファレンス 9章）: 日付 ± 整数 → 日付、日付 - 日付 → 整数（日数）
            if lk == Kind::Date || rk == Kind::Date {
                let kind = match (op, &lk, &rk) {
                    (BinOp::Add, Kind::Date, Kind::Int) | (BinOp::Add, Kind::Int, Kind::Date) => Kind::Date,
                    (BinOp::Sub, Kind::Date, Kind::Int) => Kind::Date,
                    (BinOp::Sub, Kind::Date, Kind::Date) => Kind::Int,
                    _ => {
                        return Err(plan_err(format!(
                            "{}と{}の計算（演算子 {}）はできません（日付で使えるのは 日付 ± 整数 と 日付 - 日付 です）",
                            lk.label(),
                            rk.label(),
                            op_label(*op)
                        )))
                    }
                };
                return Ok((CExpr::Binary(*op, Box::new(lc), Box::new(rc)), kind));
            }
            for k in [&lk, &rk] {
                if !is_numeric(k) {
                    return Err(plan_err(format!(
                        "演算子 {} は{}には使えません（整数・実数のみ）",
                        op_label(*op),
                        k.label()
                    )));
                }
            }
            let kind = if *op == BinOp::Div || lk == Kind::Float || rk == Kind::Float {
                Kind::Float
            } else {
                Kind::Int
            };
            (CExpr::Binary(*op, Box::new(lc), Box::new(rc)), kind)
        }
    })
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Int(i) => *i as f64,
        Value::Float(f) => *f,
        _ => unreachable!("コンパイル時に数値であることを確認済み"),
    }
}

/// 日時に秒を足す（マイクロ秒に丸める）。扱える範囲を超えれば NULL にしてパンドラの箱に入れる（spec §3.9）
fn datetime_plus(t: i64, seconds: f64, example: impl FnOnce() -> String) -> Value {
    let micros = (seconds * 1_000_000.0).round();
    // i64 の端の付近は実数で正確に表せないので、少し内側までを扱える範囲とする
    let limit = 9.2e18;
    let result = (micros.is_finite() && micros.abs() < limit).then_some(micros as i64).and_then(|m| t.checked_add(m));
    match result.filter(|v| date::datetime_date(*v).is_some()) {
        Some(v) => Value::Timestamp(v),
        None => {
            note(Note::DateTimeRange, example);
            Value::Null
        }
    }
}

/// 日付に日数を足す。扱える範囲（Date32）を超えれば NULL
fn date_plus(d: i32, n: i64) -> Value {
    match (d as i64).checked_add(n).and_then(|v| i32::try_from(v).ok()) {
        Some(v) => Value::Date(v),
        None => {
            note(Note::DateRange, || format!("{} + {n}", date::format_ymd(d)));
            Value::Null
        }
    }
}

// ---------------------------------------------------------------------------
// 計算の途中で起きた出来事（エラーにせず NULL にしたもの。パンドラの箱に入れる。spec §1・§3.2）
// ---------------------------------------------------------------------------

/// 式の計算で、エラーにせず NULL にした出来事の種類
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Note {
    /// 0 で割った
    DivZero,
    /// 存在しない日付（ymd）
    BadDate,
    /// 扱える範囲を超える日付
    DateRange,
    /// add_months で、その日が無い月になったので、月末の日に丸めた（続けて足すと、元の日に戻らずにずれる）
    MonthEnd,
    /// 関数の引数が範囲外（substr の開始が 1 より小さい、round の単位が 0 以下など）
    BadArg,
    /// 数値・日付として読めない文字列（num / int / date）
    BadConvert,
    /// 整数に入らない値（int）
    IntRange,
    /// 扱える範囲を超える日時
    DateTimeRange,
    /// ナノ秒の日時を読んで、マイクロ秒より細かい部分を切り捨てた（spec §3.9）
    TimestampReadFine,
    /// 日時を列の単位（秒・ミリ秒）で書くため、それより細かい部分を切り捨てた（spec §3.9）
    TimestampWriteFine,
}

impl Note {
    /// 箱に書く「何が起きて、どう扱ったか」
    pub fn what(self) -> &'static str {
        match self {
            Note::DivZero => "0 で割ったため NULL にしました",
            Note::BadDate => "存在しない日付のため NULL にしました",
            Note::DateRange => "扱える範囲を超える日付になったため NULL にしました",
            Note::MonthEnd => "その日が無い月のため、月末の日に丸めました",
            Note::BadArg => "関数の引数が範囲外のため NULL にしました",
            Note::BadConvert => "数値・日付として読めない文字列のため NULL にしました",
            Note::IntRange => "整数に入らない値のため NULL にしました",
            Note::DateTimeRange => "扱える範囲を超える日時になったため NULL にしました",
            Note::TimestampReadFine => "ナノ秒の日時を読み、マイクロ秒より細かい部分を切り捨てました",
            Note::TimestampWriteFine => "日時を列の単位で書くため、それより細かい部分を切り捨てました",
        }
    }
}

thread_local! {
    /// まだ箱に移していない出来事（種類, 回数, 最初の例）。
    /// 式の計算は同期的に行い、実行側（exec）が文ごとに take_notes で取り出して箱に入れる
    static NOTES: RefCell<Vec<(Note, u64, String)>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn note(kind: Note, example: impl FnOnce() -> String) {
    NOTES.with(|n| {
        let mut n = n.borrow_mut();
        match n.iter_mut().find(|(k, ..)| *k == kind) {
            Some((_, count, _)) => *count += 1,
            None => {
                n.push((kind, 1, example()));
                PENDING.fetch_add(1, AtomicOrdering::Relaxed);
            }
        }
    });
}

/// まだ箱に移していない出来事の数（全スレッドの合計）。
/// 出来事はめったに起きないので、文ごとの take_notes では、まずこれが 0 かを見て、スレッドごとの入れ物を開かずに済ませる
/// （スレッドごとの入れ物を開くのは、文ごとに行うには重い）
static PENDING: AtomicUsize = AtomicUsize::new(0);

/// f の中で起きた出来事を記録しない（表示のためだけに式を計算し直すときに使う。数え直さないため）
pub fn without_notes<T>(f: impl FnOnce() -> T) -> T {
    let saved = take_notes();
    let r = f();
    drop(take_notes());
    PENDING.fetch_add(saved.len(), AtomicOrdering::Relaxed);
    NOTES.with(|n| *n.borrow_mut() = saved);
    r
}

/// 記録した出来事を取り出す（取り出した分は消える）
#[inline]
pub fn take_notes() -> Vec<(Note, u64, String)> {
    if PENDING.load(AtomicOrdering::Relaxed) == 0 {
        return Vec::new();
    }
    let notes = NOTES.with(|n| std::mem::take(&mut *n.borrow_mut()));
    PENDING.fetch_sub(notes.len(), AtomicOrdering::Relaxed);
    notes
}

fn overflow(op: BinOp) -> DataFusionError {
    DataFusionError::Execution(format!("整数の計算（{}）で桁あふれが起きました", op_label(op)))
}

/// 加算文（変数 += 式; / 変数 ++;）の計算。SAS の加算文と同じく、NULL は 0 とみなす。
/// target_float が true なら結果は実数、false なら整数（コンパイル時に型を確認済み）。
pub fn sum_add(current: &Value, add: &Value, target_float: bool) -> Result<Value> {
    let zero_if_null = |v: &Value| if v.is_null() { Value::Int(0) } else { v.clone() };
    let (a, b) = (zero_if_null(current), zero_if_null(add));
    if target_float {
        return Ok(Value::Float(as_f64(&a) + as_f64(&b)));
    }
    match (&a, &b) {
        (Value::Int(x), Value::Int(y)) => Ok(Value::Int(x.checked_add(*y).ok_or_else(|| {
            DataFusionError::Execution("加算文で桁あふれが起きました".into())
        })?)),
        _ => unreachable!("コンパイル時に整数であることを確認済み: {a:?} + {b:?}"),
    }
}

impl CExpr {
    /// PDV の値を使って式を計算する
    pub fn eval(&self, pdv: &[Value]) -> Result<Value> {
        Ok(match self {
            CExpr::Const(v) => v.clone(),
            CExpr::Slot(s) => pdv[*s].clone(),
            CExpr::Neg(inner) => match operand(inner, pdv, &mut Value::Null)? {
                Value::Null => Value::Null,
                Value::Int(i) => Value::Int(i.checked_neg().ok_or_else(|| overflow(BinOp::Sub))?),
                Value::Float(f) => Value::Float(-f),
                other => unreachable!("コンパイル時に数値であることを確認済み: {other:?}"),
            },
            CExpr::Not(inner) => tri(operand(inner, pdv, &mut Value::Null)?).map_or(Value::Null, |b| Value::Bool(!b)),
            // coalesce: 最初の NULL でない値（NULL でも止めない）
            CExpr::Call(Func::Coalesce, args) => {
                for a in args {
                    let v = a.eval(pdv)?;
                    if !v.is_null() {
                        return Ok(v);
                    }
                }
                Value::Null
            }
            CExpr::Call(func, args) => return eval_call(*func, args, pdv),
            CExpr::Text(inner, format) => return Ok(eval_text(operand(inner, pdv, &mut Value::Null)?, format)),
            CExpr::IsNull(inner, not) => Value::Bool(operand(inner, pdv, &mut Value::Null)?.is_null() != *not),
            CExpr::In(inner, values, not) => return eval_in(inner, values, *not, pdv),
            // 文字列をつなぐ。NULL は空の文字列とみなす（SAS に近い。spec §3.2 の NULL の例外）
            CExpr::Binary(BinOp::Concat, l, r) => return eval_concat(l, r, pdv),
            // SQL の3値論理。偽（and）・真（or）が決まれば右は計算しない
            CExpr::Binary(BinOp::And, l, r) => match tri(operand(l, pdv, &mut Value::Null)?) {
                Some(false) => Value::Bool(false),
                left => match (left, tri(operand(r, pdv, &mut Value::Null)?)) {
                    (_, Some(false)) => Value::Bool(false),
                    (Some(true), Some(true)) => Value::Bool(true),
                    _ => Value::Null,
                },
            },
            CExpr::Binary(BinOp::Or, l, r) => match tri(operand(l, pdv, &mut Value::Null)?) {
                Some(true) => Value::Bool(true),
                left => match (left, tri(operand(r, pdv, &mut Value::Null)?)) {
                    (_, Some(true)) => Value::Bool(true),
                    (Some(false), Some(false)) => Value::Bool(false),
                    _ => Value::Null,
                },
            },
            CExpr::Binary(op, l, r) if is_comparison(*op) => return eval_compare(*op, l, r, pdv),
            CExpr::Binary(op, l, r) => return eval_arith(*op, l, r, pdv),
        })
    }
}

// 式の計算のうち、重い処理は別の関数に分ける（CExpr::eval を小さく保ち、節ごとの呼び出しを軽くするため。spec §8 の P1）

static NULL: Value = Value::Null;

/// 演算の値を借りる。変数と定数は複製せずに参照し、それ以外は tmp に計算して参照する
#[inline(always)]
fn operand<'a>(e: &'a CExpr, pdv: &'a [Value], tmp: &'a mut Value) -> Result<&'a Value> {
    Ok(match e {
        CExpr::Const(v) => v,
        CExpr::Slot(s) => &pdv[*s],
        // coalesce: 最初の NULL でない値（変数と定数の引数は借りる）
        CExpr::Call(Func::Coalesce, args) => {
            for a in args {
                match a {
                    CExpr::Const(v) if !v.is_null() => return Ok(v),
                    CExpr::Slot(s) if !pdv[*s].is_null() => return Ok(&pdv[*s]),
                    CExpr::Const(_) | CExpr::Slot(_) => {}
                    _ => {
                        let v = a.eval(pdv)?;
                        if !v.is_null() {
                            *tmp = v;
                            return Ok(tmp);
                        }
                    }
                }
            }
            &NULL
        }
        _ => {
            *tmp = e.eval(pdv)?;
            tmp
        }
    })
}

/// 関数の呼び出し。引数に NULL があれば NULL（coalesce は CExpr::eval で計算する）
#[inline(never)]
fn eval_call(func: Func, args: &[CExpr], pdv: &[Value]) -> Result<Value> {
    // 引数が 4 つまで（すべての関数）は、入れ物をメモリに確保しない。変数と定数の引数は複製せずに借りる
    fn call(func: Func, values: &[&Value]) -> Result<Value> {
        if values.iter().any(|v| v.is_null()) {
            return Ok(Value::Null);
        }
        func.eval(values)
    }
    let mut t = [Value::Null, Value::Null, Value::Null, Value::Null];
    let [t0, t1, t2, t3] = &mut t;
    match args {
        [] => call(func, &[]),
        [a] => call(func, &[operand(a, pdv, t0)?]),
        [a, b] => call(func, &[operand(a, pdv, t0)?, operand(b, pdv, t1)?]),
        [a, b, c] => call(func, &[operand(a, pdv, t0)?, operand(b, pdv, t1)?, operand(c, pdv, t2)?]),
        [a, b, c, d] => call(func, &[operand(a, pdv, t0)?, operand(b, pdv, t1)?, operand(c, pdv, t2)?, operand(d, pdv, t3)?]),
        _ => {
            let values = args.iter().map(|a| a.eval(pdv)).collect::<Result<Vec<_>>>()?;
            call(func, &values.iter().collect::<Vec<_>>())
        }
    }
}

/// 文字列をつなぐ。NULL は空の文字列とみなす（SAS に近い。spec §3.2 の NULL の例外）
#[inline(never)]
fn eval_concat(l: &CExpr, r: &CExpr, pdv: &[Value]) -> Result<Value> {
    let (mut ta, mut tb) = (Value::Null, Value::Null);
    let (a, b) = (operand(l, pdv, &mut ta)?, operand(r, pdv, &mut tb)?);
    let mut out = StrBuilder::new();
    for v in [a, b] {
        if let Value::Str(s) = v {
            out.push_str(s.as_str());
        }
    }
    Ok(Value::Str(out.finish()))
}

/// 比較（SQL 方式: NULL を含む比較は不明（NULL））
#[inline(never)]
fn eval_compare(op: BinOp, l: &CExpr, r: &CExpr, pdv: &[Value]) -> Result<Value> {
    // SQL 方式: NULL を含む比較は不明（NULL）
    let (mut ta, mut tb) = (Value::Null, Value::Null);
    let (a, b) = (operand(l, pdv, &mut ta)?, operand(r, pdv, &mut tb)?);
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    let ord = compare_non_null(a, b).ok_or_else(|| {
        DataFusionError::Execution(format!("値を比較できません: {a:?} と {b:?}"))
    })?;
    Ok(        Value::Bool(match op {
        BinOp::Eq => ord == Ordering::Equal,
        BinOp::Ne => ord != Ordering::Equal,
        BinOp::Lt => ord == Ordering::Less,
        BinOp::Le => ord != Ordering::Greater,
        BinOp::Gt => ord == Ordering::Greater,
        BinOp::Ge => ord != Ordering::Less,
        _ => unreachable!(),
    }))
}

/// x in (値, …)。x が NULL なら不明（NULL）。値は NULL でない定数なので、それ以外は真か偽
#[inline(never)]
fn eval_in(inner: &CExpr, values: &InValues, not: bool, pdv: &[Value]) -> Result<Value> {
    let mut tmp = Value::Null;
    let x = operand(inner, pdv, &mut tmp)?;
    if x.is_null() {
        return Ok(Value::Null);
    }
    Ok(Value::Bool(values.contains(x)? != not))
}

/// 四則演算と、日付・日時の計算
#[inline(never)]
fn eval_arith(op: BinOp, l: &CExpr, r: &CExpr, pdv: &[Value]) -> Result<Value> {
    let (mut ta, mut tb) = (Value::Null, Value::Null);
    let (a, b) = (operand(l, pdv, &mut ta)?, operand(r, pdv, &mut tb)?);
    if a.is_null() || b.is_null() {
        return Ok(Value::Null);
    }
    Ok(        match (op, a, b) {
        // 日付の計算。扱える範囲（Date32）を超える日付は NULL（リファレンス 9章）
        (BinOp::Add, Value::Date(d), Value::Int(n)) | (BinOp::Add, Value::Int(n), Value::Date(d)) => {
            date_plus(*d, *n)
        }
        (BinOp::Sub, Value::Date(d), Value::Int(n)) => n.checked_neg().map_or(Value::Null, |n| date_plus(*d, n)),
        (BinOp::Sub, Value::Date(x), Value::Date(y)) => Value::Int(*x as i64 - *y as i64),
        // 日時の計算（秒を単位にする。spec §3.9）
        (BinOp::Add, Value::Timestamp(t), n) | (BinOp::Add, n, Value::Timestamp(t)) => {
            datetime_plus(*t, as_f64(n), || format!("{} + {}", show_value(&Value::Timestamp(*t)), show_value(n)))
        }
        (BinOp::Sub, Value::Timestamp(x), Value::Timestamp(y)) => {
            Value::Float((*x as i128 - *y as i128) as f64 / 1_000_000.0)
        }
        (BinOp::Sub, Value::Timestamp(t), n) => {
            datetime_plus(*t, -as_f64(n), || format!("{} - {}", show_value(a), show_value(n)))
        }
        (BinOp::Add, Value::Int(x), Value::Int(y)) => {
            Value::Int(x.checked_add(*y).ok_or_else(|| overflow(op))?)
        }
        (BinOp::Sub, Value::Int(x), Value::Int(y)) => {
            Value::Int(x.checked_sub(*y).ok_or_else(|| overflow(op))?)
        }
        (BinOp::Mul, Value::Int(x), Value::Int(y)) => {
            Value::Int(x.checked_mul(*y).ok_or_else(|| overflow(op))?)
        }
        _ => {
            let (x, y) = (as_f64(a), as_f64(b));
            match op {
                BinOp::Add => Value::Float(x + y),
                BinOp::Sub => Value::Float(x - y),
                BinOp::Mul => Value::Float(x * y),
                BinOp::Div if y == 0.0 => {
                    note(Note::DivZero, || format!("{} / {}", show_value(a), show_value(b)));
                    Value::Null
                }
                BinOp::Div => Value::Float(x / y),
                _ => unreachable!("比較・論理演算は上で処理済み"),
            }
        }
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn 内積と長さの2乗から計算しても_cosine_と同じ値になる() {
        // 長さ 19（8個ずつの残りがある）と 256 のベクトルで、少しずつ違う値を比べる
        for n in [19usize, 256] {
            for seed in 0..50u32 {
                let a: Vec<f32> = (0..n).map(|i| ((i as u32 * 37 + seed * 11) % 101) as f32 / 50.0 - 1.0).collect();
                let b: Vec<f32> = (0..n).map(|i| ((i as u32 * 53 + seed * 7) % 97) as f32 / 48.0 - 1.0).collect();
                let norm = (sq_norm(&a) * sq_norm(&b)).sqrt();
                assert_eq!(cosine(&a, &b), Some((dot(&a, &b) / norm).clamp(-1.0, 1.0)), "n = {n}, seed = {seed}");
            }
        }
    }

    use super::*;
    use crate::parser::parse;

    /// テスト用の PDV: a=整数, f=実数, s=文字列, n=整数(NULL), dt=日付(2026-12-18)
    fn vars(name: &str) -> Option<(usize, Kind)> {
        match name {
            "a" => Some((0, Kind::Int)),
            "f" => Some((1, Kind::Float)),
            "s" => Some((2, Kind::Str)),
            "n" => Some((3, Kind::Int)),
            "dt" => Some((4, Kind::Date)),
            "ts" => Some((5, Kind::Timestamp)),
            _ => None,
        }
    }

    fn pdv() -> Vec<Value> {
        vec![Value::Int(7), Value::Float(0.5), Value::Str(SmallStr::from("x")), Value::Null, Value::Date(crate::date::from_ymd(2026, 12, 18).unwrap()),
            // 2026-12-18 23:30:15.25
            Value::Timestamp(crate::date::parse_datetime("2026-12-18 23:30:15.25").unwrap())]
    }

    fn compile_src(src: &str) -> Result<(CExpr, Kind)> {
        let p = parse(&format!("STREAM d; x = {src}; RUN;")).unwrap();
        let crate::parser::Stmt::Assign(a) = &p.stream.body[0] else { panic!() };
        compile_expr(&a.expr, &vars)
    }

    fn eval(src: &str) -> (Value, Kind) {
        let (c, k) = compile_src(src).unwrap();
        (c.eval(&pdv()).unwrap(), k)
    }

    #[test]
    fn 整数の計算は整数() {
        assert_eq!(eval("a + 3 * 2"), (Value::Int(13), Kind::Int));
        assert_eq!(eval("-(a - 10)"), (Value::Int(3), Kind::Int));
    }

    #[test]
    fn 実数が混ざると実数() {
        assert_eq!(eval("a + f"), (Value::Float(7.5), Kind::Float));
    }

    #[test]
    fn 割り算は常に実数() {
        assert_eq!(eval("a / 2"), (Value::Float(3.5), Kind::Float));
    }

    #[test]
    fn null_を含む計算は_null() {
        assert_eq!(eval("n + 1"), (Value::Null, Kind::Int));
        assert_eq!(eval("-n"), (Value::Null, Kind::Int));
    }

    #[test]
    fn ゼロ除算は_null() {
        assert_eq!(eval("a / 0"), (Value::Null, Kind::Float));
    }

    #[test]
    fn 文字列はそのまま() {
        assert_eq!(eval("s"), (Value::Str(SmallStr::from("x")), Kind::Str));
        assert_eq!(eval("'不明'"), (Value::Str(SmallStr::from("不明")), Kind::Str));
    }

    #[test]
    fn エラー_文字列の計算() {
        let e = compile_src("s + 1").unwrap_err().to_string();
        assert!(e.contains("文字列には使えません"), "{e}");
    }

    fn day(y: i64, m: i64, d: i64) -> Value {
        Value::Date(crate::date::from_ymd(y, m, d).unwrap())
    }

    #[test]
    fn 日付の計算() {
        assert_eq!(eval("'2026-01-01'd"), (day(2026, 1, 1), Kind::Date));
        assert_eq!(eval("dt + 14"), (day(2027, 1, 1), Kind::Date));
        assert_eq!(eval("14 + dt"), (day(2027, 1, 1), Kind::Date));
        assert_eq!(eval("dt - 18"), (day(2026, 11, 30), Kind::Date));
        assert_eq!(eval("dt - '2026-01-01'd"), (Value::Int(351), Kind::Int));
        assert_eq!(eval("'2024-03-01'd - '2024-02-28'd"), (Value::Int(2), Kind::Int)); // うるう年
        // 比較
        assert_eq!(eval("dt > '2026-12-17'd"), (Value::Bool(true), Kind::Bool));
        // NULL を含む計算は NULL、範囲を超える日付も NULL
        assert_eq!(eval("dt + n"), (Value::Null, Kind::Date));
        assert_eq!(eval("dt + 9999999999"), (Value::Null, Kind::Date));
        assert_eq!(eval("dt - -9223372036854775807 - 1"), (Value::Null, Kind::Date));
    }

    #[test]
    fn 日付の関数() {
        // dt = 2026-12-18（金曜）
        assert_eq!(eval("year(dt)"), (Value::Int(2026), Kind::Int));
        assert_eq!(eval("month(dt)"), (Value::Int(12), Kind::Int));
        assert_eq!(eval("day(dt)"), (Value::Int(18), Kind::Int));
        assert_eq!(eval("weekday(dt)"), (Value::Int(6), Kind::Int));
        assert_eq!(eval("qtr(dt)"), (Value::Int(4), Kind::Int));
        assert_eq!(eval("qtr('2026-03-31'd)"), (Value::Int(1), Kind::Int));
        assert_eq!(eval("qtr('2026-04-01'd)"), (Value::Int(2), Kind::Int));
        // ISO 8601 の週番号（月曜始まり）。2027-01-01（金）は、2026 年の第 53 週
        assert_eq!(eval("week('2026-12-24'd)"), (Value::Int(52), Kind::Int));
        assert_eq!(eval("week('2027-01-01'd)"), (Value::Int(53), Kind::Int));
        assert_eq!(eval("week('2027-01-04'd)"), (Value::Int(1), Kind::Int));
        assert_eq!(eval("ADD_MONTHS('2026-01-31'd, 1)"), (day(2026, 2, 28), Kind::Date));
        assert_eq!(eval("add_months('2024-02-29'd, -12)"), (day(2023, 2, 28), Kind::Date));
        assert_eq!(eval("TEXT(1234567, '#,##0')"), (Value::Str("1,234,567".into()), Kind::Str));
        assert_eq!(eval("TEXT(dt, 'yyyy') || '年度'").1, Kind::Str);
        assert_eq!(eval("ADD_DATES('2026-12-31'd, 1)"), (day(2027, 1, 1), Kind::Date));
        assert_eq!(eval("ymd(2026, 2, 28) + 1"), (day(2026, 3, 1), Kind::Date));
        // 関数名の大文字小文字は区別しない。式を引数にできる
        assert_eq!(eval("YEAR(dt + 14)"), (Value::Int(2027), Kind::Int));
        assert_eq!(eval("ymd(year(dt), month(dt), 1)"), (day(2026, 12, 1), Kind::Date));
        // NULL を渡すと NULL、存在しない日付も NULL
        assert_eq!(eval("year(dt + n)"), (Value::Null, Kind::Int));
        assert_eq!(eval("ymd(2026, n, 1)"), (Value::Null, Kind::Date));
        assert_eq!(eval("ymd(2026, 2, 29)"), (Value::Null, Kind::Date));
        assert_eq!(eval("ymd(2026, 13, 1)"), (Value::Null, Kind::Date));
    }

    #[test]
    fn 日時の計算() {
        let t = |s: &str| Value::Timestamp(crate::date::parse_datetime(s).unwrap());
        assert_eq!(eval("'2026-01-01 10:00:00'dt"), (t("2026-01-01 10:00:00"), Kind::Timestamp));
        // 日時 ± 数値（秒）
        assert_eq!(eval("ts + 3600"), (t("2026-12-19 00:30:15.25"), Kind::Timestamp));
        assert_eq!(eval("1.5 + ts"), (t("2026-12-18 23:30:16.75"), Kind::Timestamp));
        assert_eq!(eval("ts - 0.000001"), (t("2026-12-18 23:30:15.249999"), Kind::Timestamp));
        assert_eq!(eval("ts + n"), (Value::Null, Kind::Timestamp));
        // 日時 - 日時 は実数の秒
        assert_eq!(eval("ts - '2026-12-18 00:00:00'dt"), (Value::Float(84615.25), Kind::Float));
        assert_eq!(eval("'2026-12-18 00:00:00'dt - ts"), (Value::Float(-84615.25), Kind::Float));
        // 比較
        assert_eq!(eval("ts > '2026-12-18 23:30:15'dt"), (Value::Bool(true), Kind::Bool));
        // 範囲を超えたら NULL（パンドラの箱）
        take_notes();
        assert_eq!(eval("ts + 1e30"), (Value::Null, Kind::Timestamp));
        assert_eq!(eval("'9999-12-31 23:59:59'dt + 9e12"), (Value::Null, Kind::Timestamp));
        let notes = take_notes();
        assert_eq!(notes.len(), 1);
        assert_eq!((notes[0].0, notes[0].1), (Note::DateTimeRange, 2));
        assert_eq!(notes[0].2, "2026-12-18 23:30:15.25 + 1000000000000000000000000000000");
    }

    #[test]
    fn 日時の関数() {
        let t = |s: &str| Value::Timestamp(crate::date::parse_datetime(s).unwrap());
        let s = |v: &str| Value::Str(SmallStr::from(v));
        assert_eq!(eval("hour(ts)"), (Value::Int(23), Kind::Int));
        assert_eq!(eval("minute(ts)"), (Value::Int(30), Kind::Int));
        assert_eq!(eval("second(ts)"), (Value::Int(15), Kind::Int));
        assert_eq!(eval("year(ts) * 10000 + month(ts) * 100 + day(ts)"), (Value::Int(20261218), Kind::Int));
        assert_eq!(eval("weekday(ts)"), (Value::Int(6), Kind::Int));
        assert_eq!(eval("qtr(ts)"), (Value::Int(4), Kind::Int));
        assert_eq!(eval("datepart(ts)"), (Value::Date(crate::date::from_ymd(2026, 12, 18).unwrap()), Kind::Date));
        assert_eq!(eval("datepart(ts) = dt"), (Value::Bool(true), Kind::Bool));
        assert_eq!(eval("str(ts)"), (s("2026-12-18 23:30:15.25"), Kind::Str));
        assert_eq!(eval("str('2026-01-01 10:00:00'dt)"), (s("2026-01-01 10:00:00"), Kind::Str));
        // dhms: 範囲を超えた時・分・秒は繰り上がる。秒は実数でもよい
        assert_eq!(eval("dhms(dt, 10, 0, 0)"), (t("2026-12-18 10:00:00"), Kind::Timestamp));
        assert_eq!(eval("dhms(dt, 25, 0, 1.5)"), (t("2026-12-19 01:00:01.5"), Kind::Timestamp));
        assert_eq!(eval("dhms(dt, 0, -1, 0)"), (t("2026-12-17 23:59:00"), Kind::Timestamp));
        assert_eq!(eval("dhms(dt, n, 0, 0)"), (Value::Null, Kind::Timestamp));
        // datetime: 定数と同じ形を読む。読めなければ NULL
        assert_eq!(eval("datetime('2026-01-01T10:00')"), (t("2026-01-01 10:00:00"), Kind::Timestamp));
        assert_eq!(eval("datetime('２０２６-01-01 10:00:00')"), (t("2026-01-01 10:00:00"), Kind::Timestamp));
        take_notes();
        assert_eq!(eval("datetime('2026-01-01')"), (Value::Null, Kind::Timestamp));
        assert_eq!(eval("datetime('2026-01-01 24:00:00')"), (Value::Null, Kind::Timestamp));
        assert_eq!(take_notes()[0].0, Note::BadConvert);
    }

    #[test]
    fn エラー_日時() {
        for (src, msg) in [
            ("ts + dt", "日時と日付の計算（演算子 +）はできません（日時で使えるのは 日時 ± 数値（秒） と 日時 - 日時 です）"),
            ("ts * 2", "日時と整数の計算（演算子 *）はできません"),
            ("ts + ts", "日時と日時の計算（演算子 +）はできません"),
            ("ts > dt", "日時と日付は比較できません（演算子 >。datepart(日時) で日付にするか、dhms(日付, 0, 0, 0) で日時にしてから比べます）"),
            ("ts = 'x'", "日時と文字列は比較できません"),
        ] {
            let e = compile_src(src).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn エラー_関数() {
        for (src, msg) in [
            ("nendo(dt)", "関数「nendo」はありません（使える関数: coalesce, abs, round, int, mod, length, upcase, lowcase, strip, substr, index, replace, split, capture, match, zfill, text, str, num, date, year, month, day, weekday, qtr, week, ymd, hour, minute, second, datepart, dhms, datetime, add_months, add_dates, intck, today, cosine）"),
            ("year(dt, 1)", "関数 year の引数の数が違います（1 個必要です。year(日付・日時)）"),
            ("ymd(2026, 1)", "関数 ymd の引数の数が違います（3 個必要です。ymd(年, 月, 日)）"),
            ("year()", "関数 year の引数の数が違います"),
            ("year(a)", "関数 year の 1 番目の引数は日付か日時です（整数が渡されています。year(日付・日時)）"),
            ("hour(dt)", "関数 hour の 1 番目の引数は日時です（日付が渡されています。hour(日時)）"),
            ("dhms(ts, 1, 2, 3)", "関数 dhms の 1 番目の引数は日付です（日時が渡されています"),
            ("dhms(dt, 1.5, 2, 3)", "関数 dhms の 2 番目の引数は整数です（実数が渡されています"),
            ("datetime(dt)", "関数 datetime の 1 番目の引数は文字列です（日付が渡されています"),
            ("ymd(2026, 1.5, 1)", "関数 ymd の 2 番目の引数は整数です（実数が渡されています"),
            ("year(zz)", "変数「zz」がありません"),
            ("today()", "today() は仮想データセットの定義の中では使えません"),
        ] {
            let e = compile_src(src).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
    }

    #[test]
    fn エラー_日付の計算() {
        for (src, msg) in [
            ("dt + dt", "日付と日付の計算（演算子 +）はできません"),
            ("dt * 2", "日付と整数の計算（演算子 *）はできません"),
            ("dt + 0.5", "日付と実数の計算（演算子 +）はできません"),
            ("1 - dt", "整数と日付の計算（演算子 -）はできません"),
            ("dt / 1", "日付と整数の計算（演算子 /）はできません"),
        ] {
            let e = compile_src(src).unwrap_err().to_string();
            assert!(e.contains(msg), "{src}: {e}");
        }
        let e = compile_src("-dt").unwrap_err().to_string();
        assert!(e.contains("単項マイナスは日付には使えません"), "{e}");
        let e = compile_src("dt = 1").unwrap_err().to_string();
        assert!(e.contains("日付と整数は比較できません"), "{e}");
    }

    #[test]
    fn エラー_無い変数() {
        let e = compile_src("zz + 1").unwrap_err().to_string();
        assert!(e.contains("変数「zz」がありません"), "{e}");
    }

    fn b(v: bool) -> (Value, Kind) {
        (Value::Bool(v), Kind::Bool)
    }

    #[test]
    fn 比較() {
        assert_eq!(eval("a = 7"), b(true));
        assert_eq!(eval("a ^= 7"), b(false));
        assert_eq!(eval("a > f"), b(true)); // 整数と実数の比較
        assert_eq!(eval("s = 'x'"), b(true));
        assert_eq!(eval("s < 'y'"), b(true));
        assert_eq!(eval("a + 1 >= 8"), b(true));
    }

    #[test]
    fn 比較_null_を含めば不明_sql_方式() {
        // n は NULL。NULL を含む比較は不明（NULL）
        let unknown = (Value::Null, Kind::Bool);
        assert_eq!(eval("n = n"), unknown);
        assert_eq!(eval("n ^= 1"), unknown);
        assert_eq!(eval("n < -999"), unknown);
        assert_eq!(eval("not (n < -999)"), unknown); // not 不明 も不明
        assert_eq!(eval("n + 1 = n"), unknown);
        // is null / is not null は真か偽
        assert_eq!(eval("n is null"), b(true));
        assert_eq!(eval("n + 1 IS NOT NULL"), b(false));
        assert_eq!(eval("a is null"), b(false));
        assert_eq!(eval("not a is null"), b(true));
        assert_eq!(eval("a / 0 is null"), b(true)); // 0 で割ると NULL
    }

    #[test]
    fn in_と_not_in() {
        let unknown = (Value::Null, Kind::Bool);
        assert_eq!(eval("a in (1, 7)"), b(true));
        assert_eq!(eval("a in (1 2)"), b(false));
        assert_eq!(eval("a not in (1, 2)"), b(true));
        assert_eq!(eval("a not in (7)"), b(false));
        assert_eq!(eval("a in (7.0)"), b(true)); // 整数と実数
        assert_eq!(eval("f in (-0.5, 0.5)"), b(true));
        assert_eq!(eval("a - 14 in (-7)"), b(true));
        assert_eq!(eval("s in ('x', 'y')"), b(true));
        assert_eq!(eval("dt in ('2026-12-18'd)"), b(true));
        assert_eq!(eval("not a in (7)"), b(false));
        // 左側が NULL なら不明（not in でも）
        assert_eq!(eval("n in (1)"), unknown);
        assert_eq!(eval("n not in (1)"), unknown);
        let e = compile_src("s in (1, 'x')").unwrap_err().to_string();
        assert!(e.contains("文字列と整数は比べられません（in の値 1。"), "{e}");
        let e = compile_src("dt in ('2026-12-18 00:00:00'dt)").unwrap_err().to_string();
        assert!(e.contains("は比べられません"), "{e}");
    }

    #[test]
    fn 三値論理() {
        let unknown = (Value::Null, Kind::Bool);
        // 偽 and 不明 は偽、真 or 不明 は真、それ以外の不明を含む and / or は不明
        assert_eq!(eval("a = 0 and n = 1"), b(false));
        assert_eq!(eval("n = 1 and a = 0"), b(false));
        assert_eq!(eval("a = 7 and n = 1"), unknown);
        assert_eq!(eval("a = 7 or n = 1"), b(true));
        assert_eq!(eval("n = 1 or a = 7"), b(true));
        assert_eq!(eval("a = 0 or n = 1"), unknown);
        assert_eq!(eval("n = 1 or n = 2"), unknown);
    }

    #[test]
    fn 論理演算() {
        assert_eq!(eval("a = 7 and s = 'x'"), b(true));
        assert_eq!(eval("a = 7 and s = 'y'"), b(false));
        assert_eq!(eval("a = 0 or s = 'x'"), b(true));
        assert_eq!(eval("not a = 7"), b(false));
    }

    #[test]
    fn 数値は_0_以外が真_null_は不明() {
        assert!(truthy(&Value::Int(7)));
        assert!(!truthy(&Value::Int(0)));
        assert!(!truthy(&Value::Null));
        assert_eq!(eval("a and f"), b(true));
        assert_eq!(eval("not n"), (Value::Null, Kind::Bool)); // NULL の数値を条件にすると不明
    }

    #[test]
    fn エラー_比較できない型() {
        let e = compile_src("s = 1").unwrap_err().to_string();
        assert!(e.contains("文字列と整数は比較できません"), "{e}");
    }

    #[test]
    fn エラー_文字列に_and() {
        let e = compile_src("s and a").unwrap_err().to_string();
        assert!(e.contains("and は文字列には使えません"), "{e}");
    }

    #[test]
    fn 加算文は_null_を_0_とみなす() {
        assert_eq!(sum_add(&Value::Null, &Value::Int(5), false).unwrap(), Value::Int(5));
        assert_eq!(sum_add(&Value::Int(3), &Value::Null, false).unwrap(), Value::Int(3));
        assert_eq!(sum_add(&Value::Null, &Value::Null, false).unwrap(), Value::Int(0));
        assert_eq!(sum_add(&Value::Int(3), &Value::Int(4), false).unwrap(), Value::Int(7));
        assert_eq!(sum_add(&Value::Null, &Value::Int(2), true).unwrap(), Value::Float(2.0));
        assert_eq!(sum_add(&Value::Float(0.5), &Value::Int(2), true).unwrap(), Value::Float(2.5));
    }

    #[test]
    fn 加算文の桁あふれはエラー() {
        assert!(sum_add(&Value::Int(i64::MAX), &Value::Int(1), false).is_err());
    }

    #[test]
    fn エラー_桁あふれ() {
        let (c, _) = compile_src("9223372036854775807 + a").unwrap();
        assert!(c.eval(&pdv()).is_err());
    }

    fn s(text: &str) -> Value {
        Value::Str(SmallStr::from(text))
    }

    #[test]
    fn coalesce_は最初の_null_でない値() {
        assert_eq!(eval("coalesce(n, 0)"), (Value::Int(0), Kind::Int));
        assert_eq!(eval("coalesce(n, a, 0)"), (Value::Int(7), Kind::Int));
        // 整数と実数が混ざれば実数にそろえる
        assert_eq!(eval("coalesce(n, 1, f)"), (Value::Float(1.0), Kind::Float));
        assert_eq!(eval("coalesce(s, 'なし')"), (s("x"), Kind::Str));
        assert_eq!(eval("coalesce(n, n)"), (Value::Null, Kind::Int));
        let e = compile_src("coalesce(s, 0)").unwrap_err().to_string();
        assert!(e.contains("関数 coalesce の 2 番目の引数は最初の引数と同じ型です（整数が渡されています"), "{e}");
        let e = compile_src("coalesce(a)").unwrap_err().to_string();
        assert!(e.contains("2 個以上必要です"), "{e}");
    }

    #[test]
    fn 数値の関数() {
        assert_eq!(eval("abs(-a)"), (Value::Int(7), Kind::Int));
        assert_eq!(eval("abs(-1.5)"), (Value::Float(1.5), Kind::Float));
        assert_eq!(eval("round(2.675, 0.01)"), (Value::Float(2.68), Kind::Float));
        assert_eq!(eval("round(-2.675, 0.01)"), (Value::Float(-2.68), Kind::Float));
        assert_eq!(eval("round(0.1 + 0.2, 0.1)"), (Value::Float(0.3), Kind::Float));
        assert_eq!(eval("round(2.5)"), (Value::Float(3.0), Kind::Float));
        assert_eq!(show_value(&eval("round(-0.001, 0.01)").0), "0"); // -0 にしない
        assert_eq!(eval("round(1250, 100)"), (Value::Int(1300), Kind::Int));
        assert_eq!(eval("round(-1249, 100)"), (Value::Int(-1200), Kind::Int));
        assert_eq!(eval("round(17, 5)"), (Value::Int(15), Kind::Int));
        assert_eq!(eval("round(a, 0)"), (Value::Null, Kind::Int));
        assert_eq!(eval("int(-2.9)"), (Value::Int(-2), Kind::Int));
        assert_eq!(eval("int(1e30)"), (Value::Null, Kind::Int));
        assert_eq!(eval("mod(a, 3)"), (Value::Int(1), Kind::Int));
        assert_eq!(eval("mod(-a, 3)"), (Value::Int(-1), Kind::Int)); // 符号は割られる数と同じ
        assert_eq!(eval("mod(7.5, 2)"), (Value::Float(1.5), Kind::Float));
        assert_eq!(eval("mod(a, 0)"), (Value::Null, Kind::Int));
        let notes = take_notes();
        let kinds: Vec<Note> = notes.iter().map(|n| n.0).collect();
        assert_eq!(kinds, vec![Note::BadArg, Note::IntRange, Note::DivZero], "{notes:?}");
        assert_eq!(notes[0].2, "round(7, 0)");
        assert!(eval_err("abs(-9223372036854775807 - 1)").contains("abs"));
    }

    #[test]
    fn 文字列の関数() {
        assert_eq!(eval("length('日本語abc')"), (Value::Int(6), Kind::Int));
        assert_eq!(eval("length('')"), (Value::Int(0), Kind::Int));
        assert_eq!(eval("upcase('abcＡｂ')"), (s("ABCＡＢ"), Kind::Str));
        assert_eq!(eval("lowcase('ABC')"), (s("abc"), Kind::Str));
        assert_eq!(eval("strip('　 東京 　')"), (s("東京"), Kind::Str)); // 全角の空白も除く
        assert_eq!(eval("substr('東京都港区', 3)"), (s("都港区"), Kind::Str));
        assert_eq!(eval("substr('東京都港区', 1, 2)"), (s("東京"), Kind::Str));
        assert_eq!(eval("substr('東京', 2, 10)"), (s("京"), Kind::Str));
        assert_eq!(eval("substr('東京', 5)"), (s(""), Kind::Str));
        assert_eq!(eval("substr('東京', 0)"), (Value::Null, Kind::Str));
        assert_eq!(eval("index('東京都港区', '港')"), (Value::Int(4), Kind::Int));
        assert_eq!(eval("index('東京', '大阪')"), (Value::Int(0), Kind::Int));
        assert_eq!(eval("index('東京', '')"), (Value::Int(0), Kind::Int));
        assert_eq!(eval("replace('株式会社A・株式会社B', '株式会社', '(株)')"), (s("(株)A・(株)B"), Kind::Str));
        assert_eq!(eval("split('2026/12/31', '/', 2)"), (s("12"), Kind::Str));
        assert_eq!(eval("int(split('22:05', ':', 2))"), (Value::Int(5), Kind::Int));
        assert_eq!(eval("split('2026/12', '/', 3)").0, Value::Null);
        assert_eq!(eval("split('a--b', '--', 2)").0, s("b"));
        // 正規表現: capture は何番目かの ( ) の中身（0 は合った所の全体。合わなければ NULL）、match は合う所があるか
        let log = "'2026-12-01 09:15:02 [ERROR] 店舗=001 金額=1,200'";
        assert_eq!(eval(&format!(r"capture({log}, '^(\d{{4}})-(\d{{2}})', 2)")), (s("12"), Kind::Str));
        assert_eq!(eval(&format!(r"capture({log}, '\[(\w+)\]', 1)")).0, s("ERROR"));
        assert_eq!(eval(&format!(r"capture({log}, '店舗=(\d+)', 0)")).0, s("店舗=001"));
        assert_eq!(eval(&format!(r"capture({log}, '担当=(\d+)', 1)")).0, Value::Null);
        assert_eq!(eval(&format!(r"capture({log}, '(a)|店舗=(\d+)', 1)")).0, Value::Null);
        assert_eq!(eval(&format!(r"match({log}, '\[(ERROR|WARN)\]')")), (Value::Bool(true), Kind::Bool));
        assert_eq!(eval(&format!(r"match({log}, '(?i)error')")).0, Value::Bool(true));
        assert_eq!(eval(&format!(r"match({log}, '^店舗')")).0, Value::Bool(false));
        let e = compile_src("capture('a', '(', 1)").unwrap_err().to_string();
        assert!(e.contains("関数 capture の正規表現「(」の書き方に誤りがあります"), "{e}");
        let e = compile_src(r"capture('a', '(\d)', 2)").unwrap_err().to_string();
        assert!(e.contains("( ) は 1 個です"), "{e}");
        assert!(compile_src("match('a', 1)").unwrap_err().to_string().contains("文字列"));
        assert_eq!(take_notes().iter().map(|n| n.0).collect::<Vec<_>>(), vec![Note::BadArg]);
        for (e, v) in [("zfill(7, 3)", "007"), ("zfill('7', 3)", "007"), ("zfill(1234, 3)", "1234"), ("zfill(-7, 3)", "-07"), ("zfill('あ', 3)", "00あ"), ("zfill('', 2)", "00"), ("zfill(7, 0)", "7")] {
            assert_eq!(eval(e), (s(v), Kind::Str), "{e}");
        }
        for e in ["zfill(7, 1001)", "zfill(7, -1)"] {
            assert_eq!(eval(e).0, Value::Null);
            assert_eq!(take_notes().iter().map(|n| n.0).collect::<Vec<_>>(), vec![Note::BadArg]);
        }
        assert!(compile_src("zfill(1.5, 3)").unwrap_err().to_string().contains("整数・文字列"));
        let e = compile_src("substr(s, '1')").unwrap_err().to_string();
        assert!(e.contains("関数 substr の 2 番目の引数は整数です（文字列が渡されています"), "{e}");
        let e = compile_src("substr(s)").unwrap_err().to_string();
        assert!(e.contains("2〜3 個必要です"), "{e}");
    }

    /// 文字列を作る処理は、22 バイトまでは値の中に直接、超えると共有の文字列にする。その境目と、日本語・範囲外を確かめる
    #[test]
    fn 長い文字列と短い文字列() {
        let a22 = "a".repeat(22);
        assert_eq!(eval(&format!("'{}' || 'b'", &a22[..21])), (s(&format!("{}b", &a22[..21])), Kind::Str));
        assert_eq!(eval(&format!("'{a22}' || 'b'")), (s(&format!("{a22}b")), Kind::Str));
        assert_eq!(eval(&format!("'{a22}' || '{a22}' || 'あ'")), (s(&format!("{a22}{a22}あ")), Kind::Str));
        // 7 文字（21 バイト）と 8 文字（24 バイト）の日本語
        assert_eq!(eval("'あいうえおかき' || ''"), (s("あいうえおかき"), Kind::Str));
        assert_eq!(eval("'あいうえお' || 'かきく'"), (s("あいうえおかきく"), Kind::Str));
        assert_eq!(eval(&format!("upcase('{a22}x')")), (s(&format!("{}X", "A".repeat(22))), Kind::Str));
        assert_eq!(eval("upcase('顧客_abc')"), (s("顧客_ABC"), Kind::Str));
        assert_eq!(eval("lowcase('ÄÖÜ_ABC')"), (s("äöü_abc"), Kind::Str));
        assert_eq!(eval("substr('あいうえおかきくけこさしすせそ', 14)"), (s("せそ"), Kind::Str));
        assert_eq!(eval("substr('あいうえおかきくけこさしすせそ', 2, 0)"), (s(""), Kind::Str));
        assert_eq!(eval("substr('abc', 3, 1)"), (s("c"), Kind::Str));
        assert_eq!(eval("substr('abc', 4, 1)"), (s(""), Kind::Str));
        assert_eq!(eval("str(-9223372036854775807 - 1)"), (s("-9223372036854775808"), Kind::Str));
        assert_eq!(eval("str(1.0 / 3)"), (s("0.3333333333333333"), Kind::Str));
    }

    #[test]
    fn つなぐ演算子() {
        assert_eq!(eval("s || '-' || 'y'"), (s("x-y"), Kind::Str));
        // NULL は空の文字列とみなす
        assert_eq!(eval("s || coalesce(substr(s, 0), '')"), (s("x"), Kind::Str));
        let (c, k) = compile_src("substr(s, 0) || 'y'").unwrap();
        assert_eq!((c.eval(&pdv()).unwrap(), k), (s("y"), Kind::Str));
        // 四則演算より後、比較より先
        assert_eq!(eval("str(a + 1) || 'a' = '8a'"), (Value::Bool(true), Kind::Bool));
        let e = compile_src("s || a").unwrap_err().to_string();
        assert!(e.contains("演算子 || は文字列にだけ使えます（整数が渡されています。数値・日付は str(x) で文字列にします）"), "{e}");
        take_notes();
    }

    #[test]
    fn 型の変換() {
        assert_eq!(eval("str(a)"), (s("7"), Kind::Str));
        assert_eq!(eval("str(f)"), (s("0.5"), Kind::Str));
        assert_eq!(eval("str(dt)"), (s("2026-12-18"), Kind::Str));
        assert_eq!(eval("num(' 1.5 ')"), (Value::Float(1.5), Kind::Float));
        assert_eq!(eval("num('１２３')"), (Value::Float(123.0), Kind::Float)); // 全角の数字も読む
        assert_eq!(eval("num('abc')"), (Value::Null, Kind::Float));
        assert_eq!(eval("num('inf')"), (Value::Null, Kind::Float));
        assert_eq!(eval("int('9007199254740993')"), (Value::Int(9007199254740993), Kind::Int)); // 実数を通さない
        assert_eq!(eval("int('-2.9')"), (Value::Int(-2), Kind::Int));
        assert_eq!(eval("int('')"), (Value::Null, Kind::Int));
        let day = |y, m, d| Value::Date(crate::date::from_ymd(y, m, d).unwrap());
        assert_eq!(eval("date('2026-01-31')"), (day(2026, 1, 31), Kind::Date));
        assert_eq!(eval("date('2026/1/5')"), (day(2026, 1, 5), Kind::Date));
        assert_eq!(eval("date('20260131')"), (day(2026, 1, 31), Kind::Date));
        assert_eq!(eval("date('2026-02-30')"), (Value::Null, Kind::Date));
        assert_eq!(eval("date('令和8年')"), (Value::Null, Kind::Date));
        let notes = take_notes();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert_eq!((notes[0].0, notes[0].1, notes[0].2.as_str()), (Note::BadConvert, 5, "num('abc')"));
        let e = compile_src("num(a)").unwrap_err().to_string();
        assert!(e.contains("関数 num の 1 番目の引数は文字列です（整数が渡されています。num(文字列)）"), "{e}");
    }

    fn eval_err(src: &str) -> String {
        let (c, _) = compile_src(src).unwrap();
        c.eval(&pdv()).unwrap_err().to_string()
    }
}
