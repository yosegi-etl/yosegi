//! where= の条件を、意味を変えずに DataFusion の式へ変形する（リファレンス 1.4）。
//!
//! NULL の扱いは SQL 方式（NULL を含む比較は不明、条件が不明の行は対象外）なので、DataFusion とそろっている。
//! 1. 条件を一番外側の and で分け、変形できる部分だけを DataFusion に渡す（行の絞り込み・プルーニング）。
//!    変形できない部分は「残り」としてエンジン内で評価する。and なので、両方を満たす行だけが残る。
//! 2. not は比較の中まで押し込む（例: not (a < 10) → a >= 10）。3値論理でも意味は変わらない
//!    （a が NULL なら、どちらも不明）。
//!
//! Arrow との違いへの対応（意味を変えないため）:
//! - 整数の計算は、Arrow では桁あふれが黙って回る（エンジンはエラー）ので、変形しない。
//! - 実数の比較は、Arrow では -0.0 < 0.0（全順序）だが、エンジンでは等しい。
//!   0 との比較は -0.0 と 0.0 の両方を含む範囲で表し、定数でない値どうしの実数の比較は変形しない。
//! - 0 での除算は、エンジンでは NULL なので CASE で NULL にする。
//! - NaN（非数）は、エンジンでは比較がエラーになるのに対し、Arrow では最大の値として扱われる。
//!   NaN を含むデータでは、エラーの代わりに結果が返ることがある。

use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{binary_expr, cast, ident, in_list, lit, when, Expr as DfExpr, Operator};

use crate::expr::compile_expr;
use crate::parser::{BinOp, Expr};
use crate::value::Kind;

/// where= を分けた結果
#[derive(Debug, Default)]
pub struct SplitWhere {
    /// DataFusion に渡す条件（無ければ None）
    pub pushed: Option<DfExpr>,
    /// エンジン内で評価する残りの条件（無ければ None）
    pub residual: Option<Expr>,
}

/// where= の条件を、DataFusion に渡す部分とエンジン内で評価する部分に分ける。
/// 条件の型はコンパイル済み（compile_where で確認済み）であること。
pub fn split_where(w: &Expr, schema: &Schema) -> SplitWhere {
    let mut conjuncts = Vec::new();
    flatten_and(w, &mut conjuncts);

    let t = Translator { schema };
    let mut split = SplitWhere::default();
    for c in conjuncts {
        match t.cond(c, false) {
            Some(e) => {
                let range = in_range(&e);
                split.pushed = Some(and_opt(split.pushed.take(), e));
                if let Some(range) = range {
                    split.pushed = Some(and_opt(split.pushed.take(), range));
                }
            }
            None => {
                // 値の多いバインド変数は、エンジンの中で引く。読み飛ばせるように、最小〜最大の範囲だけは渡す
                if let Some(range) = t.bind_range(c) {
                    split.pushed = Some(and_opt(split.pushed.take(), range));
                }
                split.residual = Some(match split.residual.take() {
                    None => c.clone(),
                    Some(r) => Expr::Binary(BinOp::And, Box::new(r), Box::new(c.clone())),
                })
            }
        }
    }
    split
}

/// DataFusion が、in の値と Row Group の統計を比べて読み飛ばせる値の数（datafusion-pruning の MAX_LIST_VALUE_SIZE_REWRITE）
const PRUNE_IN: usize = 20;

/// 値の多い `列 in (値, …)` に足す、最小〜最大の範囲の条件。値が PRUNE_IN 個より多いと、DataFusion は
/// Row Group を読み飛ばさないので、範囲で読み飛ばせるようにする（in に合う行は、必ず範囲に入るので、結果は変わらない）
fn in_range(e: &DfExpr) -> Option<DfExpr> {
    let DfExpr::InList(l) = e else { return None };
    if l.negated || l.list.len() <= PRUNE_IN || !matches!(*l.expr, DfExpr::Column(_)) {
        return None;
    }
    let value = |e: &DfExpr| if let DfExpr::Literal(v, _) = e { Some(v.clone()) } else { None };
    let mut min = value(&l.list[0])?;
    let mut max = min.clone();
    for e in &l.list[1..] {
        let v = value(e)?;
        if v.partial_cmp(&min)?.is_lt() {
            min = v;
        } else if v.partial_cmp(&max)?.is_gt() {
            max = v;
        }
    }
    Some(l.expr.as_ref().clone().gt_eq(lit(min)).and(l.expr.as_ref().clone().lt_eq(lit(max))))
}

/// 渡した条件の、統計での見せ方。値の多い in は、初めの 3 個と、値の数だけにする
pub fn shown(e: &DfExpr) -> String {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    let short = e.clone().transform(|e| {
        Ok(match e {
            DfExpr::InList(mut l) if l.list.len() > PRUNE_IN => {
                let n = l.list.len();
                l.list.truncate(3);
                l.list.push(ident(format!("…（全部で {n} 個）")));
                Transformed::yes(DfExpr::InList(l))
            }
            e => Transformed::no(e),
        })
    });
    short.map_or_else(|_| e.to_string(), |t| t.data.to_string())
}

fn flatten_and<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    match e {
        Expr::Binary(BinOp::And, l, r) => {
            flatten_and(l, out);
            flatten_and(r, out);
        }
        other => out.push(other),
    }
}

fn and_opt(a: Option<DfExpr>, b: DfExpr) -> DfExpr {
    match a {
        None => b,
        Some(a) => a.and(b),
    }
}

/// 変形した値の式
#[derive(Clone)]
struct Val {
    expr: DfExpr,
    kind: Kind,
    /// 定数か（定数は NULL にならない）
    is_const: bool,
    /// 定数の数値が 0 か（-0.0 の扱いのため）
    is_zero: bool,
}

struct Translator<'a> {
    schema: &'a Schema,
}

impl Translator<'_> {
    /// 式の型（型の確認はコンパイル済みなので、ここでは型を知るためだけに使う）
    fn kind_of(&self, e: &Expr) -> Option<Kind> {
        let lookup = |name: &str| {
            self.schema.index_of(name).ok().map(|i| (i, Kind::of(self.schema.field(i).data_type())))
        };
        compile_expr(e, &lookup).ok().map(|(_, k)| k)
    }

    /// 条件を変形する。negated なら「条件の否定」を変形する。変形できなければ None。
    fn cond(&self, e: &Expr, negated: bool) -> Option<DfExpr> {
        match e {
            Expr::Not(inner) => self.cond(inner, !negated),
            Expr::Binary(op @ (BinOp::And | BinOp::Or), l, r) => {
                let (l, r) = (self.cond(l, negated)?, self.cond(r, negated)?);
                // ド・モルガン: not (A and B) = not A or not B
                let is_and = (*op == BinOp::And) != negated;
                Some(if is_and { l.and(r) } else { l.or(r) })
            }
            Expr::Binary(op, l, r) if is_comparison(*op) => {
                let op = if negated { negate(*op) } else { *op };
                self.comparison(op, self.value(l)?, self.value(r)?)
            }
            // x is null / x is not null（真か偽で、不明にならない）
            Expr::IsNull(inner, not) => {
                let v = self.value(inner)?;
                Some(if *not != negated { v.expr.is_not_null() } else { v.expr.is_null() })
            }
            // x in (値, …)。左側が NULL なら、in も not in も不明（SQL と同じ）。
            // 実数は -0.0 の扱いが Arrow と違うので、左側と値の型が同じ（整数・文字列・日付・日時）ときだけ変形する
            Expr::In(inner, values, not) => {
                let x = self.value(inner)?;
                if !matches!(x.kind, Kind::Int | Kind::Str | Kind::Date | Kind::Timestamp) {
                    return None;
                }
                let list = values
                    .iter()
                    .map(|v| self.value(v).filter(|c| c.is_const && c.kind == x.kind).map(|c| c.expr))
                    .collect::<Option<Vec<_>>>()?;
                Some(in_list(x.expr, list, *not != negated))
            }
            // 数値・真偽値をそのまま条件にしたもの（0 と NULL 以外が真）
            _ => {
                let v = self.value(e)?;
                Some(match (v.kind, negated) {
                    (Kind::Bool, false) => v.expr.eq(lit(true)),
                    (Kind::Bool, true) => v.expr.eq(lit(false)),
                    (Kind::Int, false) => v.expr.not_eq(lit(0i64)),
                    (Kind::Int, true) => v.expr.eq(lit(0i64)),
                    (Kind::Float, false) => float_is_nonzero(v.expr),
                    (Kind::Float, true) => float_is_zero(v.expr),
                    _ => return None,
                })
            }
        }
    }

    /// `列 in (@名前)` の、値の多いバインド変数の、最小〜最大の範囲の条件。in に合う行は、必ず範囲に入る
    fn bind_range(&self, e: &Expr) -> Option<DfExpr> {
        let Expr::In(inner, values, false) = e else { return None };
        if !matches!(**inner, Expr::Var(_)) || !values.iter().any(|v| matches!(v, Expr::BindSet(_))) {
            return None;
        }
        let x = self.value(inner)?;
        let mut all: Vec<crate::value::Value> = Vec::new();
        for v in values {
            let (min, max) = if let Expr::BindSet(set) = v { set.min_max()? } else { (v.clone(), v.clone()) };
            if self.value(&min)?.kind != x.kind {
                return None;
            }
            all.push(crate::bind_set::expr_value(&min)?);
            all.push(crate::bind_set::expr_value(&max)?);
        }
        let (min, max) = crate::bind_set::BindSet::new("", crate::parser::CsvType::Str, all).min_max()?;
        let from = self.comparison(BinOp::Ge, x.clone(), self.value(&min)?)?;
        Some(from.and(self.comparison(BinOp::Le, x, self.value(&max)?)?))
    }

    /// 比較 a op b を変形する（NULL の扱いは SQL 方式でそろっている）
    fn comparison(&self, op: BinOp, a: Val, b: Val) -> Option<DfExpr> {
        // 比較の結果（真偽値）どうしの比較などは変形しない
        if matches!(a.kind, Kind::Other(_) | Kind::Vector(_)) || matches!(b.kind, Kind::Other(_) | Kind::Vector(_)) {
            return None;
        }
        let float = a.kind == Kind::Float || b.kind == Kind::Float;
        if float {
            // 実数は -0.0 の扱いが Arrow と違うので、定数との比較だけを変形する
            return match (a.is_const, b.is_const) {
                (true, true) => None, // 定数どうし（まれ）は変形しない
                (false, true) => float_vs_const(op, a.expr, b),
                (true, false) => float_vs_const(flip(op), b.expr, a),
                (false, false) => None,
            };
        }
        Some(binary_expr(a.expr, df_op(op), b.expr))
    }

    /// 値の式を変形する。変形できなければ None。
    fn value(&self, e: &Expr) -> Option<Val> {
        let kind = self.kind_of(e)?;
        let constant = |expr: DfExpr, kind: Kind, is_zero: bool| Val { expr, kind, is_const: true, is_zero };
        match e {
            Expr::Int(v) => Some(constant(lit(*v), Kind::Int, *v == 0)),
            Expr::Float(v) => Some(constant(lit(*v), Kind::Float, *v == 0.0)),
            Expr::Str(s) => Some(constant(lit(s.clone()), Kind::Str, false)),
            Expr::Date(d) => Some(constant(lit(ScalarValue::Date32(Some(*d))), Kind::Date, false)),
            Expr::DateTime(t) => Some(constant(lit(ScalarValue::TimestampMicrosecond(Some(*t), None)), Kind::Timestamp, false)),
            // 定数の符号反転は定数にする（列の符号反転は整数の桁あふれがあり得るので変形しない）
            Expr::Neg(inner) => match inner.as_ref() {
                Expr::Int(v) => Some(constant(lit(-*v), Kind::Int, *v == 0)),
                Expr::Float(v) => Some(constant(lit(-*v), Kind::Float, *v == 0.0)),
                _ if kind == Kind::Float => {
                    let v = self.value(inner)?;
                    Some(Val { expr: -v.expr, kind, is_const: false, is_zero: false })
                }
                _ => None,
            },
            Expr::Var(name) => {
                let field = self.schema.field_with_name(name).ok()?;
                if matches!(kind, Kind::Other(_) | Kind::Vector(_)) {
                    return None;
                }
                let expr = match field.data_type() {
                    // 日時: タイムゾーン付きの列は、型の変換で時刻がずれることがあるので変形しない。
                    // 単位はエンジンと同じマイクロ秒にそろえる（ミリ秒の列と細かい定数を比べても意味が変わらないように）
                    DataType::Timestamp(_, Some(_)) => return None,
                    DataType::Timestamp(TimeUnit::Microsecond, None) => ident(field.name()),
                    DataType::Timestamp(..) => cast(ident(field.name()), DataType::Timestamp(TimeUnit::Microsecond, None)),
                    _ => ident(field.name()),
                };
                Some(Val { expr, kind, is_const: false, is_zero: false })
            }
            // 算術: 結果が実数のものだけ変形する（整数の計算は桁あふれの扱いが違う）
            Expr::Binary(op @ (BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div), l, r)
                if kind == Kind::Float =>
            {
                let (l, r) = (self.value(l)?, self.value(r)?);
                // 数値どうしの計算だけ（日時 - 日時 も結果は実数だが、Arrow とは意味が違うので変形しない）
                if !matches!(l.kind, Kind::Int | Kind::Float) || !matches!(r.kind, Kind::Int | Kind::Float) {
                    return None;
                }
                let (x, y) = (to_f64(l), to_f64(r.clone()));
                let expr = match op {
                    BinOp::Add => x + y,
                    BinOp::Sub => x - y,
                    BinOp::Mul => x * y,
                    // 0 での除算は NULL（-0.0 も 0 として扱う）
                    BinOp::Div => when(float_is_zero(y.clone()), lit(ScalarValue::Float64(None)))
                        .otherwise(x / y)
                        .ok()?,
                    _ => unreachable!(),
                };
                Some(Val { expr, kind: Kind::Float, is_const: false, is_zero: false })
            }
            _ => None,
        }
    }
}

/// 実数の式と定数の比較（-0.0 と 0.0 を同じ値として扱う）
fn float_vs_const(op: BinOp, x: DfExpr, c: Val) -> Option<DfExpr> {
    if !matches!(c.kind, Kind::Int | Kind::Float) {
        return None;
    }
    let c_expr = to_f64(c.clone());
    if !c.is_zero {
        // 0 でない定数との比較は、-0.0 の扱いの違いが結果に影響しない
        return Some(binary_expr(x, df_op(op), c_expr));
    }
    // 0 との比較: -0.0 ≦ x ≦ 0.0 を「0 に等しい」とする
    let (neg0, pos0) = (lit(-0.0f64), lit(0.0f64));
    Some(match op {
        BinOp::Eq => float_is_zero(x),
        BinOp::Ne => float_is_nonzero(x),
        BinOp::Lt => x.lt(neg0),
        BinOp::Le => x.lt_eq(pos0),
        BinOp::Gt => x.gt(pos0),
        BinOp::Ge => x.gt_eq(neg0),
        _ => unreachable!(),
    })
}

/// x が 0（-0.0 または 0.0）か。x が NULL なら NULL
fn float_is_zero(x: DfExpr) -> DfExpr {
    x.clone().gt_eq(lit(-0.0f64)).and(x.lt_eq(lit(0.0f64)))
}

/// x が 0 以外（-0.0 と 0.0 以外）か。x が NULL なら NULL
fn float_is_nonzero(x: DfExpr) -> DfExpr {
    x.clone().lt(lit(-0.0f64)).or(x.gt(lit(0.0f64)))
}

/// 数値の式を実数（Float64）にする（整数は f64 に変換。エンジンの as f64 と同じ）
fn to_f64(v: Val) -> DfExpr {
    match v.kind {
        Kind::Float => v.expr,
        _ => cast(v.expr, DataType::Float64),
    }
}

fn is_comparison(op: BinOp) -> bool {
    matches!(op, BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge)
}

/// 比較の否定（not (a < b) = a >= b。値が NULL ならどちらも不明なので、3値論理でも成り立つ）
fn negate(op: BinOp) -> BinOp {
    match op {
        BinOp::Eq => BinOp::Ne,
        BinOp::Ne => BinOp::Eq,
        BinOp::Lt => BinOp::Ge,
        BinOp::Ge => BinOp::Lt,
        BinOp::Le => BinOp::Gt,
        BinOp::Gt => BinOp::Le,
        other => other,
    }
}

/// 比較演算子に対応する DataFusion の演算子
fn df_op(op: BinOp) -> Operator {
    match op {
        BinOp::Eq => Operator::Eq,
        BinOp::Ne => Operator::NotEq,
        BinOp::Lt => Operator::Lt,
        BinOp::Le => Operator::LtEq,
        BinOp::Gt => Operator::Gt,
        BinOp::Ge => Operator::GtEq,
        other => unreachable!("比較演算子のみ: {other:?}"),
    }
}

/// 左右を入れ替えたときの比較（a < b = b > a）
fn flip(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::Gt => BinOp::Lt,
        BinOp::Le => BinOp::Ge,
        BinOp::Ge => BinOp::Le,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;
    use datafusion::arrow::datatypes::Field;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("dt", DataType::Date32, true),
        ])
    }

    fn split(cond: &str) -> SplitWhere {
        let p = parse(&format!("STREAM d where=({cond}); RUN;")).unwrap();
        split_where(p.stream.where_.as_ref().unwrap(), &schema())
    }

    fn pushed(cond: &str) -> String {
        let s = split(cond);
        assert!(s.residual.is_none(), "全部渡せるはず: {cond}");
        s.pushed.unwrap().to_string()
    }

    #[test]
    fn 比較はそのまま渡す() {
        assert_eq!(pushed("i = 1"), "i = Int64(1)");
        assert_eq!(pushed("i ^= 1"), "i != Int64(1)");
        assert_eq!(pushed("i < 1"), "i < Int64(1)");
        assert_eq!(pushed("i < i"), "i < i");
        assert_eq!(pushed("i > 1"), "i > Int64(1)");
        assert_eq!(pushed("1 < i"), "Int64(1) < i");
        assert_eq!(pushed("s = 'x'"), "s = Utf8(\"x\")");
    }

    #[test]
    fn 日付の定数との比較() {
        assert_eq!(pushed("dt >= '2026-01-01'd"), "dt >= Date32(\"2026-01-01\")");
        assert_eq!(pushed("dt < '2026-01-01'd"), "dt < Date32(\"2026-01-01\")");
        // 日付の計算は渡さない（エンジン内で評価する）
        let s = split("dt + 1 > '2026-01-01'd");
        assert!(s.pushed.is_none() && s.residual.is_some());
    }

    #[test]
    fn not_は比較の中に押し込む() {
        assert_eq!(pushed("not i < 1"), "i >= Int64(1)");
        assert_eq!(
            pushed("not (i = 1 or s = 'x')"),
            "i != Int64(1) AND s != Utf8(\"x\")"
        );
        // 数値・真偽値の条件の否定は「= 0」（NULL は不明のまま対象外）
        assert_eq!(pushed("not i"), "i = Int64(0)");
    }

    #[test]
    fn is_null() {
        assert_eq!(pushed("i is null"), "i IS NULL");
        assert_eq!(pushed("s is not null and i > 1"), "s IS NOT NULL AND i > Int64(1)");
        assert_eq!(pushed("not (i is null or f is not null)"), "i IS NOT NULL AND f IS NULL");
    }

    #[test]
    fn 値の多い_in_には範囲を足す() {
        let list = |n: i64| (0..n).map(|i| ((i * 5) % n - 3).to_string()).collect::<Vec<_>>().join(", ");
        assert!(!pushed(&format!("i in ({})", list(20))).contains(">="));
        let long = pushed(&format!("i in ({})", list(21)));
        assert!(long.ends_with("AND i >= Int64(-3) AND i <= Int64(17)"), "{long}");
        // not in・or の中には足さない
        assert!(!pushed(&format!("i not in ({})", list(21))).contains(">="));
        assert!(!pushed(&format!("i in ({}) or s = 'x'", list(21))).contains(">="));
        let e = split(&format!("i in ({})", list(21))).pushed.unwrap();
        assert_eq!(shown(&e), "i IN ([Int64(-3), Int64(2), Int64(7), …（全部で 21 個）]) AND i >= Int64(-3) AND i <= Int64(17)");
    }

    #[test]
    fn in_と_not_in() {
        assert_eq!(pushed("i in (1, 2)"), "i IN ([Int64(1), Int64(2)])");
        assert_eq!(pushed("i in (-1)"), "i IN ([Int64(-1)])");
        assert_eq!(pushed("s not in ('x' 'y')"), "s NOT IN ([Utf8(\"x\"), Utf8(\"y\")])");
        assert_eq!(pushed("not s in ('x')"), "s NOT IN ([Utf8(\"x\")])");
        assert_eq!(pushed("dt in ('2026-01-01'd) and i > 1"), "dt IN ([Date32(\"2026-01-01\")]) AND i > Int64(1)");
        // 実数が関わるもの・整数の計算は渡さない
        for cond in ["f in (1, 2)", "i in (1.0)", "i + 1 in (2)"] {
            let s = split(cond);
            assert!(s.pushed.is_none() && s.residual.is_some(), "{cond}");
        }
    }

    #[test]
    fn 実数と_0_の比較は_マイナス0_も含める() {
        assert_eq!(pushed("f = 0"), "f >= Float64(-0) AND f <= Float64(0)");
        assert_eq!(pushed("f > 0.5"), "f > Float64(0.5)");
    }

    #[test]
    fn 変形できない部分はエンジン内で評価する() {
        // 整数の計算（桁あふれの扱いが違う）は渡さない。and の他の部分は渡す
        let s = split("i + 1 > 5 and s = 'x'");
        assert_eq!(s.pushed.unwrap().to_string(), "s = Utf8(\"x\")");
        assert!(s.residual.is_some());

        // 実数の列どうしの比較は渡さない
        let s = split("f < f");
        assert!(s.pushed.is_none() && s.residual.is_some());

        // or の片方が変形できなければ、or 全体を渡さない
        let s = split("i + 1 > 5 or s = 'x'");
        assert!(s.pushed.is_none() && s.residual.is_some());
    }
}
