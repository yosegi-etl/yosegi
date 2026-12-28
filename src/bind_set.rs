//! バインド変数の今の中身。値の並びと、`in (@名前)` で引くためのハッシュテーブルを 1 つにまとめ、式・ワーカーから共有で使う（リファレンス 10章）

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use crate::parser::{BinOp, CsvType, Expr};
use crate::value::{compare_non_null, SmallStr, Value};

/// `in (@名前)` の値を、式の中に定数として並べる個数の上限（DataFusion や DB に渡せる形）。
/// これより多いときは並べずに、ハッシュテーブルで引く。1 つの IN で DB に送れる数（db_in::MAX_IN）に合わせてある
pub const EXPAND_LIMIT: usize = 1000;

#[derive(Debug)]
pub struct BindSet {
    pub name: String,
    pub ty: CsvType,
    /// 値の並び（NULL と重なりは除いてある）
    pub values: Arc<Vec<Value>>,
    set: Arc<HashSet<Value>>,
    /// 実数の列と整数の値（その逆も）を比べるための、値を実数にそろえた表。使うときに作る
    floats: OnceLock<Arc<HashSet<Value>>>,
}

impl PartialEq for BindSet {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.ty == other.ty && self.values == other.values
    }
}

/// 比べると等しい実数（-0.0 と 0.0）を、同じキーにする
fn float_key(f: f64) -> Value {
    Value::Float(if f == 0.0 { 0.0 } else { f })
}

fn key(v: &Value) -> Value {
    if let Value::Float(f) = v { float_key(*f) } else { v.clone() }
}

impl BindSet {
    /// 並びから作る。NULL と、前と同じ値は除く
    pub fn new(name: &str, ty: CsvType, values: impl IntoIterator<Item = Value>) -> Self {
        let (mut list, mut set) = (Vec::new(), HashSet::new());
        for v in values {
            if !v.is_null() && set.insert(key(&v)) {
                list.push(v);
            }
        }
        Self { name: name.to_string(), ty, values: Arc::new(list), set: Arc::new(set), floats: OnceLock::new() }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// 値を、定数の式にする
    pub fn exprs(&self) -> impl Iterator<Item = Expr> + '_ {
        self.values.iter().filter_map(value_expr)
    }

    /// いちばん小さい値と、いちばん大きい値（空・比べられない値があれば None）
    pub fn min_max(&self) -> Option<(Expr, Expr)> {
        let mut min = self.values.first()?;
        let mut max = min;
        for v in self.values.iter() {
            if compare_non_null(v, min)?.is_lt() {
                min = v;
            }
            if compare_non_null(v, max)?.is_gt() {
                max = v;
            }
        }
        Some((value_expr(min)?, value_expr(max)?))
    }

    /// 実数にそろえて引くか（left_float: 左側が実数か）を決めて、引く表を返す
    pub fn table(&self, left_float: bool) -> BindTable {
        let as_float = matches!(self.ty, CsvType::Int | CsvType::Float) && (left_float || self.ty == CsvType::Float);
        let set = if as_float && self.ty == CsvType::Int {
            self.floats
                .get_or_init(|| Arc::new(self.values.iter().filter_map(|v| if let Value::Int(i) = v { Some(float_key(*i as f64)) } else { None }).collect()))
                .clone()
        } else {
            self.set.clone()
        };
        BindTable { set, as_float }
    }
}

/// `in (@名前)` で引く表（ワーカーの間で共有する）
#[derive(Debug, Clone, PartialEq)]
pub struct BindTable {
    set: Arc<HashSet<Value>>,
    as_float: bool,
}

impl BindTable {
    pub fn contains(&self, x: &Value) -> bool {
        match x {
            Value::Int(i) if self.as_float => self.set.contains(&float_key(*i as f64)),
            Value::Float(f) => self.set.contains(&float_key(*f)),
            x => self.set.contains(x),
        }
    }
}

/// 定数の式を、値にする
pub fn expr_value(e: &Expr) -> Option<Value> {
    match e {
        Expr::Int(i) => Some(Value::Int(*i)),
        Expr::Float(f) => Some(Value::Float(*f)),
        Expr::Str(s) => Some(Value::Str(SmallStr::from(s.as_str()))),
        Expr::Date(d) => Some(Value::Date(*d)),
        Expr::DateTime(t) => Some(Value::Timestamp(*t)),
        // 真偽値の定数は無いので、1 = 1（真）/ 1 = 0（偽）の形で持っている
        Expr::Binary(BinOp::Eq, _, b) => Some(Value::Bool(**b == Expr::Int(1))),
        _ => None,
    }
}

/// 値を、定数の式にする
pub fn value_expr(v: &Value) -> Option<Expr> {
    Some(match v {
        Value::Int(i) => Expr::Int(*i),
        Value::Float(f) => Expr::Float(*f),
        Value::Str(s) => Expr::Str(s.as_str().to_string()),
        Value::Date(d) => Expr::Date(*d),
        Value::Timestamp(t) => Expr::DateTime(*t),
        Value::Bool(b) => Expr::Binary(BinOp::Eq, Box::new(Expr::Int(1)), Box::new(Expr::Int(i64::from(*b)))),
        _ => return None,
    })
}
