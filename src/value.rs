//! PDV に乗る値と型（spec §3.2「PDV の詳細」）。
//!
//! - Parquet（Arrow）の型を、処理用の「種類（Kind）」にまとめる
//!   （整数はすべて Int、文字列はすべて Str、など）。出力時は元の Arrow 型に戻す。
//! - 処理で扱わない型（Decimal など）は Other としてそのまま持ち運ぶ。
//! - 読み込み（ColumnReader）と書き出し（ColumnBuilder）は、列ごとに一度だけ型を判定して高速に行う。

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    new_empty_array, Array, ArrayRef, BooleanArray, BooleanBuilder, Date32Array, Date32Builder,
    FixedSizeListArray, Float32Array, Float64Array, Float64Builder, Int64Array, Int64Builder, StringArray, StringBuilder, StringViewArray,
    StringViewBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};

/// 値の種類（処理上の型）
#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Int,
    Float,
    Str,
    Bool,
    /// 日付（1970-01-01 からの日数）
    Date,
    /// 日時（1970-01-01 00:00:00 からのマイクロ秒。タイムゾーンは持たない。spec §3.9）。
    /// Parquet の列の単位（秒・ミリ秒・マイクロ秒・ナノ秒）は読むときにマイクロ秒にそろえ、書き出すときに元の型に戻す
    Timestamp,
    /// ベクトル（長さの決まった、32ビット実数の並び。文の埋め込みなど）。数は並びの長さ。
    /// 変数に入れる・そのまま書き出す・NULL かを調べる、だけができる
    Vector(usize),
    /// 上記以外（そのまま持ち運ぶだけ）
    Other(DataType),
}

/// ベクトルの出自（どのモデルで作ったか）。ベクトルは、作ったモデルが同じものどうしでしか比べられない
/// （長さが同じでも、モデルが違えば、数の意味が違う）。文の埋め込みが作ったベクトルに付け、変数と一緒に運び、
/// Parquet には列のメタデータとして書く（ほかの道具は、知らない札として無視する）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    /// モデルの名前（人が読むためのもの。例: minishlab/potion-multilingual-128M）
    pub model: String,
    /// モデルのファイルの中身のハッシュ（SHA-256 の 16進）。同じかどうかは、これで決める
    pub sha256: String,
}

/// 出自を入れる、列のメタデータの名前
pub const ORIGIN_MODEL_KEY: &str = "yosegi:vector.model";
pub const ORIGIN_SHA256_KEY: &str = "yosegi:vector.sha256";

impl Origin {
    /// 列のメタデータから読む（付いていなければ None）
    pub fn of_field(field: &Field) -> Option<Origin> {
        let sha256 = field.metadata().get(ORIGIN_SHA256_KEY).filter(|h| !h.is_empty())?.clone();
        let model = field.metadata().get(ORIGIN_MODEL_KEY).cloned().unwrap_or_default();
        Some(Origin { model, sha256 })
    }

    /// 列のメタデータに書く（元からあるメタデータは残す）
    pub fn apply(&self, field: Field) -> Field {
        let mut metadata = field.metadata().clone();
        metadata.insert(ORIGIN_MODEL_KEY.to_string(), self.model.clone());
        metadata.insert(ORIGIN_SHA256_KEY.to_string(), self.sha256.clone());
        field.with_metadata(metadata)
    }

    /// 同じモデルで作ったものか（名前ではなく、中身のハッシュで比べる）
    pub fn same(&self, other: &Origin) -> bool {
        self.sha256 == other.sha256
    }

    /// 表示用（モデルの名前と、ハッシュの頭の 12 桁）
    pub fn label(&self) -> String {
        let head: String = self.sha256.chars().take(12).collect();
        if self.model.is_empty() { format!("sha256:{head}…") } else { format!("{}（sha256:{head}…）", self.model) }
    }
}

/// 2つのベクトル（a と b。名前は表示用）を比べてよいか、出自で確かめる。
/// 両方に出自があって違えば Err（わけ）。どちらかの出自が分からなければ Ok(Some(統計に出す注意))。同じなら Ok(None)
pub fn compare_origins(a_name: &str, a: Option<&Origin>, b_name: &str, b: Option<&Origin>) -> std::result::Result<Option<String>, String> {
    let show = |o: Option<&Origin>| o.map_or("出自が分かりません".to_string(), Origin::label);
    match (a, b) {
        (Some(x), Some(y)) if x.same(y) => Ok(None),
        (Some(x), Some(y)) => Err(format!(
            "「{a_name}」と「{b_name}」は、別のモデルで作ったベクトルなので、比べても意味のある値になりません（{a_name}: {}、{b_name}: {}）。同じモデルで作り直してください",
            x.label(),
            y.label()
        )),
        _ => Ok(Some(format!(
            "「{a_name}」（{}）と「{b_name}」（{}）は、同じモデルで作ったベクトルか確かめられません（違うモデルのベクトルどうしを比べても、意味のある値になりません。出自は、このエンジンの文の埋め込みで作ったベクトルに付きます）",
            show(a),
            show(b)
        ))),
    }
}

/// ベクトルの列の Arrow 型（長さ dim の、32ビット実数の固定長リスト）
pub fn vector_type(dim: usize) -> DataType {
    DataType::FixedSizeList(Arc::new(Field::new_list_field(DataType::Float32, true)), dim as i32)
}

impl Kind {
    /// Arrow の型から種類を決める
    pub fn of(dt: &DataType) -> Kind {
        use DataType::*;
        match dt {
            Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 => Kind::Int,
            Float16 | Float32 | Float64 => Kind::Float,
            Utf8 | LargeUtf8 | Utf8View => Kind::Str,
            Boolean => Kind::Bool,
            Date32 | Date64 => Kind::Date,
            Timestamp(..) => Kind::Timestamp,
            FixedSizeList(item, n) if *item.data_type() == Float32 && *n > 0 => Kind::Vector(*n as usize),
            other => Kind::Other(other.clone()),
        }
    }

    /// 処理用に揃えた Arrow 型（読み込み時にこの型へ変換する）
    pub fn canonical_type(&self) -> DataType {
        match self {
            Kind::Int => DataType::Int64,
            Kind::Float => DataType::Float64,
            Kind::Str => DataType::Utf8,
            Kind::Bool => DataType::Boolean,
            Kind::Date => DataType::Date32,
            Kind::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Kind::Vector(n) => vector_type(*n),
            Kind::Other(dt) => dt.clone(),
        }
    }

    /// エラーメッセージ用の名前
    pub fn label(&self) -> String {
        match self {
            Kind::Int => "整数".into(),
            Kind::Float => "実数".into(),
            Kind::Str => "文字列".into(),
            Kind::Bool => "真偽値".into(),
            Kind::Date => "日付".into(),
            Kind::Timestamp => "日時".into(),
            Kind::Vector(n) => format!("ベクトル({n})"),
            Kind::Other(dt) => format!("{dt}"),
        }
    }
}

/// 値の中に直接持てる文字列の最大バイト数（英数字なら 22 文字、日本語なら 7 文字）
const INLINE_CAP: usize = 22;

/// 文字列の値。短い文字列は値の中に直接持ち（メモリ確保なし）、長い文字列は Arc<str> で共有する。
/// どちらもコピー（clone）は安い: 短い文字列は 24 バイトのコピー、長い文字列は参照カウントの増加だけ。
#[derive(Clone)]
pub enum SmallStr {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Shared(Arc<str>),
}

impl SmallStr {
    pub fn as_str(&self) -> &str {
        match self {
            // 安全性: Inline は From<&str> で正しい UTF-8 の文字列からだけ作り、その長さ len で切り出す
            SmallStr::Inline { len, buf } => unsafe { std::str::from_utf8_unchecked(&buf[..*len as usize]) },
            SmallStr::Shared(s) => s,
        }
    }
}

impl From<&str> for SmallStr {
    fn from(s: &str) -> Self {
        if s.len() <= INLINE_CAP {
            let mut buf = [0u8; INLINE_CAP];
            buf[..s.len()].copy_from_slice(s.as_bytes());
            SmallStr::Inline { len: s.len() as u8, buf }
        } else {
            SmallStr::Shared(Arc::from(s))
        }
    }
}

/// 文字列を少しずつ組み立てて SmallStr にする。INLINE_CAP バイトまでは値の中に直接書き（メモリ確保なし）、
/// 超えたら String に移す。文字列をつなぐ・大文字にするなど、式の計算で使う（spec §8 の P1）
pub struct StrBuilder {
    len: usize,
    buf: [u8; INLINE_CAP],
    long: Option<String>,
}

impl StrBuilder {
    pub fn new() -> Self {
        StrBuilder { len: 0, buf: [0; INLINE_CAP], long: None }
    }

    pub fn push_str(&mut self, s: &str) {
        if let Some(long) = &mut self.long {
            long.push_str(s);
        } else if self.len + s.len() <= INLINE_CAP {
            self.buf[self.len..self.len + s.len()].copy_from_slice(s.as_bytes());
            self.len += s.len();
        } else {
            // 安全性: buf の先頭 len バイトには、正しい UTF-8 の文字列だけを書いている
            let mut long = String::with_capacity((self.len + s.len()) * 2);
            long.push_str(unsafe { std::str::from_utf8_unchecked(&self.buf[..self.len]) });
            long.push_str(s);
            self.long = Some(long);
        }
    }

    pub fn push(&mut self, c: char) {
        self.push_str(c.encode_utf8(&mut [0; 4]));
    }

    pub fn finish(self) -> SmallStr {
        match self.long {
            Some(long) => SmallStr::from(long.as_str()),
            None => SmallStr::Inline { len: self.len as u8, buf: self.buf },
        }
    }
}

impl Default for StrBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Write for StrBuilder {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.push_str(s);
        Ok(())
    }
}

impl std::ops::Deref for SmallStr {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Debug for SmallStr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

impl PartialEq for SmallStr {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for SmallStr {}

impl PartialOrd for SmallStr {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SmallStr {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for SmallStr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // 持ち方（Inline / Shared）によらず、文字列の中身だけでハッシュする
        self.as_str().hash(state)
    }
}

/// PDV に入る1つの値
#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Str(SmallStr),
    Bool(bool),
    Date(i32),
    /// 単位は変数の Kind が持つ
    Timestamp(i64),
    /// ベクトル（長さは変数の Kind が持つ数と同じ）
    Vector(Arc<[f32]>),
    /// その他の型（めったに使わないので Box に入れ、Value 全体を小さく保つ）
    Other(Box<ScalarValue>),
}

impl Value {
    pub fn is_null(&self) -> bool {
        match self {
            Value::Null => true,
            Value::Other(s) => s.is_null(),
            _ => false,
        }
    }
}

// LOOKUP のキーとして HashMap に入れるため、等価性とハッシュを定義する。
// 実数はビット列で比較する（キーとしての一致判定用）。
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        use Value::*;
        match (self, other) {
            (Null, Null) => true,
            (Int(a), Int(b)) => a == b,
            (Float(a), Float(b)) => a.to_bits() == b.to_bits(),
            (Str(a), Str(b)) => a == b,
            (Bool(a), Bool(b)) => a == b,
            (Date(a), Date(b)) => a == b,
            (Timestamp(a), Timestamp(b)) => a == b,
            (Vector(a), Vector(b)) => a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.to_bits() == y.to_bits()),
            (Other(a), Other(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Null => {}
            Value::Int(v) => v.hash(state),
            Value::Float(v) => v.to_bits().hash(state),
            Value::Str(v) => v.hash(state),
            Value::Bool(v) => v.hash(state),
            Value::Date(v) => v.hash(state),
            Value::Timestamp(v) => v.hash(state),
            Value::Vector(v) => v.iter().for_each(|x| x.to_bits().hash(state)),
            Value::Other(v) => v.hash(state),
        }
    }
}

/// NULL でない値どうしを比較する。整数と実数は実数にそろえて比較する。比較できない組み合わせは None。
pub fn compare_non_null(a: &Value, b: &Value) -> Option<Ordering> {
    use Value::*;
    match (a, b) {
        (Int(x), Int(y)) => Some(x.cmp(y)),
        (Float(x), Float(y)) => x.partial_cmp(y),
        (Int(x), Float(y)) => (*x as f64).partial_cmp(y),
        (Float(x), Int(y)) => x.partial_cmp(&(*y as f64)),
        (Str(x), Str(y)) => Some(x.cmp(y)),
        (Bool(x), Bool(y)) => Some(x.cmp(y)),
        (Date(x), Date(y)) => Some(x.cmp(y)),
        (Timestamp(x), Timestamp(y)) => Some(x.cmp(y)),
        (Other(x), Other(y)) => x.partial_cmp(y),
        _ => None,
    }
}

/// 並べ替え用の比較: NULL はどの値よりも後ろ（sort= の「NULL は必ず負ける」と同じ。リファレンス 4章）、NULL どうしは等しい。
/// 式の比較（NULL を含めば不明）には使わない。
pub fn compare_nulls_last(a: &Value, b: &Value) -> Option<Ordering> {
    match (a.is_null(), b.is_null()) {
        (true, true) => Some(Ordering::Equal),
        (true, false) => Some(Ordering::Greater),
        (false, true) => Some(Ordering::Less),
        (false, false) => compare_non_null(a, b),
    }
}

// ---------------------------------------------------------------------------
// 読み込み: Arrow の列 → Value
// ---------------------------------------------------------------------------

/// 1つの列から行ごとに Value を取り出す。型の判定と変換は作成時に一度だけ行う。
pub enum ColumnReader {
    Int(Int64Array),
    Float(Float64Array),
    Str(StringArray),
    /// Utf8View の列（DataFusion が Parquet の文字列を読むときの既定の型）。変換のコピーをせずにそのまま読む
    StrView(StringViewArray),
    Bool(BooleanArray),
    Date(Date32Array),
    /// 日時の列（元の単位のままの値と、マイクロ秒にそろえるための単位）
    Timestamp(Int64Array, TimeUnit),
    /// ベクトルの列（行の区切りと、全部の行の数値を1本に並べたもの・1行の長さ）
    Vector(FixedSizeListArray, Float32Array, usize),
    Other(ArrayRef),
}

/// 1秒あたりの、その単位の数
fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// 日時の範囲を超えたときのエラー
fn timestamp_range_error(raw: i64, unit: TimeUnit) -> DataFusionError {
    DataFusionError::Execution(format!(
        "日時の値 {raw}（{unit:?}）は、扱える範囲（マイクロ秒で 64ビット整数。約 ±29万年）を超えています"
    ))
}

impl ColumnReader {
    pub fn new(array: &ArrayRef, kind: &Kind) -> Result<Self> {
        fn as_<T: Clone + 'static>(a: &ArrayRef) -> T {
            a.as_any().downcast_ref::<T>().expect("変換後の型").clone()
        }
        Ok(match kind {
            Kind::Other(_) => ColumnReader::Other(array.clone()),
            Kind::Vector(n) => {
                let list: FixedSizeListArray = as_(array);
                let values: Float32Array = as_(list.values());
                ColumnReader::Vector(list, values, *n)
            }
            Kind::Str if *array.data_type() == DataType::Utf8View => ColumnReader::StrView(as_(array)),
            Kind::Timestamp => {
                let unit = match array.data_type() {
                    DataType::Timestamp(unit, _) => *unit,
                    other => return Err(DataFusionError::Internal(format!("日時の列の型が {other} になっています"))),
                };
                ColumnReader::Timestamp(as_(&cast(array, &DataType::Int64)?), unit)
            }
            _ => {
                let a = cast(array, &kind.canonical_type())?;
                match kind {
                    Kind::Int => ColumnReader::Int(as_(&a)),
                    Kind::Float => ColumnReader::Float(as_(&a)),
                    Kind::Str => ColumnReader::Str(as_(&a)),
                    Kind::Bool => ColumnReader::Bool(as_(&a)),
                    Kind::Date => ColumnReader::Date(as_(&a)),
                    Kind::Timestamp | Kind::Vector(_) | Kind::Other(_) => unreachable!(),
                }
            }
        })
    }

    /// 読むと細かい部分を切り捨てることがある列（ナノ秒の日時）か
    pub fn drops_fine(&self) -> bool {
        matches!(self, ColumnReader::Timestamp(_, TimeUnit::Nanosecond))
    }

    pub fn value(&self, row: usize) -> Result<Value> {
        macro_rules! get {
            ($a:expr, $v:expr) => {
                if $a.is_null(row) { Value::Null } else { $v }
            };
        }
        Ok(match self {
            ColumnReader::Int(a) => get!(a, Value::Int(a.value(row))),
            ColumnReader::Float(a) => get!(a, Value::Float(a.value(row))),
            ColumnReader::Str(a) => get!(a, Value::Str(SmallStr::from(a.value(row)))),
            ColumnReader::StrView(a) => get!(a, Value::Str(SmallStr::from(a.value(row)))),
            ColumnReader::Bool(a) => get!(a, Value::Bool(a.value(row))),
            ColumnReader::Date(a) => get!(a, Value::Date(a.value(row))),
            ColumnReader::Timestamp(a, unit) => {
                if a.is_null(row) {
                    return Ok(Value::Null);
                }
                let raw = a.value(row);
                Value::Timestamp(match unit {
                    TimeUnit::Microsecond => raw,
                    TimeUnit::Second | TimeUnit::Millisecond => {
                        raw.checked_mul(1_000_000 / per_second(*unit)).ok_or_else(|| timestamp_range_error(raw, *unit))?
                    }
                    TimeUnit::Nanosecond => {
                        // マイクロ秒より細かい部分は切り捨てて、パンドラの箱に入れる（spec §3.9）
                        if raw.rem_euclid(1_000) != 0 {
                            crate::expr::note(crate::expr::Note::TimestampReadFine, || {
                                format!("{}（ナノ秒の値 {raw}）", crate::date::format_datetime_nanos(raw))
                            });
                        }
                        raw.div_euclid(1_000)
                    }
                })
            }
            ColumnReader::Vector(list, values, n) => {
                if list.is_null(row) {
                    return Ok(Value::Null);
                }
                // 行の区切りは list の位置（切り出した配列でも合うように offset を足す）
                let start = (list.offset() + row) * n;
                Value::Vector(Arc::from(&values.values()[start..start + n]))
            }
            ColumnReader::Other(a) => {
                let s = ScalarValue::try_from_array(a, row)?;
                if s.is_null() { Value::Null } else { Value::Other(Box::new(s)) }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// 書き出し: Value → Arrow の列
// ---------------------------------------------------------------------------

/// 1つの列を行ごとに組み立てる。finish で元の Arrow 型（output_type）に戻す。
///
/// 元の型が狭い整数（Int32 など）のときは、入らない値を黙って NULL にせずエラーにする
/// （Arrow の型変換は入らない値を NULL にするので、append で範囲を調べる）。
pub struct ColumnBuilder {
    /// エラーの表示に使う列の名前
    name: String,
    inner: Inner,
    output_type: DataType,
    /// 元の型が 64ビット整数より狭い整数のときの、入る値の範囲
    int_range: Option<(i64, i64)>,
    /// 元の型が日時のときの単位（値はマイクロ秒で持っているので、書き出すときにこの単位に直す）
    timestamp_unit: TimeUnit,
}

/// 狭い整数の型に入る値の範囲（Int64 などは None）
fn int_range(t: &DataType) -> Option<(i64, i64)> {
    Some(match t {
        DataType::Int8 => (i8::MIN as i64, i8::MAX as i64),
        DataType::Int16 => (i16::MIN as i64, i16::MAX as i64),
        DataType::Int32 => (i32::MIN as i64, i32::MAX as i64),
        DataType::UInt8 => (0, u8::MAX as i64),
        DataType::UInt16 => (0, u16::MAX as i64),
        DataType::UInt32 => (0, u32::MAX as i64),
        DataType::UInt64 => (0, i64::MAX),
        _ => return None,
    })
}

enum Inner {
    Int(Int64Builder),
    Float(Float64Builder),
    Str(StringBuilder),
    /// 出力の型が Utf8View の文字列列（変換のコピーをしないよう、最初から Utf8View で組み立てる）
    StrView(StringViewBuilder),
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Timestamp(Int64Builder),
    /// ベクトル（全部の行の数値を1本に並べたもの・行ごとの NULL でないか・1行の長さ）
    Vector(Vec<f32>, Vec<bool>, usize),
    Other(Vec<ScalarValue>),
}

impl ColumnBuilder {
    pub fn new(name: &str, kind: &Kind, output_type: DataType) -> Self {
        let inner = match kind {
            Kind::Int => Inner::Int(Int64Builder::new()),
            Kind::Float => Inner::Float(Float64Builder::new()),
            Kind::Str if output_type == DataType::Utf8View => Inner::StrView(StringViewBuilder::new()),
            Kind::Str => Inner::Str(StringBuilder::new()),
            Kind::Bool => Inner::Bool(BooleanBuilder::new()),
            Kind::Date => Inner::Date(Date32Builder::new()),
            Kind::Timestamp => Inner::Timestamp(Int64Builder::new()),
            Kind::Vector(n) => Inner::Vector(Vec::new(), Vec::new(), *n),
            Kind::Other(_) => Inner::Other(Vec::new()),
        };
        let int_range = if *kind == Kind::Int { int_range(&output_type) } else { None };
        let timestamp_unit = match &output_type {
            DataType::Timestamp(unit, _) => *unit,
            _ => TimeUnit::Microsecond,
        };
        Self { name: name.to_string(), inner, output_type, int_range, timestamp_unit }
    }

    pub fn append(&mut self, v: &Value) -> Result<()> {
        match (&mut self.inner, v) {
            (Inner::Int(b), Value::Int(x)) => {
                if let Some((min, max)) = self.int_range
                    && (*x < min || *x > max)
                {
                    return Err(DataFusionError::Execution(format!(
                        "列 {} の値 {x} は、列の型 {}（{min}〜{max}）に入りません（桁あふれ）。\
                         新しい変数に入れると 64ビット整数（Int64）で書き出します",
                        self.name, self.output_type
                    )));
                }
                b.append_value(*x)
            }
            (Inner::Float(b), Value::Float(x)) => b.append_value(*x),
            (Inner::Float(b), Value::Int(x)) => b.append_value(*x as f64),
            (Inner::Str(b), Value::Str(x)) => b.append_value(x.as_str()),
            (Inner::StrView(b), Value::Str(x)) => b.append_value(x.as_str()),
            (Inner::Bool(b), Value::Bool(x)) => b.append_value(*x),
            (Inner::Date(b), Value::Date(x)) => b.append_value(*x),
            (Inner::Timestamp(b), Value::Timestamp(x)) => {
                let x = *x;
                let v = match self.timestamp_unit {
                    TimeUnit::Microsecond => x,
                    TimeUnit::Nanosecond => x.checked_mul(1_000).ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "列 {} の値 {} は、列の型 {}（1677-09-21〜2262-04-11）に入りません（桁あふれ）。\
                             新しい変数に入れるとマイクロ秒の日時で書き出します",
                            self.name,
                            crate::date::format_datetime(x),
                            self.output_type
                        ))
                    })?,
                    unit => {
                        // 元の単位より細かい部分は切り捨てて、パンドラの箱に入れる（spec §3.9）
                        let per = 1_000_000 / per_second(unit);
                        if x.rem_euclid(per) != 0 {
                            let name = &self.name;
                            crate::expr::note(crate::expr::Note::TimestampWriteFine, || {
                                format!("{name} = {}（列の単位 {unit:?}）", crate::date::format_datetime(x))
                            });
                        }
                        x.div_euclid(per)
                    }
                };
                b.append_value(v)
            }
            (Inner::Vector(values, valid, n), Value::Vector(x)) => {
                if x.len() != *n {
                    return Err(DataFusionError::Execution(format!(
                        "列 {} はベクトル({n}) ですが、長さ {} のベクトルを書き込もうとしました",
                        self.name,
                        x.len()
                    )));
                }
                values.extend_from_slice(x);
                valid.push(true);
            }
            (Inner::Other(b), Value::Other(x)) => b.push((**x).clone()),
            (inner, v) if v.is_null() => match inner {
                Inner::Int(b) | Inner::Timestamp(b) => b.append_null(),
                Inner::Float(b) => b.append_null(),
                Inner::Str(b) => b.append_null(),
                Inner::StrView(b) => b.append_null(),
                Inner::Bool(b) => b.append_null(),
                Inner::Date(b) => b.append_null(),
                Inner::Vector(values, valid, n) => {
                    values.resize(values.len() + *n, 0.0);
                    valid.push(false);
                }
                Inner::Other(b) => b.push(ScalarValue::try_from(&self.output_type)?),
            },
            (_, v) => {
                return Err(DataFusionError::Internal(format!(
                    "列（{}）に型の合わない値 {v:?} を書き込もうとしました",
                    self.output_type
                )))
            }
        }
        Ok(())
    }

    /// 組み立てた列を取り出す（ビルダーは空に戻る）
    pub fn finish(&mut self) -> Result<ArrayRef> {
        let array: ArrayRef = match &mut self.inner {
            Inner::Int(b) | Inner::Timestamp(b) => Arc::new(b.finish()),
            Inner::Float(b) => Arc::new(b.finish()),
            Inner::Str(b) => Arc::new(b.finish()),
            Inner::StrView(b) => Arc::new(b.finish()),
            Inner::Bool(b) => Arc::new(b.finish()),
            Inner::Date(b) => Arc::new(b.finish()),
            Inner::Vector(values, valid, n) => {
                // 元の列の型（要素の名前など）のまま組み立てる
                let DataType::FixedSizeList(item, _) = &self.output_type else {
                    return Err(DataFusionError::Internal(format!("ベクトルの列の型が {} になっています", self.output_type)));
                };
                let values: ArrayRef = Arc::new(Float32Array::from(std::mem::take(values)));
                let nulls = NullBuffer::from(std::mem::take(valid));
                return Ok(Arc::new(FixedSizeListArray::try_new(item.clone(), *n as i32, values, Some(nulls))?));
            }
            Inner::Other(b) => {
                let values = std::mem::take(b);
                if values.is_empty() {
                    return Ok(new_empty_array(&self.output_type));
                }
                return Ok(ScalarValue::iter_to_array(values)?);
            }
        };
        Ok(cast(&array, &self.output_type)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Int32Array, StringViewArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };

    fn s(v: &str) -> Value {
        Value::Str(SmallStr::from(v))
    }

    #[test]
    fn 短い文字列は直接持ち_長い文字列は共有する() {
        let short = SmallStr::from("C00012345");
        let edge = SmallStr::from("1234567890123456789012"); // ちょうど 22 バイト
        let japanese = SmallStr::from("東京都港区"); // 15 バイト
        let long = SmallStr::from("東京都千代田区丸の内一丁目"); // 39 バイト
        assert!(matches!(short, SmallStr::Inline { .. }));
        assert!(matches!(edge, SmallStr::Inline { .. }));
        assert!(matches!(japanese, SmallStr::Inline { .. }));
        assert!(matches!(long, SmallStr::Shared(_)));
        assert!(matches!(SmallStr::from("12345678901234567890123"), SmallStr::Shared(_)));
        assert_eq!(&*japanese, "東京都港区");
        assert_eq!(&*long, "東京都千代田区丸の内一丁目");
        assert_eq!(&*SmallStr::from(""), "");
    }

    #[test]
    fn 持ち方が違っても中身が同じなら等しく_ハッシュも同じ() {
        use std::collections::hash_map::DefaultHasher;
        let a = SmallStr::from("abc");
        let b = SmallStr::Shared(Arc::from("abc"));
        assert_eq!(a, b);
        let h = |v: &SmallStr| {
            let mut s = DefaultHasher::new();
            v.hash(&mut s);
            s.finish()
        };
        assert_eq!(h(&a), h(&b));
        assert_eq!(SmallStr::from("a").cmp(&SmallStr::Shared(Arc::from("b"))), Ordering::Less);
    }

    #[test]
    fn 値は小さく保つ() {
        // SmallStr は 24 バイト。Other は Box に入れているので、Value 全体も 24 バイト
        //（種類の区別は、SmallStr の長さ欄の使われていない値をコンパイラが流用するので領域を取らない）
        // （PDV への代入・出力のたびに値を動かすので、小さいほど速い）
        assert_eq!(std::mem::size_of::<SmallStr>(), 24);
        assert_eq!(std::mem::size_of::<Value>(), 24);
    }

    #[test]
    fn 並べ替え用の比較_null_は最後() {
        assert_eq!(compare_nulls_last(&Value::Null, &Value::Null), Some(Ordering::Equal));
        assert_eq!(compare_nulls_last(&Value::Null, &s("x")), Some(Ordering::Greater));
        assert_eq!(compare_nulls_last(&Value::Int(-100), &Value::Null), Some(Ordering::Less));
    }

    #[test]
    fn 整数と実数は比較できる_文字列とは比較できない() {
        assert_eq!(compare_non_null(&Value::Int(1), &Value::Float(1.5)), Some(Ordering::Less));
        assert_eq!(compare_non_null(&Value::Int(1), &s("1")), None);
    }

    #[test]
    fn 読み込みと書き出しで元の型に戻る() {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])),
            Arc::new(StringViewArray::from(vec![Some("あ"), Some("い"), None])),
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_000), None, Some(3_000)])),
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_000), None, Some(-1)]).with_timezone("UTC")),
            Arc::new(TimestampSecondArray::from(vec![Some(-86_400), Some(253_402_300_799), None])),
            Arc::new(TimestampNanosecondArray::from(vec![Some(1_000), None, Some(-2_000)])),
        ];
        for array in arrays {
            let kind = Kind::of(array.data_type());
            let reader = ColumnReader::new(&array, &kind).unwrap();
            let mut builder = ColumnBuilder::new("x", &kind, array.data_type().clone());
            for row in 0..array.len() {
                builder.append(&reader.value(row).unwrap()).unwrap();
            }
            let out = builder.finish().unwrap();
            assert_eq!(out.data_type(), array.data_type());
            assert_eq!(&out, &array);
        }
    }

    #[test]
    fn 日時はマイクロ秒にそろえて読む() {
        let ms: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![Some(1_500)]));
        let s: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(253_402_300_799)])); // 9999-12-31 23:59:59
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1_500_000)]));
        let read = |a: &ArrayRef| ColumnReader::new(a, &Kind::of(a.data_type())).unwrap().value(0).unwrap();
        assert_eq!(read(&ms), Value::Timestamp(1_500_000));
        assert_eq!(read(&s), Value::Timestamp(253_402_300_799_000_000));
        assert_eq!(read(&ns), Value::Timestamp(1_500));
        // 単位が違っても同じ種類
        assert_eq!(Kind::of(ms.data_type()), Kind::of(ns.data_type()));
        assert_eq!(Kind::Timestamp.canonical_type(), DataType::Timestamp(TimeUnit::Microsecond, None));
        crate::expr::take_notes();
        // ナノ秒の細かい部分は切り捨ててパンドラの箱へ（負の値は小さい方へ）
        let ns: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![Some(1_001), Some(-1)]));
        let r = ColumnReader::new(&ns, &Kind::Timestamp).unwrap();
        assert_eq!(r.value(0).unwrap(), Value::Timestamp(1));
        assert_eq!(r.value(1).unwrap(), Value::Timestamp(-1));
        let notes = crate::expr::take_notes();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].0, crate::expr::Note::TimestampReadFine);
        assert_eq!(notes[0].1, 2);
        assert_eq!(notes[0].2, "1970-01-01 00:00:00.000001001（ナノ秒の値 1001）");
    }

    #[test]
    fn 日時は元の単位に戻して書く() {
        crate::expr::take_notes();
        let mut b = ColumnBuilder::new("t", &Kind::Timestamp, DataType::Timestamp(TimeUnit::Millisecond, None));
        b.append(&Value::Timestamp(1_500_000)).unwrap();
        b.append(&Value::Timestamp(1_500_999)).unwrap(); // ミリ秒より細かい部分は切り捨て
        let out = b.finish().unwrap();
        assert_eq!(&out, &(Arc::new(TimestampMillisecondArray::from(vec![1_500, 1_500])) as ArrayRef));
        let notes = crate::expr::take_notes();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].0, crate::expr::Note::TimestampWriteFine);
        assert_eq!(notes[0].2, "t = 1970-01-01 00:00:01.500999（列の単位 Millisecond）");
        // ナノ秒の列に入らない日時はエラー
        let mut b = ColumnBuilder::new("t", &Kind::Timestamp, DataType::Timestamp(TimeUnit::Nanosecond, None));
        let e = b.append(&Value::Timestamp(253_402_300_799_000_000)).unwrap_err().to_string();
        assert!(e.contains("列 t の値 9999-12-31 23:59:59 は、列の型 Timestamp(ns)（1677-09-21〜2262-04-11）に入りません"), "{e}");
        // タイムゾーン付きの列は、同じ値のまま元の型に戻す
        let tz = DataType::Timestamp(TimeUnit::Microsecond, Some("Asia/Tokyo".into()));
        let mut b = ColumnBuilder::new("t", &Kind::Timestamp, tz.clone());
        b.append(&Value::Timestamp(7)).unwrap();
        assert_eq!(b.finish().unwrap().data_type(), &tz);
    }

    #[test]
    fn 狭い整数の型に入らない値はエラー() {
        let mut b = ColumnBuilder::new("n", &Kind::Int, DataType::Int32);
        b.append(&Value::Int(i32::MAX as i64)).unwrap();
        b.append(&Value::Int(i32::MIN as i64)).unwrap();
        let e = b.append(&Value::Int(i32::MAX as i64 + 1)).unwrap_err().to_string();
        assert!(e.contains("列 n の値 2147483648 は、列の型 Int32（-2147483648〜2147483647）に入りません"), "{e}");
        let mut u = ColumnBuilder::new("u", &Kind::Int, DataType::UInt8);
        assert!(u.append(&Value::Int(-1)).is_err());
        let mut w = ColumnBuilder::new("w", &Kind::Int, DataType::Int64);
        w.append(&Value::Int(i64::MAX)).unwrap();
    }

    #[test]
    fn キーとしての一致() {
        use std::collections::HashMap;
        let mut m = HashMap::new();
        m.insert(vec![s("C001"), Value::Int(1)], "hit");
        assert_eq!(m.get(&vec![s("C001"), Value::Int(1)]), Some(&"hit"));
        assert_eq!(m.get(&vec![s("C001"), Value::Int(2)]), None);
    }
}
