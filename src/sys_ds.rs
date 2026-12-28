//! システム仮想データセット（`sys` ライブラリ。spec §3A）。
//!
//! エンジンに組み込んである仮想データセット。外の定義（.vds）には頼らず、このファイルだけで完結する。
//! 呼び出しの決まり（key=・where=・rows=・firstrow=・keep=）は、ユーザ仮想データセットと共通で、src/virtual_ds.rs が受け持つ。
//! ここが受け持つのは「何があるか（一覧表）」「列」「行の作り方」だけ。
//!
//! 行の作り方は 3 通り:
//! - 計算で作る（sys.for・sys.dfor・sys.tfor と、さかのぼる sys.desc_dfor・sys.desc_tfor）: 増分 1 つにつき 1 行。rows= で止めるまで続く
//! - ステップの始めに読んでおく（sys.args・sys.env・sys.ds）: 行の数が決まっている
//! - ステップの始めに読んでおく、その2（sys.process・sys.disk）: この PC のプロセスとディスク。同じく行の数が決まっている
//! - 呼び出すたびに読む（sys.dir・sys.file）: 最初の増分で、全部の行を返す
//!
//! 好きなコマンドを動かす口（sys.cmd のようなもの）は作らない（利用者の決定。スクリプトに何でもさせない）。
//! PC の情報は、決まった型の値だけを受け取る種類を、1 つずつ足す
//!
//! 新しく足すときは、SysDs と TABLE に 1 行ずつ足し、columns と、行の作り方（row か SysSource）を書く

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result};

use crate::date;
use crate::value::{Kind, SmallStr, Value};
use crate::virtual_ds::VColumn;

/// システム仮想データセットを置く予約ライブラリ
pub const SYS: &str = "sys";
/// YouTube Data API を読む仮想データセットを置く予約ライブラリ（youtube.comments・youtube.videos。作りは sys と同じで、名前だけが別）
pub const YOUTUBE: &str = "youtube";

/// 組み込みの仮想データセット用の予約ライブラリか（sys・youtube。LIB では定義できない）
pub fn is_builtin_library(name: &str) -> bool {
    name.eq_ignore_ascii_case(SYS) || name.eq_ignore_ascii_case(YOUTUBE)
}

/// システム仮想データセット
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysDs {
    /// sys.for: 引数なし。列は行番号（増分 + 1）。名前は、文の keep= に書いた名前（書かなければ i の1つ）
    For,
    /// sys.dfor: key=(基準日)。列は 基準日・日付・年・月・日・曜日 など。行の細かさ（1日・1週・1か月・四半期・1年ごと）は、文の keep= の列で決まる
    Date,
    /// sys.tfor: key=(基準日時)。列は 基準日時・日時・日付・時・分・秒。行の細かさ（1秒・1分・1時間・1日ごと）は、文の keep= の列で決まる
    Time,
    /// さかのぼる向き（sys.desc_dfor・sys.desc_tfor。行の作り方は、進む向きと同じで、増分の符号だけが逆。base() で進む向きの種類になる）
    DateBackward,
    TimeBackward,
    /// sys.args: 起動時に渡した 名前=値（引数なし。列は name・value。行の数は渡した数で決まる。行は ListVds が持つ）
    Args,
    /// sys.ds: 全部のライブラリの、読めるデータセットの一覧（引数なし。行は ListVds が持つ）
    Datasets,
    /// sys.cols: key=(データセット)。そのデータセット（Parquet）の列を、1つ1行で返す。
    /// 決まった列（dataset・no・name・type・metadata）のほかに、文の keep= に書いた名前が、列のメタデータ（その名前の札の値）の列になる
    Columns,
    /// sys.env: この PC の環境変数（引数なし。列は name・value。行は ListVds が持つ）
    Env,
    /// sys.dir: key=(フォルダ)。そのフォルダの直下のファイルとフォルダを、名前の順に1つ1行で返す（呼び出すたびに、そのときの中身を読む）
    Dir,
    /// sys.file: key=(ファイル)。テキストのファイルを、1行 = 1行で返す（呼び出すたびに読む）
    File,
    /// sys.process: この PC で動いているプロセスの一覧（引数なし。ステップを始めるときの中身）
    Process,
    /// sys.disk: この PC のディスク（ドライブ）の大きさと空き（引数なし。ステップを始めるときの中身）
    Disk,
    /// youtube.comments: key=(動画 ID)。その動画のコメントを、1 件 1 行で返す（最上位のコメントは新しい順。返信は、親のすぐ後ろに古い順）。
    /// 1 つの増分が、YouTube の 1 ページ（最上位のコメント 100 件まで）
    YoutubeComments,
    /// youtube.videos: key=(動画 ID)。その動画の情報（題・再生数など）を 1 行で返す
    YoutubeVideos,
}

/// YouTube の仮想データセットの区分（エディタのツリーの見出し）
pub const YOUTUBE_GROUP: &str = "YouTube Data API";

/// 一覧表: (区分, 名前, 種類)。区分は、エディタのツリーで sys の下を分ける見出し。並びは、ツリーと案内に出す順。
/// 区分が YOUTUBE_GROUP のものは youtube ライブラリ、ほかは sys ライブラリ
const TABLE: &[(&str, &str, SysDs)] = &[
    ("日付・時刻", "dfor", SysDs::Date),
    ("日付・時刻", "tfor", SysDs::Time),
    ("日付・時刻", "desc_dfor", SysDs::DateBackward),
    ("日付・時刻", "desc_tfor", SysDs::TimeBackward),
    ("データ", "for", SysDs::For),
    ("データ", "ds", SysDs::Datasets),
    ("データ", "cols", SysDs::Columns),
    ("システム", "args", SysDs::Args),
    ("システム", "env", SysDs::Env),
    ("システム", "dir", SysDs::Dir),
    ("システム", "file", SysDs::File),
    ("システム", "process", SysDs::Process),
    ("システム", "disk", SysDs::Disk),
    (YOUTUBE_GROUP, "comments", SysDs::YoutubeComments),
    (YOUTUBE_GROUP, "videos", SysDs::YoutubeVideos),
];

/// 一覧表の区分から、ライブラリの名前
fn library_of(group: &str) -> &'static str {
    if group == YOUTUBE_GROUP { YOUTUBE } else { SYS }
}

/// sys ライブラリの全部の名前（sys. を除く。一覧表の順）
pub fn names() -> Vec<String> {
    names_of(SYS)
}

/// 予約ライブラリ lib（sys・youtube）の全部の名前（ライブラリ名を除く。一覧表の順）
pub fn names_of(lib: &str) -> Vec<String> {
    TABLE.iter().filter(|(group, ..)| library_of(group).eq_ignore_ascii_case(lib)).map(|(_, name, _)| name.to_string()).collect()
}

/// 区分と、その中の名前（一覧表の順）。sys の名前は sys. を除いた形、ほかのライブラリの名前は、ライブラリ名を付けた形（youtube.comments）
pub fn groups() -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = Vec::new();
    for (group, name, _) in TABLE {
        let name = if library_of(group) == SYS { name.to_string() } else { format!("{}.{name}", library_of(group)) };
        match out.last_mut() {
            Some((g, names)) if g == group => names.push(name),
            _ => out.push((group.to_string(), vec![name])),
        }
    }
    out
}

/// データセット名が `sys.名前` ならシステム仮想データセットを返す（`sys` 以外のライブラリなら None）。
/// ライブラリ名は大文字小文字を区別しない。データセット名は書いたとおりに扱う。
pub fn resolve_sys(dataset: &str) -> Result<Option<SysDs>> {
    let Some((lib, member)) = dataset.split_once('.') else { return Ok(None) };
    if !is_builtin_library(lib) {
        return Ok(None);
    }
    let member = member.to_lowercase();
    let of_lib = |group: &str| library_of(group).eq_ignore_ascii_case(lib);
    match TABLE.iter().find(|(group, name, _)| of_lib(group) && *name == member) {
        Some((_, _, ds)) => Ok(Some(*ds)),
        None => {
            let all: Vec<String> = TABLE.iter().filter(|(group, ..)| of_lib(group)).map(|(group, name, _)| format!("{}.{name}", library_of(group))).collect();
            Err(DataFusionError::Plan(format!("システム仮想データセット「{dataset}」はありません（使えるのは {} です）", all.join("・"))))
        }
    }
}

impl SysDs {
    /// データセット名（sys.dfor など）
    pub fn name(&self) -> String {
        let (group, name, _) = TABLE.iter().find(|(_, _, ds)| ds == self).expect("一覧表に全部ある");
        format!("{}.{name}", library_of(group))
    }

    /// 進む向きの種類（さかのぼる向きの種類を、同じ作りの進む向きに直す。ほかは、そのまま）
    pub fn base(&self) -> SysDs {
        match self {
            SysDs::DateBackward => SysDs::Date,
            SysDs::TimeBackward => SysDs::Time,
            other => *other,
        }
    }

    /// さかのぼる向きか（向きは、データセットの名前で決まる。sys.desc_dfor など）
    pub fn backward(&self) -> bool {
        self.base() != *self
    }

    /// 計算だけで作るか（日付・時刻と sys.for。中身は書いた文だけで決まり、この PC の中身は入らない）。
    /// ほか（sys.args・sys.env・sys.ds・sys.dir・sys.file・sys.process・sys.disk）は、この PC から読むので、
    /// エディタの「AI に相談」に中身を渡さない（language::sys_steps）。新しく足した種類は、ここに書かないかぎり、渡さない側になる
    pub fn calculated(&self) -> bool {
        matches!(self.base(), SysDs::For | SysDs::Date | SysDs::Time)
    }

    /// 文の keep= で、返す行が変わるか（エディタで keep の欄を出す）。返すのは、その欄に初めに入れておく名前
    pub fn keep_default(&self) -> Option<&'static str> {
        match self.base() {
            SysDs::For => Some(FOR_DEFAULT),
            SysDs::Date => Some("日付"),
            SysDs::Time => Some("時"),
            _ => None,
        }
    }

    /// keep= に書ける名前が決まっているもの（日付・時刻の細かさの列）は、その名前の並び（エディタが、一覧から選ぶ欄にする）。ほかは空
    pub fn keep_choices(&self) -> Vec<String> {
        match self.base() {
            // 先頭の列は、key= の引数（基準日・基準日時）
            SysDs::Date | SysDs::Time => self.base().columns().into_iter().skip(1).map(|c| c.name).collect(),
            _ => Vec::new(),
        }
    }

    /// keep= に、細かさの列を 1 つ書かないと読めないもの（日付・時刻）の、初めの列（エディタが文を作るときに書く）
    pub fn required_keep(&self) -> Option<&'static str> {
        match self.base() {
            SysDs::Date | SysDs::Time => self.keep_default(),
            _ => None,
        }
    }

    /// 列の名前を、文の keep= で自由に決められるか（sys.for。どの列も行番号なので、名前は何でもよい）
    pub fn free_columns(&self) -> bool {
        matches!(self.base(), SysDs::For)
    }

    /// 1つの増分が必ず1行か（where= が無ければ、firstrow= 行目を直接作れる）。sys.dir・sys.file は、最初の増分で全部の行を返す
    pub fn one_row_per_step(&self) -> bool {
        !matches!(self.base(), SysDs::Dir | SysDs::File | SysDs::Columns | SysDs::YoutubeComments | SysDs::YoutubeVideos)
    }

    /// 行の数が決まっているか（rows= を書かなければ全部の行を返す）。ほかは、rows= で止めるまで行を作り続ける
    pub fn finite(&self) -> bool {
        matches!(self.base(), SysDs::Args | SysDs::Datasets | SysDs::Env | SysDs::Dir | SysDs::File | SysDs::Process | SysDs::Disk | SysDs::Columns | SysDs::YoutubeComments | SysDs::YoutubeVideos)
    }

    /// 結果の列（先頭の n_args 列が key= の引数）
    pub fn columns(&self) -> Vec<VColumn> {
        let col = |name: &str, data_type| VColumn { name: name.into(), data_type };
        match self.base() {
            // base() は、さかのぼる向きの種類を返さない
            SysDs::DateBackward | SysDs::TimeBackward => Vec::new(),
            // keep= を書かないときの列。keep= を書けば、その名前の列になる（SysSource::with_keep）
            SysDs::For => vec![col(FOR_DEFAULT, DataType::Int64)],
            SysDs::Args | SysDs::Env => vec![col("name", DataType::Utf8), col("value", DataType::Utf8)],
            SysDs::Datasets => vec![
                col("library", DataType::Utf8),
                col("name", DataType::Utf8),
                col("dataset", DataType::Utf8),
                col("modified", Kind::Timestamp.canonical_type()),
                col("size", DataType::Int64),
            ],
            SysDs::Dir => vec![
                col("dir", DataType::Utf8),
                col("name", DataType::Utf8),
                col("path", DataType::Utf8),
                col("is_dir", DataType::Boolean),
                col("size", DataType::Int64),
                col("modified", Kind::Timestamp.canonical_type()),
            ],
            // 決まった列。文の keep= に書いたほかの名前は、列のメタデータの列になる（SysSource::columns）
            SysDs::Columns => vec![
                col("dataset", DataType::Utf8),
                col("no", DataType::Int64),
                col("name", DataType::Utf8),
                col("type", DataType::Utf8),
                col("metadata", DataType::Utf8),
            ],
            SysDs::File => vec![col("file", DataType::Utf8), col("line_no", DataType::Int64), col("line", DataType::Utf8)],
            SysDs::Process => vec![
                col("pid", DataType::Int64),
                col("parent_pid", DataType::Int64),
                col("name", DataType::Utf8),
                col("memory", DataType::Int64),
                col("started", Kind::Timestamp.canonical_type()),
                col("path", DataType::Utf8),
            ],
            SysDs::Disk => vec![
                col("mount", DataType::Utf8),
                col("name", DataType::Utf8),
                col("file_system", DataType::Utf8),
                col("total", DataType::Int64),
                col("free", DataType::Int64),
                col("removable", DataType::Boolean),
            ],
            // 並びは youtube::comment_row と同じ。日時は、この PC の時刻
            SysDs::YoutubeComments => vec![
                col("video_id", DataType::Utf8),
                col("comment_id", DataType::Utf8),
                col("parent_id", DataType::Utf8),
                col("text", DataType::Utf8),
                col("author", DataType::Utf8),
                col("author_channel_id", DataType::Utf8),
                col("like_count", DataType::Int64),
                col("reply_count", DataType::Int64),
                col("published_at", Kind::Timestamp.canonical_type()),
                col("updated_at", Kind::Timestamp.canonical_type()),
            ],
            // 並びは youtube::video_row と同じ
            SysDs::YoutubeVideos => vec![
                col("video_id", DataType::Utf8),
                col("title", DataType::Utf8),
                col("description", DataType::Utf8),
                col("channel_id", DataType::Utf8),
                col("channel_title", DataType::Utf8),
                col("published_at", Kind::Timestamp.canonical_type()),
                col("category_id", DataType::Utf8),
                col("tags", DataType::Utf8),
                col("duration", DataType::Int64),
                col("live", DataType::Utf8),
                col("view_count", DataType::Int64),
                col("like_count", DataType::Int64),
                col("comment_count", DataType::Int64),
                col("privacy", DataType::Utf8),
                col("live_start", Kind::Timestamp.canonical_type()),
                col("live_end", Kind::Timestamp.canonical_type()),
                col("live_chat_id", DataType::Utf8),
            ],
            // 列は、細かさ 1 つにつき 1 つ（その区切りの始めの日時）。文の keep= に、どれか 1 つを書く
            SysDs::Time => vec![
                col("基準日時", Kind::Timestamp.canonical_type()),
                col("時", Kind::Timestamp.canonical_type()),
                col("分", Kind::Timestamp.canonical_type()),
                col("秒", Kind::Timestamp.canonical_type()),
            ],
            // 列は、細かさ 1 つにつき 1 つ（その区切りの最初の日）。文の keep= に、どれか 1 つを書く
            SysDs::Date => vec![
                col("基準日", DataType::Date32),
                col("日付", DataType::Date32),
                col("週", DataType::Date32),
                col("月", DataType::Date32),
                col("四半期", DataType::Date32),
                col("年", DataType::Date32),
            ],
        }
    }

    /// key= の引数の数
    pub fn n_args(&self) -> usize {
        match self.base() {
            SysDs::For | SysDs::Args | SysDs::Datasets | SysDs::Env | SysDs::Process | SysDs::Disk => 0,
            _ => 1,
        }
    }

    /// 行の細かさの初め（keep= に、細かさの決まる列が無いとき）
    fn default_unit(&self) -> Unit {
        match self.base() {
            SysDs::Time => Unit::Second,
            _ => Unit::Day,
        }
    }

    /// 増分 step の行（引数の列を含む全列）。unit は行の細かさ（日付・時刻だけ）。型の範囲を超えるなら None（そこで終わり）
    fn row(&self, args: &[Value], step: u64, desc: bool, unit: Unit) -> Option<Vec<Value>> {
        // 符号つきの増分（さかのぼる向きなら負）
        let step = i64::try_from(step).ok()?.checked_mul(if desc { -1 } else { 1 })?;
        match (*self, args.first()) {
            (SysDs::For, _) => Some(vec![Value::Int(step.checked_add(1)?)]),
            // 計算では作らない（行は SysSource が、ステップの始めか呼び出しのときに読む）
            (SysDs::Args | SysDs::Datasets | SysDs::Env | SysDs::Dir | SysDs::File | SysDs::Process | SysDs::Disk | SysDs::Columns | SysDs::YoutubeComments | SysDs::YoutubeVideos, _) => None,
            (SysDs::Date, Some(Value::Date(base))) => date_row(*base, step, unit),
            (SysDs::Time, Some(Value::Timestamp(base))) => time_row(*base, step, unit),
            _ => unreachable!("組み込みの引数の型はコンパイル時に確かめている"),
        }
    }
}

/// sys.for で keep= を書かないときの列の名前
const FOR_DEFAULT: &str = "i";

/// sys.dfor・sys.tfor の行の細かさ（細かい順。秒・分・時は sys.t_* だけ、週より粗いものは sys.d_* だけ）
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Unit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    /// 列の名前 → 細かさ（列は、細かさ 1 つにつき 1 つ）。基準日や、知らない名前は None
    fn of(column: &str) -> Option<Unit> {
        Some(match column {
            "秒" => Unit::Second,
            "分" => Unit::Minute,
            "時" => Unit::Hour,
            "日付" => Unit::Day,
            "週" => Unit::Week,
            "月" => Unit::Month,
            "四半期" => Unit::Quarter,
            "年" => Unit::Year,
            _ => return None,
        })
    }

    /// 列の名前
    fn column(&self) -> &'static str {
        match self {
            Unit::Second => "秒",
            Unit::Minute => "分",
            Unit::Hour => "時",
            Unit::Day => "日付",
            Unit::Week => "週",
            Unit::Month => "月",
            Unit::Quarter => "四半期",
            Unit::Year => "年",
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Unit::Second => "1秒ごと",
            Unit::Minute => "1分ごと",
            Unit::Hour => "1時間ごと",
            Unit::Day => "1日ごと",
            Unit::Week => "1週ごと",
            Unit::Month => "1か月ごと",
            Unit::Quarter => "四半期ごと",
            Unit::Year => "1年ごと",
        }
    }
}

/// sys.dfor の行: 基準日を含む区切り（日・週・月・四半期・年）から、符号つきの増分 step だけ進んだ区切りの最初の日
/// （週は月曜始まり）。その細かさの列だけに値が入る。型の範囲を超えるなら None
fn date_row(base: i32, step: i64, unit: Unit) -> Option<Vec<Value>> {
    let by = match unit {
        Unit::Week => date::Unit::Week,
        Unit::Month => date::Unit::Month,
        Unit::Quarter => date::Unit::Quarter,
        Unit::Year => date::Unit::Year,
        _ => date::Unit::Day,
    };
    let d = date::unit_start(by, base, step)?;
    let mut row = vec![Value::Date(base)];
    row.extend([Unit::Day, Unit::Week, Unit::Month, Unit::Quarter, Unit::Year].map(|u| if u == unit { Value::Date(d) } else { Value::Null }));
    Some(row)
}

/// sys.tfor の行: 基準日時を含む区切り（秒・分・時）から、符号つきの増分 step だけ進んだ区切りの始め（基準日時を区切りにそろえて（切り捨て）から進める。spec §3A.4）。
/// その細かさの列だけに値が入る。型の範囲を超えるなら None
fn time_row(base: i64, step: i64, unit: Unit) -> Option<Vec<Value>> {
    // 1増分の幅（マイクロ秒）
    let width: i64 = match unit {
        Unit::Hour => 3_600_000_000,
        Unit::Minute => 60_000_000,
        _ => 1_000_000,
    };
    let t = base.div_euclid(width).checked_mul(width)?.checked_add(step.checked_mul(width)?)?;
    // 日付に直せない日時（型の端）は、作らない
    date::datetime_date(t)?;
    let mut row = vec![Value::Timestamp(base)];
    row.extend([Unit::Hour, Unit::Minute, Unit::Second].map(|u| if u == unit { Value::Timestamp(t) } else { Value::Null }));
    Some(row)
}

/// バインド変数1つの、ステップを始めるときの姿（デバッガが、止まった所で見せる）
#[derive(Debug, Clone, PartialEq)]
pub struct BindRow {
    pub name: String,
    /// 値の型（初期値で決まり、変わらない）
    pub data_type: DataType,
    /// データセット型か（値は ライブラリ名.データセット名 の文字列）
    pub dataset: bool,
    /// 今の値（空になっていれば 0 個）
    pub values: Arc<Vec<Value>>,
}

/// バインド変数の版1つ（全部の変数をまとめた姿。デバッガが「いつから今の値か」を見せるのに使う）。版 1 は宣言の初期値で、バインド変数を変えたステップが終わるたびに1つ増える
#[derive(Debug, Clone, PartialEq)]
pub struct BindVersion {
    /// その版を作ったステップの STREAM の行（版 1 = 宣言 は None）
    pub line: Option<usize>,
    pub rows: Arc<Vec<BindRow>>,
}

/// 値を、人が読む文字にする（デバッガの、バインド変数の表示。文字列はそのまま、日付は 2026-12-25 の形）
pub(crate) fn value_text(v: &Value) -> Value {
    Value::Str(SmallStr::from(
        match v {
            Value::Null => return Value::Null,
            Value::Str(s) => s.as_str().to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => f.to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Date(d) => date::format_ymd(*d),
            Value::Timestamp(t) => date::format_datetime(*t),
            other => crate::pandora::show_value(other),
        }
        .as_str(),
    ))
}

/// 画面に渡す、バインド変数の値の数の上限
const SHOWN_VALUES: usize = 1000;

/// バインド変数の値を、画面に渡す文字にする。多いときは、初めの SHOWN_VALUES 個と、全部の数だけにする
pub(crate) fn bind_texts(values: &[Value]) -> Vec<String> {
    let text = |v: &Value| if let Value::Str(s) = value_text(v) { s.as_str().to_string() } else { "NULL".to_string() };
    let mut out: Vec<String> = values.iter().take(SHOWN_VALUES).map(text).collect();
    if values.len() > SHOWN_VALUES {
        out.push(format!("…（全部で {} 個）", values.len()));
    }
    out
}

/// デバッガに出す、データセット型（リファレンス 10.4）の名前。中では「文字列＋データセットの印」で持つが、見せるときは 1 つの型として出す
pub const BIND_DATASET_TYPE: &str = "データセット";

/// システム仮想データセットの実体（種類と、読んでおいた行）
#[derive(Debug, Clone)]
pub struct SysSource {
    pub ds: SysDs,
    /// ステップの始めに読んでおいた行（sys.args・sys.env・sys.ds。列は columns の並び）。ほかは None
    fixed: Option<Arc<Vec<Vec<Value>>>>,
    /// 文が keep= で名指しした列の名前（with_keep）。sys.for は、どれも行番号で、空なら決まった列（i）。
    /// sys.cols は、決まった列に無い名前で、列のメタデータ（その名前の札の値）の列になる
    extra: Vec<String>,
    /// ステップの始めに調べておいた、Parquet のデータセットの場所（sys.cols だけ。名前は小文字の ライブラリ.データセット）
    paths: Option<Arc<Vec<(String, std::path::PathBuf)>>>,
    /// 文が key=(値 -> 名前) で付けた、鍵の列の名前（鍵が 1 つの種類だけ）。None なら、決まった名前（基準日 など）
    arg_name: Option<String>,
    /// 行の細かさ（sys.dfor だけ。文の keep= に書いた列のうち、いちばん細かいもの）
    unit: Unit,
    /// youtube.comments の「次のページの印」（(動かしているスレッド, 動画 ID) → (次の増分, 印)）。
    /// 増分 0 が最初のページで、増分は 1 ずつ進む（rows= に届いたら、そこで呼ばれなくなり、残りのページは読まない）
    pages: Arc<std::sync::Mutex<std::collections::HashMap<(std::thread::ThreadId, String), (u64, String)>>>,
}

impl PartialEq for SysSource {
    fn eq(&self, other: &Self) -> bool {
        self.ds == other.ds
            && self.extra == other.extra
            && self.arg_name == other.arg_name
            && self.unit == other.unit
            && match (&self.fixed, &other.fixed) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
    }
}

impl SysSource {
    /// 行を読んでおかない実体（コンパイルとエディタ用。列と引数が分かればよいとき）
    pub fn plain(ds: SysDs) -> Self {
        SysSource { ds, fixed: None, extra: Vec::new(), paths: None, arg_name: None, unit: ds.default_unit(), pages: Default::default() }
    }

    /// 文 1 つ分の実体にする: 列の名前を自由に決められる種類（sys.for）は、keep= に書いた名前が、そのまま列になる
    /// （`STREAM sys.for keep=x rows=3;` なら、x という行番号の列ができる。keep= が無ければ i の1つ）。ほかの種類は、そのまま
    pub fn with_keep(mut self, keep: &[String]) -> Self {
        if self.ds.free_columns() {
            for name in keep {
                if !self.extra.contains(name) {
                    self.extra.push(name.clone());
                }
            }
        }
        if self.ds == SysDs::Columns {
            // 決まった列に無い名前は、列のメタデータの列（鍵の列に付けた名前は、後で決まるので、ここでは数えない）
            let fixed = self.ds.columns();
            for name in keep {
                if !fixed.iter().any(|c| c.name == *name) && !self.extra.contains(name) {
                    self.extra.push(name.clone());
                }
            }
        }
        self
    }

    /// 文 1 つ分の実体にする（文の書き方を見て、列や向きを決める）。
    /// - keep: keep= の列の名前（with_keep）
    /// - key_names: key=(値 -> 名前) の名前。鍵が 1 つの種類で、名前がどの列とも違えば、それを鍵の列の名前にする
    ///   （`key=('2026-12-24'd -> 営業日)` なら、基準日の列が「営業日」という名前になる）
    /// - where_columns: where= の中に書いた名前（sys.dfor で、keep= の列より細かい列を確かめる）
    pub fn with_statement(self, keep: &[String], key_names: &[String], where_columns: &[String]) -> std::result::Result<Self, String> {
        let mut s = self.with_keep(keep);
        if matches!(s.ds.base(), SysDs::Date | SysDs::Time) {
            // 行の細かさ = keep= に書いた、細かさの列（1 つだけ書ける。値は、その区切りの始め）
            let names: Vec<&'static str> = s.ds.columns().iter().skip(1).filter_map(|c| Unit::of(&c.name)).map(|u| u.column()).collect();
            let units: Vec<&String> = keep.iter().filter(|c| names.contains(&c.as_str())).collect();
            let [column] = units[..] else {
                return Err(format!(
                    "keep= には、細かさの列を 1 つだけ書いてください（{} のどれか。例: keep={} なら、{}の行で、値はその区切りの始めです）",
                    names.join("・"),
                    names[0],
                    Unit::of(names[0]).map_or("", |u| u.label())
                ));
            };
            s.unit = Unit::of(column).expect("細かさの列");
            // where= に書ける列は、keep= に書いた列だけ（ほかの細かさの列は、値が無い）
            if let Some(other) = where_columns.iter().find(|c| names.contains(&c.as_str()) && c != &column) {
                return Err(format!("where= に、列「{other}」は書けません（書けるのは、keep= に書いた列「{column}」だけです。行は「{column}」の細かさで作ります）"));
            }
        }
        if let [name] = key_names {
            if s.ds.n_args() == 1 && !s.ds.columns().iter().any(|c| c.name == *name) {
                s.arg_name = Some(name.clone());
                // 鍵の列に付けた名前は、メタデータの列ではない
                if s.ds == SysDs::Columns {
                    s.extra.retain(|e| e != name);
                }
            }
        }
        Ok(s)
    }

    /// 結果の列（先頭の n_args 列が key= の引数）。文が列を名指ししていれば（sys.for）、その列だけ
    pub fn columns(&self) -> Vec<VColumn> {
        if self.extra.is_empty() || self.ds == SysDs::Columns {
            let mut columns = self.ds.columns();
            if let (Some(name), Some(first)) = (&self.arg_name, columns.first_mut()) {
                first.name = name.clone();
            }
            // sys.cols: keep= に書いた、列のメタデータの列（文字列）
            columns.extend(self.extra.iter().map(|name| VColumn { name: name.clone(), data_type: DataType::Utf8 }));
            return columns;
        }
        self.extra.iter().map(|name| VColumn { name: name.clone(), data_type: DataType::Int64 }).collect()
    }

    /// ステップを始めるときの実体。sys.args・sys.env・sys.ds は、ここで行を読んでおく（ステップの間は変わらない）。
    /// args は起動時に渡した (名前, 値)
    pub fn at_step_start(ds: SysDs, args: &[(String, String)], libs: &crate::library::Libraries) -> Result<Self> {
        let fixed = match ds {
            SysDs::Args => Some(args_rows(args)),
            SysDs::Env => Some(env_rows()),
            SysDs::Datasets => Some(datasets_rows(libs)?),
            SysDs::Process => Some(process_rows().map_err(DataFusionError::Execution)?),
            SysDs::Disk => Some(disk_rows().map_err(DataFusionError::Execution)?),
            _ => None,
        };
        // sys.cols: 読めるデータセットのうち、Parquet のものの場所を調べておく
        let paths = match ds {
            SysDs::Columns => Some(Arc::new(
                libs.datasets()?
                    .into_iter()
                    .filter_map(|(lib, name, ..)| {
                        let full = format!("{lib}.{name}");
                        match libs.resolve_input(&full) {
                            Ok(crate::library::Member::Parquet(path)) => Some((full.to_lowercase(), path)),
                            _ => None,
                        }
                    })
                    .collect(),
            )),
            _ => None,
        };
        Ok(SysSource { ds, fixed: fixed.map(Arc::new), extra: Vec::new(), paths, arg_name: None, unit: ds.default_unit(), pages: Default::default() })
    }

    /// 増分 step の行を out に足す。足したら true、もう行が無ければ false。
    /// 読めなかったとき（sys.dir のフォルダが無い、など）は、わけを返す（呼ぶ側が 0 行にして、パンドラの箱に入れる）
    pub fn generate(&self, args: &[Value], step: u64, out: &mut Vec<Vec<Value>>) -> std::result::Result<bool, String> {
        if let Some(rows) = &self.fixed {
            return Ok(match usize::try_from(step).ok().and_then(|i| rows.get(i)) {
                Some(row) => {
                    out.push(row.clone());
                    true
                }
                None => false,
            });
        }
        if self.ds == SysDs::Dir {
            // 最初の増分で、フォルダの中身を全部の行にして渡す
            return match (step, args.first()) {
                (0, Some(Value::Str(dir))) => {
                    out.extend(dir_rows(dir.as_str())?);
                    Ok(true)
                }
                _ => Ok(false),
            };
        }
        if self.ds == SysDs::Columns {
            // 最初の増分で、そのデータセットの列を全部渡す
            return match (step, args.first()) {
                (0, Some(Value::Str(dataset))) => {
                    let name = dataset.as_str();
                    // ライブラリ名の無い名前は work
                    let full = if name.contains('.') { name.to_lowercase() } else { format!("{}.{}", crate::library::WORK, name.to_lowercase()) };
                    let path = self.paths.as_ref().and_then(|paths| paths.iter().find(|(n, _)| *n == full)).map(|(_, p)| p);
                    let path = path.ok_or("Parquet のデータセットがありません（見られるのは、ステップを始めるときにある、手元の Parquet のデータセットです）")?;
                    out.extend(column_rows(path, name, &self.extra)?);
                    Ok(true)
                }
                _ => Ok(false),
            };
        }
        if self.ds == SysDs::YoutubeVideos {
            // 最初の増分で、その動画の 1 行を渡す
            return match (step, args.first()) {
                (0, Some(Value::Str(video))) => {
                    crate::youtube::video(video.as_str(), out)?;
                    Ok(true)
                }
                _ => Ok(false),
            };
        }
        if self.ds == SysDs::YoutubeComments {
            // 増分 1 つが 1 ページ。前のページが返した印で、続きを読む
            let Some(Value::Str(video)) = args.first() else { return Ok(false) };
            let slot = (std::thread::current().id(), video.as_str().to_string());
            let token = match step {
                0 => None,
                _ => match self.pages.lock().unwrap().remove(&slot) {
                    Some((next, token)) if next == step => Some(token),
                    _ => return Ok(false), // 前のページが最後だった
                },
            };
            if step == 0 {
                self.pages.lock().unwrap().remove(&slot);
            }
            if let Some(next) = crate::youtube::comments_page(video.as_str(), token.as_deref(), out)? {
                self.pages.lock().unwrap().insert(slot, (step + 1, next));
            }
            return Ok(true);
        }
        if self.ds == SysDs::File {
            // 最初の増分で、ファイルの行を全部渡す
            return match (step, args.first()) {
                (0, Some(Value::Str(file))) => {
                    out.extend(file_rows(file.as_str())?);
                    Ok(true)
                }
                _ => Ok(false),
            };
        }
        Ok(match self.ds.base().row(args, step, self.ds.backward(), self.unit) {
            Some(mut row) => {
                // 文が名指しした列（sys.for）も、同じ行番号
                if !self.extra.is_empty() {
                    let n = row[0].clone();
                    row.resize(self.extra.len(), n);
                }
                out.push(row);
                true
            }
            None => false,
        })
    }
}

/// sys.args: 起動時に渡した (名前, 値) を、渡した順に1行ずつ返す
fn args_rows(args: &[(String, String)]) -> Vec<Vec<Value>> {
    let text = |s: &String| Value::Str(SmallStr::from(s.as_str()));
    args.iter().map(|(n, v)| vec![text(n), text(v)]).collect()
}

/// sys.env: この PC の環境変数を、名前の順に1行ずつ返す（ステップを始めるときの中身。文字にできない所は置き換えの印になる）
fn env_rows() -> Vec<Vec<Value>> {
    let text = |s: &std::ffi::OsStr| Value::Str(SmallStr::from(s.to_string_lossy().as_ref()));
    let mut vars: Vec<(std::ffi::OsString, std::ffi::OsString)> = std::env::vars_os().collect();
    vars.sort_by_key(|(name, _)| name.to_string_lossy().to_lowercase());
    vars.iter().map(|(n, v)| vec![text(n), text(v)]).collect()
}

/// sys.ds: 全部のライブラリの、読めるデータセットを1つ1行で返す（ステップを始めるときの中身）
fn datasets_rows(libs: &crate::library::Libraries) -> Result<Vec<Vec<Value>>> {
    let text = |s: &str| Value::Str(SmallStr::from(s));
    Ok(libs
        .datasets()?
        .into_iter()
        .map(|(lib, name, modified, size)| {
            vec![
                text(&lib),
                text(&name),
                text(&format!("{lib}.{name}")),
                modified.map_or(Value::Null, Value::Timestamp),
                size.and_then(|s| i64::try_from(s).ok()).map_or(Value::Null, Value::Int),
            ]
        })
        .collect())
}

/// sys.dir: フォルダ dir の直下のファイルとフォルダを、名前の順に1つ1行で返す（列は SysDs::Dir の columns の並び）。
/// 相対パスは、実行したときの作業フォルダが基準。フォルダが無い・読めないときは、わけを返す
pub fn dir_rows(dir: &str) -> std::result::Result<Vec<Vec<Value>>, String> {
    let text = |s: &str| Value::Str(SmallStr::from(s));
    let folder = std::path::Path::new(dir);
    let entries = std::fs::read_dir(folder).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => "フォルダがありません".to_string(),
        _ if folder.is_file() => "フォルダではなく、ファイルです".to_string(),
        _ => format!("フォルダを読めません（{e}）"),
    })?;
    let mut rows: Vec<(String, String, Vec<Value>)> = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else { continue };
        let name = entry.file_name().to_string_lossy().into_owned();
        // リンクは、指している先で見る（切れたリンクは、大きさも日時も NULL のファイル）
        let meta = std::fs::metadata(entry.path()).ok();
        let is_dir = meta.as_ref().is_some_and(|m| m.is_dir());
        let size = meta.as_ref().filter(|m| m.is_file()).and_then(|m| i64::try_from(m.len()).ok());
        let modified = meta
            .as_ref()
            .and_then(|m| m.modified().ok())
            .map(|t| chrono::DateTime::<chrono::Local>::from(t).naive_local().and_utc().timestamp_micros());
        let row = vec![
            text(dir),
            text(&name),
            text(&entry.path().to_string_lossy()),
            Value::Bool(is_dir),
            size.map_or(Value::Null, Value::Int),
            modified.map_or(Value::Null, Value::Timestamp),
        ];
        rows.push((name.to_lowercase(), name, row));
    }
    // 名前の順（大文字・小文字は区別しない。同じなら、書いたとおりの名前の順）
    rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    Ok(rows.into_iter().map(|(_, _, row)| row).collect())
}

/// 札の名前（列のメタデータの名前）を、変数の名前として書ける形にしたもの: 英数字と _ のほかの文字を _ にする
/// （`yosegi:vector.model` → `yosegi_vector_model`。スクリプトの名前には : や . を書けないため）
pub fn meta_name(key: &str) -> String {
    key.chars().map(|c| if c.is_alphanumeric() || c == '_' { c } else { '_' }).collect()
}

/// sys.cols: Parquet のファイル path の列を、並びの順に1つ1行で返す（dataset・no・name・type・metadata と、extra の名前のメタデータの値）。
/// metadata は、その列の札の全部を「名前=値」にして、名前の順に「; 」でつないだ文字（札が無ければ NULL。どんな札があるかを見るため）。
/// extra の名前は、札の名前そのものか、meta_name で直した形で探す。その札が無い列は NULL
pub fn column_rows(path: &std::path::Path, dataset: &str, extra: &[String]) -> std::result::Result<Vec<Vec<Value>>, String> {
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    let text = |s: &str| Value::Str(SmallStr::from(s));
    let failed = |e: &dyn std::fmt::Display| format!("ファイルを読めません（{e}）");
    let reader = SerializedFileReader::new(crate::append::Readable::open(path).map_err(|e| failed(&e))?).map_err(|e| failed(&e))?;
    let meta = reader.metadata().file_metadata();
    let schema = datafusion::parquet::arrow::parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata()).map_err(|e| failed(&e))?;
    Ok(schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let mut tags: Vec<(&String, &String)> = f.metadata().iter().collect();
            tags.sort();
            let all = tags.iter().map(|(key, value)| format!("{key}={value}")).collect::<Vec<_>>().join("; ");
            let all = if tags.is_empty() { Value::Null } else { text(&all) };
            let mut row = vec![text(dataset), Value::Int(i as i64 + 1), text(f.name()), text(&Kind::of(f.data_type()).label()), all];
            row.extend(extra.iter().map(|name| {
                let found = f.metadata().get(name).or_else(|| f.metadata().iter().find(|(key, _)| meta_name(key) == *name).map(|(_, v)| v));
                found.map_or(Value::Null, |v| text(v))
            }));
            row
        })
        .collect())
}

/// sys.file で読めるファイルの大きさの上限（バイト）。行は全部メモリに載せるので、大きすぎるファイルは読まない
pub const FILE_LIMIT: u64 = 512 * 1024 * 1024;

/// sys.file: テキストのファイル file を、1行 = 1行で返す（列は SysDs::File の columns の並び。行番号は 1 から）。
/// 文字コードは、頭に印（BOM）があればそれ（UTF-8・UTF-16）、無ければ UTF-8、UTF-8 として読めなければ Shift_JIS。
/// 行の区切り（LF・CRLF）は行に入れない。相対パスは、実行したときの作業フォルダが基準。無い・読めないときは、わけを返す
pub fn file_rows(file: &str) -> std::result::Result<Vec<Vec<Value>>, String> {
    let path = std::path::Path::new(file);
    let meta = std::fs::metadata(path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => "ファイルがありません".to_string(),
        _ => format!("ファイルを読めません（{e}）"),
    })?;
    if meta.is_dir() {
        return Err("ファイルではなく、フォルダです".to_string());
    }
    if meta.len() > FILE_LIMIT {
        return Err(format!("ファイルが大きすぎます（{} バイト。sys.file で読めるのは {} MB まで）", meta.len(), FILE_LIMIT / 1024 / 1024));
    }
    let bytes = std::fs::read(path).map_err(|e| format!("ファイルを読めません（{e}）"))?;
    let text: std::borrow::Cow<str> = match encoding_rs::Encoding::for_bom(&bytes) {
        Some((encoding, bom)) => encoding.decode_without_bom_handling(&bytes[bom..]).0,
        None => match std::str::from_utf8(&bytes) {
            Ok(text) => text.into(),
            Err(_) => encoding_rs::SHIFT_JIS.decode_without_bom_handling(&bytes).0,
        },
    };
    let name = Value::Str(SmallStr::from(file));
    Ok(text
        .lines()
        .enumerate()
        .map(|(i, line)| vec![name.clone(), Value::Int(i as i64 + 1), Value::Str(SmallStr::from(line))])
        .collect())
}

/// この PC の時刻にした日時（1970 年からの秒 → マイクロ秒。sys.dir の modified と同じ表し方）
fn local_micros(secs: u64) -> Option<i64> {
    let utc = chrono::DateTime::from_timestamp(i64::try_from(secs).ok()?, 0)?;
    Some(utc.with_timezone(&chrono::Local).naive_local().and_utc().timestamp_micros())
}

/// sys.process: この PC で動いているプロセスを、番号（pid）の順に1つ1行で返す（列は SysDs::Process の columns の並び）。
/// ほかの利用者のプロセスなど、見られない項目は NULL
pub fn process_rows() -> std::result::Result<Vec<Vec<Value>>, String> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
    let text = |s: &str| Value::Str(SmallStr::from(s));
    let mut system = System::new().map_err(|e| format!("sys.process: プロセスの一覧を読めません（{e}）"))?;
    system.refresh_processes_specifics(ProcessesToUpdate::All, true, ProcessRefreshKind::nothing().with_memory().with_exe(UpdateKind::OnlyIfNotSet));
    let mut rows: Vec<(u32, Vec<Value>)> = system
        .processes()
        .iter()
        .map(|(pid, p)| {
            let pid = pid.as_u32();
            let row = vec![
                Value::Int(pid as i64),
                p.parent().map_or(Value::Null, |parent| Value::Int(parent.as_u32() as i64)),
                text(&p.name().to_string_lossy()),
                i64::try_from(p.memory()).map_or(Value::Null, Value::Int),
                Some(p.start_time()).filter(|s| *s > 0).and_then(local_micros).map_or(Value::Null, Value::Timestamp),
                p.exe().map_or(Value::Null, |exe| text(&exe.to_string_lossy())),
            ];
            (pid, row)
        })
        .collect();
    rows.sort_by_key(|(pid, _)| *pid);
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

/// sys.disk: この PC のディスク（ドライブ）を、場所（mount）の順に1つ1行で返す（列は SysDs::Disk の columns の並び）
pub fn disk_rows() -> std::result::Result<Vec<Vec<Value>>, String> {
    let text = |s: &std::ffi::OsStr| Value::Str(SmallStr::from(s.to_string_lossy().as_ref()));
    let size = |n: u64| i64::try_from(n).map_or(Value::Null, Value::Int);
    let disks = sysinfo::Disks::new_with_refreshed_list().map_err(|e| format!("sys.disk: ディスクの一覧を読めません（{e}）"))?;
    let mut rows: Vec<(String, Vec<Value>)> = disks
        .iter()
        .map(|d| {
            let mount = d.mount_point().to_string_lossy().into_owned();
            let row = vec![
                Value::Str(SmallStr::from(mount.as_str())),
                text(d.name()),
                text(d.file_system()),
                size(d.total_space()),
                size(d.available_space()),
                Value::Bool(d.is_removable()),
            ];
            (mount, row)
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

/// 起動時の引数1つ（名前=値）を読んで、args に足す（コマンドラインと、エディタの引数の欄で使う）
pub fn push_arg(args: &mut Vec<(String, String)>, arg: &str) -> std::result::Result<(), String> {
    match arg.split_once('=') {
        Some((name, value)) if !name.is_empty() => {
            if args.iter().any(|(n, _)| n == name) {
                return Err(format!("引数「{name}」を2回渡しています"));
            }
            args.push((name.to_string(), value.to_string()));
            Ok(())
        }
        _ => Err(format!("引数は 名前=値 の形で書きます（例: 月=2612。スクリプトでは sys.args で受け取ります）: {arg}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn i(v: i64) -> Value {
        Value::Int(v)
    }

    #[test]
    fn sys_dir_の行() {
        let work = crate::library::WorkDir::create(None).unwrap(); // テスト用の一時フォルダとして使う（その中に、空のフォルダを作って使う）
        let dir = work.path().join("置き場");
        std::fs::create_dir(&dir).unwrap();
        let s = |v: &Value| match v {
            Value::Str(s) => s.as_str().to_string(),
            other => panic!("文字列ではありません: {other:?}"),
        };
        std::fs::write(dir.join("b.txt"), b"12").unwrap();
        std::fs::write(dir.join("A.csv"), b"1").unwrap();
        std::fs::create_dir(dir.join("下")).unwrap();
        let place = dir.to_str().unwrap();
        let rows = dir_rows(place).unwrap();
        let names: Vec<String> = SysDs::Dir.columns().iter().map(|c| c.name.clone()).collect();
        assert_eq!(names, ["dir", "name", "path", "is_dir", "size", "modified"]);
        // 名前の順（大文字・小文字は区別しない）。フォルダは大きさが NULL
        let short: Vec<(String, Value, Value)> = rows.iter().map(|r| (s(&r[1]), r[3].clone(), r[4].clone())).collect();
        assert_eq!(short, [("A.csv".to_string(), Value::Bool(false), i(1)), ("b.txt".to_string(), Value::Bool(false), i(2)), ("下".to_string(), Value::Bool(true), Value::Null)]);
        assert!(rows.iter().all(|r| s(&r[0]) == place && matches!(r[5], Value::Timestamp(_))));
        assert!(std::path::Path::new(&s(&rows[0][2])).is_file());
        // 無いフォルダ・ファイルを渡したときは、わけを返す
        assert_eq!(dir_rows(dir.join("無い").to_str().unwrap()).unwrap_err(), "フォルダがありません");
        assert!(dir_rows(dir.join("b.txt").to_str().unwrap()).is_err());
        // 行の数が決まっている（rows= が要らない）。引数は 1 つ
        assert!(SysDs::Dir.finite() && SysDs::Dir.n_args() == 1);
        assert_eq!(resolve_sys("sys.dir").unwrap(), Some(SysDs::Dir));
    }

    #[test]
    fn sys_file_の行() {
        let work = crate::library::WorkDir::create(None).unwrap(); // テスト用の一時フォルダとして使う
        let s = |v: &Value| match v {
            Value::Str(s) => s.as_str().to_string(),
            other => panic!("文字列ではありません: {other:?}"),
        };
        let lines = |name: &str, bytes: &[u8]| -> Vec<(Value, String)> {
            let path = work.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            let place = path.to_str().unwrap().to_string();
            let rows = file_rows(&place).unwrap();
            assert!(rows.iter().all(|r| s(&r[0]) == place));
            rows.iter().map(|r| (r[1].clone(), s(&r[2]))).collect()
        };
        let names: Vec<String> = SysDs::File.columns().iter().map(|c| c.name.clone()).collect();
        assert_eq!(names, ["file", "line_no", "line"]);
        // UTF-8。行の区切りは LF でも CRLF でもよく、行には入らない。空の行は残る。最後の改行のあとに空の行は足さない
        let want = [(i(1), "一行目".to_string()), (i(2), String::new()), (i(3), "abc".to_string())];
        assert_eq!(lines("lf.txt", "一行目\n\nabc\n".as_bytes()), want);
        assert_eq!(lines("crlf.txt", "一行目\r\n\r\nabc".as_bytes()), want);
        // 頭の印（BOM）は行に入らない
        assert_eq!(lines("bom.txt", "\u{feff}一行目\n\nabc".as_bytes()), want);
        // UTF-8 として読めなければ Shift_JIS
        let (sjis, _, _) = encoding_rs::SHIFT_JIS.encode("一行目\r\n\r\nabc\r\n");
        assert_eq!(lines("sjis.txt", &sjis), want);
        // UTF-16（印つき）
        let mut utf16 = vec![0xff, 0xfe];
        utf16.extend("一行目\n\nabc".encode_utf16().flat_map(|u| u.to_le_bytes()));
        assert_eq!(lines("utf16.txt", &utf16), want);
        // 空のファイルは 0 行
        assert!(lines("空.txt", b"").is_empty());
        // 無いファイル・フォルダを渡したときは、わけを返す
        assert_eq!(file_rows(work.path().join("無い.txt").to_str().unwrap()).unwrap_err(), "ファイルがありません");
        assert_eq!(file_rows(work.path().to_str().unwrap()).unwrap_err(), "ファイルではなく、フォルダです");
        // sys.cols: 決まった列のほかに、keep= に書いた名前が、列のメタデータの列になる（鍵の列に付けた名前は除く）
        let keep: Vec<String> = ["対象", "name", "yosegi_vector_model", "無い札"].iter().map(|s| s.to_string()).collect();
        let c = SysSource::plain(SysDs::Columns).with_statement(&keep, &["対象".into()], &[]).unwrap();
        let names: Vec<String> = c.columns().into_iter().map(|c| c.name).collect();
        assert_eq!(names, ["対象", "no", "name", "type", "metadata", "yosegi_vector_model", "無い札"]);
        assert_eq!(meta_name("yosegi:vector.model"), "yosegi_vector_model");
        assert!(SysDs::Columns.finite() && SysDs::Columns.n_args() == 1 && !SysDs::Columns.calculated());
        // 行の数が決まっている（rows= が要らない）。引数は 1 つ。文の key= で、鍵の列の名前を決められる
        assert!(SysDs::File.finite() && SysDs::File.n_args() == 1 && !SysDs::File.one_row_per_step());
        let named = SysSource::plain(SysDs::File).with_statement(&[], &["ログ".into()], &[]).unwrap();
        assert_eq!(named.columns()[0].name, "ログ");
        let mut out = Vec::new();
        let place = work.path().join("lf.txt");
        assert_eq!(named.generate(&[Value::Str(SmallStr::from(place.to_str().unwrap()))], 0, &mut out), Ok(true));
        assert_eq!(out.len(), 3);
        assert_eq!(named.generate(&[Value::Str(SmallStr::from(place.to_str().unwrap()))], 1, &mut out), Ok(false));
    }

    #[test]
    fn sys_columns_の行() {
        use datafusion::arrow::array::{Int64Array, StringArray};
        use datafusion::arrow::datatypes::{Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        let work = crate::library::WorkDir::create(None).unwrap(); // テスト用の一時フォルダとして使う
        let path = work.path().join("表.parquet");
        // 2列目に、札（列のメタデータ）を2つ付ける
        let tagged = Field::new("名前", DataType::Utf8, true)
            .with_metadata([("yosegi:vector.model".to_string(), "作者/モデル".to_string()), ("label".to_string(), "顧客の名前".to_string())].into());
        let schema = Arc::new(Schema::new(vec![Field::new("番号", DataType::Int64, true), tagged]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringArray::from(vec!["a"]))]).unwrap();
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let s = |t: &str| Value::Str(SmallStr::from(t));
        // 決まった列だけ
        // 決まった列だけ。metadata は、札の全部を「名前=値」にして、名前の順につないだもの（札が無ければ NULL）
        assert_eq!(
            column_rows(&path, "例.表", &[]).unwrap(),
            [vec![s("例.表"), i(1), s("番号"), s("整数"), Value::Null], vec![s("例.表"), i(2), s("名前"), s("文字列"), s("label=顧客の名前; yosegi:vector.model=作者/モデル")]]
        );
        // keep= に書いた名前の札: 札の名前そのもの（label）でも、書ける形に直した名前（yosegi_vector_model）でも探す。無い札は NULL
        let extra: Vec<String> = ["yosegi_vector_model", "label", "無い札"].iter().map(|s| s.to_string()).collect();
        let rows = column_rows(&path, "例.表", &extra).unwrap();
        assert_eq!(rows[0][5..], [Value::Null, Value::Null, Value::Null]);
        assert_eq!(rows[1][5..], [s("作者/モデル"), s("顧客の名前"), Value::Null]);
        // 呼び出し: ステップの始めに調べた場所から探す（大文字小文字は区別しない）。無いデータセットは、わけを返す
        let mut source = SysSource::plain(SysDs::Columns).with_statement(&["name".into(), "label".into()], &[], &[]).unwrap();
        source.paths = Some(Arc::new(vec![("例.表".to_string(), path.clone())]));
        let mut out = Vec::new();
        assert_eq!(source.generate(&[s("例.表")], 0, &mut out), Ok(true));
        assert_eq!(out[1][..4], [s("例.表"), i(2), s("名前"), s("文字列")]);
        assert_eq!(out[1][5], s("顧客の名前"));
        assert_eq!(source.generate(&[s("例.表")], 1, &mut out), Ok(false));
        assert!(source.generate(&[s("例.無い")], 0, &mut out).unwrap_err().contains("Parquet のデータセットがありません"));
    }

    #[test]
    fn sys_process_と_sys_disk_の行() {
        // 自分のプロセスが入っている。番号の順
        let rows = process_rows().unwrap();
        let me = Value::Int(std::process::id() as i64);
        let mine = rows.iter().find(|r| r[0] == me).expect("自分のプロセスがある");
        assert!(matches!(&mine[2], Value::Str(name) if !name.as_str().is_empty()));
        assert!(matches!(mine[3], Value::Int(n) if n > 0), "{:?}", mine[3]);
        assert!(matches!(mine[4], Value::Timestamp(_)), "{:?}", mine[4]);
        assert!(matches!(&mine[5], Value::Str(path) if std::path::Path::new(path.as_str()).is_file()), "{:?}", mine[5]);
        assert!(rows.windows(2).all(|w| matches!((&w[0][0], &w[1][0]), (Value::Int(a), Value::Int(b)) if a < b)));
        assert!(rows.iter().all(|r| r.len() == SysDs::Process.columns().len()));
        // ディスク: 1 つはあり、空きは全体より大きくない
        let disks = disk_rows().unwrap();
        assert!(!disks.is_empty());
        for d in &disks {
            assert_eq!(d.len(), SysDs::Disk.columns().len());
            assert!(matches!((&d[3], &d[4]), (Value::Int(total), Value::Int(free)) if free <= total), "{d:?}");
        }
        // どちらも、行の数が決まっていて、鍵は無い
        for ds in [SysDs::Process, SysDs::Disk] {
            assert!(ds.finite() && ds.n_args() == 0);
        }
        assert_eq!(resolve_sys("sys.process").unwrap(), Some(SysDs::Process));
        // 計算だけで作るのは、日付・時刻と sys.for だけ（ほかは、この PC から読む）
        let calculated: Vec<String> = names().into_iter().filter(|n| resolve_sys(&format!("sys.{n}")).unwrap().unwrap().calculated()).collect();
        assert_eq!(calculated, ["dfor", "tfor", "desc_dfor", "desc_tfor", "for"]);
        assert_eq!(resolve_sys("sys.disk").unwrap(), Some(SysDs::Disk));
    }

    #[test]
    fn sys_for_は_keep_の名前が列になる() {
        let names = |s: &SysSource| s.columns().into_iter().map(|c| c.name).collect::<Vec<_>>();
        let s = SysSource::plain(SysDs::For).with_keep(&["x".into(), "i".into(), "番号".into(), "x".into()]);
        assert_eq!(names(&s), ["x", "i", "番号"]);
        let mut out = Vec::new();
        assert_eq!(s.generate(&[], 4, &mut out), Ok(true));
        assert_eq!(out, [vec![i(5); 3]]);
        // keep= が無ければ、i の1つ
        let plain = SysSource::plain(SysDs::For).with_keep(&[]);
        assert_eq!(names(&plain), ["i"]);
        out.clear();
        assert_eq!(plain.generate(&[], 0, &mut out), Ok(true));
        assert_eq!(out, [vec![i(1)]]);
        // ほかの種類は、名前を足さない
        let d = SysSource::plain(SysDs::Date).with_keep(&["x".into()]);
        assert_eq!(names(&d).len(), 6);
        assert!(!names(&d).contains(&"x".to_string()));
    }

    #[test]
    fn 文の_key_で鍵の名前が決まる() {
        let d = |y, m, dd| Value::Date(date::from_ymd(y, m, dd).unwrap());
        // key=(値 -> 営業日): 鍵の列の名前が「営業日」になる。sys.desc_dfor: さかのぼる（列は、進む向きと同じ）
        let day = ["日付".to_string()];
        let s = SysSource::plain(SysDs::DateBackward).with_statement(&day, &["営業日".into()], &[]).unwrap();
        assert!(s.ds.base() == SysDs::Date && s.ds.backward() && !SysDs::Date.backward());
        assert_eq!(SysDs::DateBackward.columns().len(), SysDs::Date.columns().len());
        assert!(SysDs::DateBackward.calculated() && SysDs::DateBackward.n_args() == 1 && SysDs::DateBackward.keep_default() == SysDs::Date.keep_default());
        // sys.cols のタブには、keep の欄を出さない（決まった列を全部見せる）
        assert_eq!(SysDs::Columns.keep_default(), None);
        assert_eq!(s.columns()[0].name, "営業日");
        assert_eq!(s.columns()[1].name, "日付");
        let mut out = Vec::new();
        assert_eq!(s.generate(&[d(2027, 1, 1)], 1, &mut out), Ok(true));
        assert_eq!(out[0][1], d(2026, 12, 31));
        // 決まった名前（基準日・ほかの列の名前）は、そのまま
        assert_eq!(SysSource::plain(SysDs::Date).with_statement(&day, &["基準日".into()], &[]).unwrap().columns()[0].name, "基準日");
        assert_eq!(SysSource::plain(SysDs::Date).with_statement(&day, &["日付".into()], &[]).unwrap().columns()[0].name, "基準日");
    }

    #[test]
    fn 日付は_keep_の列1つで細かさが決まる() {
        let d = |y, m, dd| Value::Date(date::from_ymd(y, m, dd).unwrap());
        let keep = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<String>>();
        let names: Vec<String> = SysDs::Date.columns().into_iter().map(|c| c.name).collect();
        assert_eq!(names, ["基準日", "日付", "週", "月", "四半期", "年"]);
        assert!(SysDs::Date.columns().iter().all(|c| Kind::of(&c.data_type) == Kind::Date));
        assert_eq!((SysDs::Date.required_keep(), SysDs::TimeBackward.required_keep(), SysDs::For.required_keep()), (Some("日付"), Some("時"), None));
        // エディタの keep の欄は、この並びから選ぶ（sys.for は、好きな名前を書くので空）
        assert_eq!(SysDs::DateBackward.keep_choices(), ["日付", "週", "月", "四半期", "年"]);
        assert_eq!(SysDs::Time.keep_choices(), ["時", "分", "秒"]);
        assert!(SysDs::For.keep_choices().is_empty());
        // 進む・さかのぼる向きの、その列の値（ほかの細かさの列は NULL）
        let rows = |ds: SysDs, column: &str, steps: u64| -> Vec<Value> {
            let s = SysSource::plain(ds).with_statement(&keep(&[column]), &[], &[]).unwrap();
            let at = names.iter().position(|n| n == column).unwrap();
            (0..steps)
                .map(|step| {
                    let mut out = Vec::new();
                    assert_eq!(s.generate(&[d(2026, 12, 24)], step, &mut out), Ok(true));
                    assert!(out[0].iter().enumerate().all(|(i, v)| (i == 0 || i == at) != (*v == Value::Null)), "{:?}", out[0]);
                    out[0][at].clone()
                })
                .collect()
        };
        // 値は、その区切りの最初の日（週は月曜始まり）
        assert_eq!(rows(SysDs::Date, "日付", 2), [d(2026, 12, 24), d(2026, 12, 25)]);
        assert_eq!(rows(SysDs::Date, "週", 3), [d(2026, 12, 21), d(2026, 12, 28), d(2027, 1, 4)]);
        assert_eq!(rows(SysDs::Date, "月", 3), [d(2026, 12, 1), d(2027, 1, 1), d(2027, 2, 1)]);
        assert_eq!(rows(SysDs::Date, "四半期", 3), [d(2026, 10, 1), d(2027, 1, 1), d(2027, 4, 1)]);
        assert_eq!(rows(SysDs::Date, "年", 2), [d(2026, 1, 1), d(2027, 1, 1)]);
        assert_eq!(rows(SysDs::DateBackward, "日付", 2), [d(2026, 12, 24), d(2026, 12, 23)]);
        assert_eq!(rows(SysDs::DateBackward, "月", 3), [d(2026, 12, 1), d(2026, 11, 1), d(2026, 10, 1)]);
        assert_eq!(rows(SysDs::DateBackward, "週", 2), [d(2026, 12, 21), d(2026, 12, 14)]);
        // うるう日・年またぎ
        assert_eq!(SysDs::Date.row(&[d(2028, 2, 28)], 1, false, Unit::Day).unwrap()[1], d(2028, 2, 29));
        assert_eq!(SysDs::Date.row(&[d(2028, 3, 1)], 1, true, Unit::Day).unwrap()[1], d(2028, 2, 29));
        assert_eq!(SysDs::Date.row(&[d(2028, 1, 31)], 1, false, Unit::Month).unwrap()[3], d(2028, 2, 1));
        // 型の端で終わる
        assert!(SysDs::Date.row(&[Value::Date(i32::MAX - 4)], 20, false, Unit::Day).is_none());
        assert!(SysDs::Date.row(&[Value::Date(i32::MIN + 4)], 20, true, Unit::Day).is_none());
        assert!(SysDs::Date.row(&[d(2026, 1, 1)], u64::MAX, false, Unit::Month).is_none());
        // keep= には、細かさの列を 1 つだけ（無い・2 つはエラー）。key= の名前を付けた列は数えない
        for bad in [&[][..], &["日付", "月"][..], &["基準日"][..]] {
            let e = SysSource::plain(SysDs::Date).with_statement(&keep(bad), &[], &[]).unwrap_err();
            assert!(e.starts_with("keep= には、細かさの列を 1 つだけ書いてください（日付・週・月・四半期・年 のどれか。例: keep=日付 なら、1日ごとの行"), "{e}");
        }
        assert!(SysSource::plain(SysDs::Date).with_statement(&keep(&["基準日", "月"]), &[], &[]).is_ok());
        // where= に書ける細かさの列は、keep= に書いた列だけ（ほかの名前 = 鍵の列・外の変数 は書ける）
        let e = SysSource::plain(SysDs::Date).with_statement(&keep(&["月"]), &[], &keep(&["日付"])).unwrap_err();
        assert_eq!(e, "where= に、列「日付」は書けません（書けるのは、keep= に書いた列「月」だけです。行は「月」の細かさで作ります）");
        assert!(SysSource::plain(SysDs::Date).with_statement(&keep(&["月"]), &[], &keep(&["月", "基準日", "上限"])).is_ok());
    }

    #[test]
    fn 時刻は_keep_の列1つで細かさが決まる() {
        let t = |s: &str| Value::Timestamp(date::parse_datetime(s).unwrap());
        for b in [SysDs::Time, SysDs::TimeBackward] {
            let names: Vec<String> = b.columns().into_iter().map(|c| c.name).collect();
            assert_eq!(names, ["基準日時", "時", "分", "秒"]);
            assert!(b.columns().iter().all(|c| Kind::of(&c.data_type) == Kind::Timestamp));
        }
        let base = t("2026-12-31 22:35:20.5");
        let row = |step, desc, unit| SysDs::Time.row(std::slice::from_ref(&base), step, desc, unit).unwrap();
        // 区切りにそろえてから進める（日をまたぐ）。その細かさの列だけに値が入る
        assert_eq!(row(2, false, Unit::Hour), vec![base.clone(), t("2027-01-01 00:00:00"), Value::Null, Value::Null]);
        assert_eq!(row(0, false, Unit::Minute), vec![base.clone(), Value::Null, t("2026-12-31 22:35:00"), Value::Null]);
        assert_eq!(row(1, false, Unit::Second), vec![base.clone(), Value::Null, Value::Null, t("2026-12-31 22:35:21")]);
        // さかのぼる
        assert_eq!(row(2, true, Unit::Hour)[1], t("2026-12-31 20:00:00"));
        assert_eq!(row(1, true, Unit::Minute)[2], t("2026-12-31 22:34:00"));
        assert_eq!(row(21, true, Unit::Second)[3], t("2026-12-31 22:34:59"));
        // 1970 年より前（負の値）も区切りは小さい方へそろえる
        assert_eq!(SysDs::Time.row(&[t("1969-12-31 23:59:59")], 0, false, Unit::Hour).unwrap()[1], t("1969-12-31 23:00:00"));
        assert_eq!(SysDs::Time.row(&[t("1969-12-31 23:59:59.5")], 0, true, Unit::Second).unwrap()[3], t("1969-12-31 23:59:59"));
        // 型の端で終わる
        assert!(SysDs::Time.row(&[Value::Timestamp(i64::MAX - 10)], 1, false, Unit::Second).is_none());
        assert!(SysDs::Time.row(&[Value::Timestamp(i64::MIN + 10_000_000)], 20, true, Unit::Second).is_none());
        assert!(SysDs::Time.row(&[base.clone()], u64::MAX / 2, false, Unit::Hour).is_none());
        // keep= には、細かさの列を 1 つだけ
        let e = SysSource::plain(SysDs::Time).with_statement(&[], &[], &[]).unwrap_err();
        assert!(e.starts_with("keep= には、細かさの列を 1 つだけ書いてください（時・分・秒 のどれか。例: keep=時 なら、1時間ごとの行"), "{e}");
        assert_eq!(SysSource::plain(SysDs::Time).with_statement(&["分".to_string()], &[], &[]).unwrap().unit, Unit::Minute);
    }

    #[test]
    fn 名前の解決() {
        assert_eq!(resolve_sys("SYS.for").unwrap(), Some(SysDs::For));
        assert_eq!(resolve_sys("sys.dfor").unwrap(), Some(SysDs::Date));
        assert_eq!(resolve_sys("sys.desc_tfor").unwrap(), Some(SysDs::TimeBackward));
        assert_eq!(SysDs::TimeBackward.name(), "sys.desc_tfor");
        // 向きの無い名前は無い
        assert!(resolve_sys("sys.date").is_err() && resolve_sys("sys.time").is_err() && resolve_sys("sys.date_forward").is_err() && resolve_sys("sys.time_backward").is_err());
        assert_eq!(resolve_sys("work.for").unwrap(), None);
        assert_eq!(resolve_sys("for").unwrap(), None);
        // 以前の名前も、知らない名前と同じエラー（移行の案内は出さない）
        for name in ["sys.holidays", "sys.calendar", "sys.numbers"] {
            let e = resolve_sys(name).unwrap_err().to_string();
            assert!(e.contains(&format!("システム仮想データセット「{name}」はありません（使えるのは sys.dfor・sys.tfor・")) && e.ends_with("・sys.disk です）"), "{e}");
        }
    }
}
