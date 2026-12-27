//! ステップ実行のデバッガ（spec §9 の開発環境）。
//! 文を1つ実行する直前と、1行の処理の終わり（RUN;）で「ここで止まるか」を確かめ、
//! 止まるなら PDV の中身を知らせて、指示（続行・1文進む・次の行へ）を待つ。
//! デバッグ実行は並列にせず、1スレッドで順に処理する。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};

use datafusion::common::{DataFusionError, Result};

use crate::compile::{PStmt, Var};
use crate::expr::{truthy, CExpr};
use crate::inspect::{Query, TableInfo, TableView};
use crate::value::{Kind, Value};

/// 画面に渡す値の文字数の上限（長い文字列は切って「…」を付ける）
const MAX_CHARS: usize = 500;

/// 止まったときの様子
#[derive(Debug, Clone, PartialEq)]
pub struct Pause {
    /// これから実行する文の行番号（at_end なら RUN; の行）
    pub line: usize,
    /// 1行分の文をすべて実行し終えたところか
    pub at_end: bool,
    /// 処理中のデータセットと、その中で何行目か（where= で除いた行は数えない）
    pub dataset: String,
    pub row: usize,
    /// PDV の変数（並びの順）
    pub vars: Vec<PausedVar>,
    /// 中身を見られる表（Debugger::inspect で質問する）
    pub tables: Arc<Vec<TableInfo>>,
    /// 止める点の条件が使えなかったので止まったときの、その理由
    pub note: Option<String>,
    /// バインド変数の、このステップを始めるときの値（ステップの中で足した・直した分は、ステップが終わってから効く）
    pub binds: Arc<Vec<PausedBind>>,
}

/// バインド変数1つ（止まったときに画面に渡す）
#[derive(Debug, Clone, PartialEq)]
pub struct PausedBind {
    pub name: String,
    /// 型の名前（整数・文字列・データセットなど）
    pub kind: String,
    /// 値の並び（空なら 0 個）。値を文字にしたもの
    pub values: Vec<String>,
    /// 今の値になった版（1 = 宣言の初期値のまま）と、その版を作ったステップの STREAM の行
    pub version: usize,
    pub line: Option<usize>,
}

/// 止める点
#[derive(Debug, Clone, PartialEq)]
pub struct Breakpoint {
    pub line: usize,
    /// 条件（IF の条件と同じ書き方）。あれば、真のときだけ止まる
    pub condition: Option<String>,
}

impl From<usize> for Breakpoint {
    fn from(line: usize) -> Self {
        Breakpoint { line, condition: None }
    }
}

/// 止める点の条件をコンパイルしたもの
enum When {
    Always,
    True(CExpr),
    /// 条件が使えない（変数が無いなど）。見落とさないように必ず止まり、理由を知らせる
    Broken(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PausedVar {
    pub name: String,
    /// 型の名前（整数・文字列など）
    pub kind: String,
    /// 値を文字にしたもの（NULL なら None）
    pub value: Option<String>,
    pub numeric: bool,
}

/// 止まっているときの指示
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    /// 次の止める点まで進む
    Continue,
    /// 文を1つ実行して止まる
    Step,
    /// 次の行の最初の文まで進む（途中に止める点があれば、そこで止まる）
    NextRow,
}

struct State {
    /// 利用者が置いた止める点
    breakpoints: Vec<Breakpoint>,
    /// 今のステップ（STREAM）の行の範囲と、文のある行
    range: (usize, usize),
    lines: BTreeSet<usize>,
    /// 今のステップの PDV の変数と、今日の日付（条件に使う）
    vars: Vec<Var>,
    today: i32,
    /// 今のステップで実際に止まる行と条件（止める点を、文のある行に合わせたもの）
    active: BTreeMap<usize, Vec<When>>,
    mode: Command,
    binds: Arc<Vec<PausedBind>>,
    dataset: String,
    row: usize,
    /// 行の最初の文がまだか
    row_start: bool,
    /// 直前に実行した文の行と、その行で続けて実行した文（1行に複数の文があるとき、最初の文でだけ止まるため）
    last_line: usize,
    seen: Vec<usize>,
    paused: bool,
    command: Option<Command>,
    /// 止まっている間の、表の中身の質問
    query: Option<(Query, Sender<Result<TableView>>)>,
    /// 止まっている間の、変数の値の書き換え（変数の名前, 入れる値を書いた文字, 答えの送り先）
    edit: Option<(String, String, Sender<EditAnswer>)>,
    /// 今のステップで書き換えた変数の記録（統計で知らせる）
    edits: Vec<String>,
    stopped: bool,
}

/// 変数の値を書き換えた答え: 書き換えた後の変数の並び。できなければ、その理由
pub type EditAnswer = std::result::Result<Vec<PausedVar>, String>;

pub struct Debugger {
    state: Mutex<State>,
    wake: Condvar,
    on_pause: Box<dyn Fn(Pause) + Send + Sync>,
}

impl Debugger {
    /// 止める点が1つも無ければ、最初の文で止まる
    pub fn new(breakpoints: impl IntoIterator<Item = impl Into<Breakpoint>>, on_pause: impl Fn(Pause) + Send + Sync + 'static) -> Self {
        let breakpoints: Vec<Breakpoint> = breakpoints.into_iter().map(Into::into).collect();
        let mode = if breakpoints.is_empty() { Command::Step } else { Command::Continue };
        Debugger {
            state: Mutex::new(State {
                breakpoints,
                range: (0, 0),
                lines: BTreeSet::new(),
                vars: Vec::new(),
                today: 0,
                active: BTreeMap::new(),
                mode,
                binds: Arc::default(),
                dataset: String::new(),
                row: 0,
                row_start: false,
                last_line: 0,
                seen: Vec::new(),
                paused: false,
                command: None,
                query: None,
                edit: None,
                edits: Vec::new(),
                stopped: false,
            }),
            wake: Condvar::new(),
            on_pause: Box::new(on_pause),
        }
    }

    /// 止める点を置き直す（実行の途中でも効く）
    pub fn set_breakpoints(&self, breakpoints: impl IntoIterator<Item = impl Into<Breakpoint>>) {
        let mut st = self.state.lock().unwrap();
        st.breakpoints = breakpoints.into_iter().map(Into::into).collect();
        st.place();
    }

    /// 止まっているときの指示（止まっていなければ何もしない）
    pub fn command(&self, command: Command) {
        let mut st = self.state.lock().unwrap();
        if st.paused {
            st.command = Some(command);
            self.wake.notify_all();
        }
    }

    /// 止まっている間に、表の中身を質問する。答えは、止まっているワーカーが作って送る。
    /// 止まっていなければ None（答えを待つ間に動き出したら、受け取りがエラーになる）
    pub fn inspect(&self, query: Query) -> Option<Receiver<Result<TableView>>> {
        let mut st = self.state.lock().unwrap();
        if !st.paused || st.command.is_some() {
            return None;
        }
        let (tx, rx) = std::sync::mpsc::channel();
        st.query = Some((query, tx));
        self.wake.notify_all();
        Some(rx)
    }

    /// 止まっている間に、変数の値を書き換える。text は入れる値を書いた文字（null で NULL。変数の型として読む）。
    /// 書き換えるのは、止まっているワーカー。止まっていなければ None
    pub fn set_var(&self, name: &str, text: &str) -> Option<Receiver<EditAnswer>> {
        let mut st = self.state.lock().unwrap();
        if !st.paused || st.command.is_some() {
            return None;
        }
        let (tx, rx) = std::sync::mpsc::channel();
        st.edit = Some((name.to_string(), text.to_string(), tx));
        self.wake.notify_all();
        Some(rx)
    }

    /// 今のステップで書き換えた変数の記録を取り出す
    pub(crate) fn take_edits(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().unwrap().edits)
    }

    /// デバッグをやめる（待っていれば起こす。実行はエラーで終わる）
    pub fn stop(&self) {
        self.state.lock().unwrap().stopped = true;
        self.wake.notify_all();
    }

    pub fn stopped(&self) -> bool {
        self.state.lock().unwrap().stopped
    }

    /// ステップ（STREAM）を始める
    pub(crate) fn begin(&self, stmts: &[PStmt], vars: &[Var], today: i32, first: usize, end: usize, versions: &[crate::sys_ds::BindVersion]) {
        let mut lines = BTreeSet::from([end]);
        collect_lines(stmts, &mut lines);
        // 今の値になった版: 後ろの版からさかのぼって、値が同じ間は前の版に戻る
        let since = |name: &str, values: &[Value]| {
            let same = |v: &crate::sys_ds::BindVersion| v.rows.iter().any(|r| r.name == name && r.values == values);
            let mut at = versions.len();
            while at > 1 && same(&versions[at - 2]) {
                at -= 1;
            }
            (at.max(1), versions.get(at.wrapping_sub(1)).and_then(|v| v.line))
        };
        let binds = versions
            .last()
            .map(|v| v.rows.as_slice())
            .unwrap_or_default()
            .iter()
            .map(|b| PausedBind {
                version: since(&b.name, &b.values).0,
                line: since(&b.name, &b.values).1,
                name: b.name.clone(),
                kind: if b.dataset { crate::sys_ds::BIND_DATASET_TYPE.to_string() } else { Kind::of(&b.data_type).label() },
                values: b.values.iter().map(|v| match crate::sys_ds::value_text(v) {
                    Value::Str(s) => s.as_str().to_string(),
                    _ => "NULL".to_string(),
                }).collect(),
            })
            .collect();
        let mut st = self.state.lock().unwrap();
        st.binds = Arc::new(binds);
        st.range = (first, end);
        st.lines = lines;
        st.vars = vars.to_vec();
        st.today = today;
        st.place();
    }
}

impl State {
    /// 止める点を、今のステップの文のある行に合わせる（空の行・注釈・ELSE だけの行などに置いた点は、すぐ下の文で止まる）
    fn place(&mut self) {
        let (first, end) = self.range;
        self.active.clear();
        for b in self.breakpoints.iter().filter(|b| (first..=end).contains(&b.line)) {
            let Some(&line) = self.lines.range(b.line..).next() else { continue };
            let when = match b.condition.as_deref().map(str::trim) {
                None | Some("") => When::Always,
                Some(c) => compile_condition(c, &self.vars, self.today).map_or_else(|e| When::Broken(format!("{}行目の止める点の条件（{c}）が使えません: {e}", b.line)), When::True),
            };
            self.active.entry(line).or_default().push(when);
        }
    }

    /// 止める点で止まるか（条件が使えなくて止まるなら、その理由も）
    fn hit(&self, line: usize, pdv: &[Value]) -> Option<Option<String>> {
        let mut broken = None;
        for when in self.active.get(&line)? {
            match when {
                When::Always => return Some(None),
                When::True(e) => {
                    let v = e.eval(pdv);
                    crate::expr::take_notes(); // 条件の計算での出来事は、パンドラの箱に入れない
                    match v {
                        Ok(v) if truthy(&v) => return Some(None),
                        Ok(_) => {}
                        Err(e) => broken = Some(Some(format!("{line}行目の止める点の条件を計算できません: {}", e.message()))),
                    }
                }
                When::Broken(m) => broken = Some(Some(m.clone())),
            }
        }
        broken
    }

    /// この文（id は文の見分け）の直前で止まるか
    fn stops(&mut self, line: usize, id: usize, pdv: &[Value]) -> Option<Option<String>> {
        // 同じ行の文が続いているだけなら、止める点では止まらない。
        // もう一度同じ文に来たら、繰り返しの次の回なので、また止まる
        let entered = self.row_start || self.last_line != line || self.seen.contains(&id);
        if entered {
            self.seen.clear();
        }
        self.seen.push(id);
        self.last_line = line;
        let row_start = std::mem::take(&mut self.row_start);
        match self.mode {
            Command::Step => Some(None),
            Command::NextRow if row_start => Some(None),
            _ if entered => self.hit(line, pdv),
            _ => None,
        }
    }
}

/// 条件を、今のステップの PDV の変数でコンパイルする
fn compile_condition(src: &str, vars: &[Var], today: i32) -> std::result::Result<CExpr, String> {
    let lookup = |name: &str| vars.iter().position(|v| crate::names::same(&v.name, name)).map(|i| (i, vars[i].kind.clone()));
    crate::view::compile_condition(src, &lookup, "（このステップの変数が使えます）", today)
}

fn collect_lines(stmts: &[PStmt], out: &mut BTreeSet<usize>) {
    for s in stmts {
        out.insert(s.line());
        match s {
            PStmt::If { then, else_, .. } => {
                collect_lines(then, out);
                collect_lines(else_, out);
            }
            PStmt::ForEach { body, .. } | PStmt::Iterate { body, .. } => collect_lines(body, out),
            _ => {}
        }
    }
}

/// ワーカーが持つ、デバッガと PDV の変数の組
pub(crate) struct DebugRun {
    pub debugger: Arc<Debugger>,
    pub vars: Vec<Var>,
    pub end_line: usize,
    pub tables: Arc<Vec<TableInfo>>,
}

/// 表の中身の質問に答える関数（表は実行側（exec）が持っているので、止まる所ごとに渡してもらう）
pub(crate) type Inspect<'a> = &'a mut dyn FnMut(&TableInfo, &str, &[Value]) -> Result<TableView>;

impl DebugRun {
    /// 入力の1行の処理を始める
    pub fn start_row(&self, dataset: &str, row: usize) {
        let mut st = self.debugger.state.lock().unwrap();
        st.row = row;
        st.row_start = true;
        if st.dataset != dataset {
            st.dataset = dataset.to_string();
        }
    }

    /// 文を実行する直前
    pub fn before(&self, stmt: &PStmt, pdv: &mut [Value], inspect: Inspect<'_>) -> Result<()> {
        self.at(stmt.line(), stmt as *const PStmt as usize, false, pdv, inspect)
    }

    /// 1行分の文をすべて実行し終えた
    pub fn end_row(&self, pdv: &mut [Value], inspect: Inspect<'_>) -> Result<()> {
        self.at(self.end_line, 0, true, pdv, inspect)
    }

    fn at(&self, line: usize, id: usize, at_end: bool, pdv: &mut [Value], inspect: Inspect<'_>) -> Result<()> {
        let d = &self.debugger;
        let mut st = d.state.lock().unwrap();
        let stop = if st.stopped { None } else { st.stops(line, id, pdv) };
        if let Some(note) = stop {
            st.paused = true;
            let vars = self.vars.iter().zip(pdv.iter()).map(|(var, v)| paused_var(var, v)).collect();
            let pause = Pause { line, at_end, dataset: st.dataset.clone(), row: st.row, vars, tables: self.tables.clone(), note, binds: st.binds.clone() };
            // 知らせる先がすぐに指示を返しても待ち合わないように、いったん手放す
            drop(st);
            (d.on_pause)(pause);
            loop {
                st = d.wake.wait_while(d.state.lock().unwrap(), |st| st.command.is_none() && st.query.is_none() && st.edit.is_none() && !st.stopped).unwrap();
                let edit = st.edit.take();
                if st.command.is_some() || st.stopped {
                    break;
                }
                if let Some((name, text, tx)) = edit {
                    let answer = self.set(&name, &text, pdv).map(|shown| {
                        let place = if at_end { "行の処理の終わり".to_string() } else { format!("{line}行目の直前") };
                        let record = format!("{} の {} 行目（{place}）で {name} = {shown}", st.dataset, st.row);
                        st.edits.push(record);
                        self.vars.iter().zip(pdv.iter()).map(|(var, v)| paused_var(var, v)).collect()
                    });
                    // 次の待ちで鍵を取り直すので、ここで手放す
                    drop(st);
                    let _ = tx.send(answer);
                    continue;
                }
                if let Some((q, tx)) = st.query.take() {
                    drop(st);
                    if let Some(info) = self.tables.get(q.table) {
                        let _ = tx.send(inspect(info, &q.filter, pdv));
                    }
                }
            }
            st.paused = false;
            if let Some(command) = st.command.take() {
                st.mode = command;
            }
        }
        if st.stopped {
            return Err(DataFusionError::Execution("デバッグを停止しました".into()));
        }
        Ok(())
    }
}

impl DebugRun {
    /// 変数 name に、text を変数の型として読んだ値を入れる。入れた値を見せる形で返す
    fn set(&self, name: &str, text: &str, pdv: &mut [Value]) -> std::result::Result<String, String> {
        let slot = self.vars.iter().position(|v| crate::names::same(&v.name, name)).ok_or_else(|| format!("変数「{name}」がありません"))?;
        let value = parse_value(&self.vars[slot].kind, text).map_err(|e| format!("変数「{}」（{}）: {e}", self.vars[slot].name, self.vars[slot].kind.label()))?;
        let shown = crate::pandora::show_value(&value);
        pdv[slot] = value;
        Ok(shown)
    }
}

/// 画面で打った文字を、変数の型の値として読む。null（大文字小文字は問わない）は NULL。
/// 文字列は打ったとおり。'null' や "null" のように引用符で囲めば、囲みを外した文字列（null という文字列も入れられる）
pub fn parse_value(kind: &Kind, text: &str) -> std::result::Result<Value, String> {
    use chrono::{NaiveDate, NaiveDateTime};
    let t = text.trim();
    if t.eq_ignore_ascii_case("null") {
        return Ok(Value::Null);
    }
    let bad = |what: &str, example: &str| format!("「{text}」は{what}として読めません（例: {example}。NULL にするなら null）");
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("1970-01-01");
    Ok(match kind {
        Kind::Str => {
            let quoted = t.len() >= 2 && ((t.starts_with('\'') && t.ends_with('\'')) || (t.starts_with('"') && t.ends_with('"')));
            Value::Str(if quoted { &t[1..t.len() - 1] } else { text }.into())
        }
        Kind::Int => Value::Int(t.parse().map_err(|_| bad("整数", "12"))?),
        Kind::Float => Value::Float(t.parse().map_err(|_| bad("実数", "1.5"))?),
        Kind::Bool => match t.to_ascii_lowercase().as_str() {
            "true" | "1" => Value::Bool(true),
            "false" | "0" => Value::Bool(false),
            _ => return Err(bad("真偽値", "true")),
        },
        Kind::Date => {
            let d = NaiveDate::parse_from_str(t, "%Y-%m-%d").map_err(|_| bad("日付", "2026-01-31"))?;
            Value::Date(i32::try_from((d - epoch).num_days()).map_err(|_| bad("日付", "2026-01-31"))?)
        }
        Kind::Timestamp => {
            let dt = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M"]
                .iter()
                .find_map(|f| NaiveDateTime::parse_from_str(t, f).ok())
                .ok_or_else(|| bad("日時", "2026-01-31 10:30:00"))?;
            Value::Timestamp(dt.and_utc().timestamp_micros())
        }
        Kind::Vector(_) => return Err("ベクトルの変数は、デバッガでは書き換えられません".into()),
        Kind::Other(_) => return Err("この型の変数は、デバッガでは書き換えられません".into()),
    })
}

fn paused_var(var: &Var, value: &Value) -> PausedVar {
    let text = match value {
        Value::Null => None,
        Value::Str(s) => Some(s.as_str().to_string()),
        // ベクトルは、画面で色の帯にする形（短い表示 + 色の帯の元）で送る。途中で切らない
        Value::Vector(v) => {
            return PausedVar { name: var.name.clone(), kind: var.kind.label(), value: Some(crate::display::vector_cell(v)), numeric: false };
        }
        v => Some(crate::pandora::show_value(v)),
    };
    let value = text.map(|t| match t.char_indices().nth(MAX_CHARS) {
        Some((i, _)) => format!("{}…", &t[..i]),
        None => t,
    });
    PausedVar { name: var.name.clone(), kind: var.kind.label(), value, numeric: matches!(var.kind, Kind::Int | Kind::Float) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::{run_script_in, RunOptions, StepEvent};
    use crate::library::WorkDir;

    /// src をデバッグ実行する。止まるたびに commands を順に出し（尽きたら続行）、止まった所と結果を返す
    fn debug(src: &str, breakpoints: &[usize], commands: &[Command]) -> (Vec<Pause>, Result<usize>) {
        let script = crate::parser::parse_script(src).unwrap();
        let work = WorkDir::create(None).unwrap();
        let pauses = Arc::new(Mutex::new(Vec::new()));
        let (sink, commands) = (pauses.clone(), commands.to_vec());
        let debugger = Arc::new_cyclic(|me: &std::sync::Weak<Debugger>| {
            let me = me.clone();
            Debugger::new(breakpoints.iter().copied(), move |p| {
                let mut all = sink.lock().unwrap();
                me.upgrade().unwrap().command(commands.get(all.len()).copied().unwrap_or(Command::Continue));
                all.push(p);
            })
        });
        let opts = RunOptions { debug: Some(debugger), ..RunOptions::default() };
        let mut rows = 0;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let ran = runtime.block_on(run_script_in(&script, &opts, &work, &mut |e| {
            if let StepEvent::Done(_, r) = e {
                rows = r.written.iter().map(|w| w.rows).sum();
            }
        }));
        let pauses = pauses.lock().unwrap().clone();
        (pauses, ran.map(|_| rows))
    }

    fn places(p: &[Pause]) -> Vec<(usize, usize)> {
        p.iter().map(|p| (p.row, p.line)).collect()
    }

    fn value(p: &Pause, name: &str) -> Option<String> {
        p.vars.iter().find(|v| v.name == name).unwrap().value.clone()
    }

    const SRC: &str = "STREAM sys.for keep=i rows=3;\n  x = i * 10;\n\n  IF i = 2 THEN\n    x = 0;\n  FOREACH j in (1 .. 2);\n    x += j;\n  END; OUTPUT work.o;\nRUN;\n";

    #[test]
    fn バインド変数の値と版() {
        let src = "BIND str 店 = '東京';\nBIND int 数 = 1;\nAPPEND bind.店;\n  value = '大阪';\n  INSERT;\nRUN;\nSTREAM sys.for keep=i rows=1;\n  OUTPUT work.o;\nRUN;\n";
        let (p, rows) = debug(src, &[5, 8], &[]);
        rows.unwrap();
        let binds = |i: usize| -> Vec<(String, String, Vec<String>, usize, Option<usize>)> { p[i].binds.iter().map(|b| (b.name.clone(), b.kind.clone(), b.values.clone(), b.version, b.line)).collect() };
        // 1つ目のステップ: 宣言のまま（足した分は、ステップが終わってから効く）
        assert_eq!(binds(0), [("店".into(), "文字列".into(), vec!["東京".to_string()], 1, None), ("数".into(), "整数".into(), vec!["1".to_string()], 1, None)]);
        // 2つ目のステップ: 店 は版 2（3行目からのステップが変えた）。数 は変わっていないので版 1 のまま
        assert_eq!(binds(1), [("店".into(), "文字列".into(), vec!["東京".to_string(), "大阪".to_string()], 2, Some(3)), ("数".into(), "整数".into(), vec!["1".to_string()], 1, None)]);
    }

    #[test]
    fn 一文ずつ進む() {
        use Command::*;
        // 止める点が無ければ最初の文で止まる。1文ずつ進み、行の終わり（RUN;）でも止まる
        let (p, rows) = debug(SRC, &[], &[Step, Step, Step, Step, Step, Step, NextRow, Continue]);
        assert_eq!(places(&p), [(1, 2), (1, 4), (1, 6), (1, 7), (1, 7), (1, 8), (1, 9), (2, 2)]);
        assert_eq!(rows.unwrap(), 3);
        // 文の直前の値なので、x はまだ無い → 次で入る → 行の終わりで全部足されている
        assert_eq!((value(&p[0], "i"), value(&p[0], "x")), (Some("1".into()), None));
        assert_eq!(value(&p[1], "x").as_deref(), Some("10"));
        assert_eq!(value(&p[6], "x").as_deref(), Some("13"));
        assert!(p[6].at_end && !p[5].at_end);
        assert_eq!((p[0].vars[0].kind.as_str(), p[0].dataset.as_str()), ("整数", "sys.for"));
        // 次の行に移ると、前の行の値は残っていない
        assert_eq!(value(&p[7], "x"), None);
    }

    #[test]
    fn 止める点() {
        // THEN の中は i = 2 の行だけ。空の行（3）に置いた点は、すぐ下の文（4）で止まる
        assert_eq!(places(&debug(SRC, &[5], &[]).0), [(2, 5)]);
        assert_eq!(places(&debug(SRC, &[3], &[]).0), [(1, 4), (2, 4), (3, 4)]);
        // 繰り返しの中は毎回止まる。STREAM の行なら最初の文、RUN; なら行の終わり
        assert_eq!(debug(SRC, &[7], &[]).0.len(), 6);
        assert_eq!(places(&debug(SRC, &[1, 9], &[]).0)[..3], [(1, 2), (1, 9), (2, 2)]);
        // 1行に並んだ文では、最初の文でだけ止まる
        assert_eq!(debug("STREAM sys.for keep=i rows=3;\n x = 1; IF i > 0 THEN x = 2; y = 3; OUTPUT work.o;\nRUN;", &[2], &[]).0.len(), 3);
        // ステップの外の点では止まらない
        assert!(debug(SRC, &[20], &[]).0.is_empty());
    }

    /// 条件付きの止める点（SRC の line 行目）で止まった所
    fn debug_when(line: usize, condition: &str) -> Vec<Pause> {
        let script = crate::parser::parse_script(SRC).unwrap();
        let work = WorkDir::create(None).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let debugger = Arc::new_cyclic(|me: &std::sync::Weak<Debugger>| {
            let me = me.clone();
            Debugger::new([Breakpoint { line, condition: Some(condition.into()) }], move |p| {
                tx.send(p).unwrap();
                me.upgrade().unwrap().command(Command::Continue);
            })
        });
        let opts = RunOptions { debug: Some(debugger), ..RunOptions::default() };
        tokio::runtime::Runtime::new().unwrap().block_on(run_script_in(&script, &opts, &work, &mut |_| {})).unwrap();
        rx.try_iter().collect()
    }

    #[test]
    fn 条件付きの止める点() {
        assert_eq!(places(&debug_when(4, "i = 2")), [(2, 4)]);
        // 文を実行する直前の値で決まる: 2行目（x = i * 10）の直前は、x がまだ NULL
        assert_eq!(places(&debug_when(2, "x = 20")), []);
        assert_eq!(places(&debug_when(4, "X = 20 and today() > '2020-01-01'd")), [(2, 4)]);
        // 繰り返しの中の、ある回だけ
        assert_eq!(places(&debug_when(7, "i = 3 and j = 2")), [(3, 7)]);
        // 空なら条件なし
        assert_eq!(debug_when(4, " ").len(), 3);
        // 使えない条件では、必ず止まって理由を知らせる
        for (cond, why) in [("無い変数 = 1", "「無い変数」"), ("i = ", ""), ("i = 1 2", "余分"), ("str(i)", "文字列は使えません"), ("i / 0 = 1 or 9223372036854775807 + i > 0", "桁あふれ")] {
            let p = debug_when(4, cond);
            assert_eq!(p.len(), 3, "{cond}");
            let note = p[0].note.as_deref().unwrap();
            assert!(note.contains(why) && note.contains("4行目"), "{note}");
        }
        assert!(debug_when(4, "i = 2")[0].note.is_none());
    }

    #[test]
    fn 次のステップにも進む() {
        use Command::*;
        let src = "STREAM sys.for keep=i rows=1;\n OUTPUT work.a;\nRUN;\nSTREAM work.a;\n y = i;\n OUTPUT work.b;\nRUN;\n";
        assert_eq!(places(&debug(src, &[], &[Step, Step, Step]).0), [(1, 2), (1, 3), (1, 5), (1, 6)]);
        assert_eq!(places(&debug(src, &[], &[NextRow]).0), [(1, 2), (1, 5)]);
        assert_eq!(places(&debug(src, &[5], &[]).0), [(1, 5)]);
    }

    /// 入力の row 行目の line で止め、表を順に見る
    fn inspect_all(src: &str, line: usize, row: usize, budget: Option<usize>) -> Vec<(TableInfo, TableView)> {
        let script = crate::parser::parse_script(src).unwrap();
        let work = WorkDir::create(None).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let debugger = Arc::new(Debugger::new([line], move |p| tx.send(p).unwrap()));
        let mut opts = RunOptions { debug: Some(debugger.clone()), ..RunOptions::default() };
        if let Some(b) = budget {
            opts.memory_budget.bytes = b;
        }
        // 途中で失敗しても、止まっている実行を必ず終わらせる
        struct StopAtEnd(Arc<Debugger>);
        impl Drop for StopAtEnd {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        let wait = std::time::Duration::from_secs(20);
        std::thread::scope(|scope| {
            let _stop = StopAtEnd(debugger.clone());
            let run = scope.spawn(|| tokio::runtime::Runtime::new().unwrap().block_on(run_script_in(&script, &opts, &work, &mut |_| {})));
            let mut p: Pause = rx.recv_timeout(wait).unwrap();
            while p.row < row {
                debugger.command(Command::Continue);
                p = rx.recv_timeout(wait).unwrap();
            }
            let views = p.tables.iter().enumerate().map(|(i, t)| (t.clone(), debugger.inspect(Query { table: i, filter: String::new() }).unwrap().recv_timeout(wait).unwrap().unwrap())).collect();
            debugger.set_breakpoints([0usize; 0]);
            debugger.command(Command::Continue);
            run.join().unwrap().unwrap();
            // 動いていなければ質問できない
            assert!(debugger.inspect(Query { table: 0, filter: String::new() }).is_none());
            views
        })
    }

    #[test]
    fn 表の中身を見る() {
        let src = "STREAM sys.for keep=i rows=4;\n c = str(i);\n IF i = 3 THEN c = '3 ';\n OUTPUT work.m;\n OUTPUT work.m;\nRUN;\n\
STREAM sys.for keep=i rows=3;\n c = str(i);\n k = 1;\n LOOKUP work.m key=c keep=(i -> x);\n FOREACH work.m key=c keep=(i -> y);\n  z = y;\n END;\n\
 RECALL key=k keep=前;\n 前 = i;\n GROUPBY work.g key=k sum=i;\nRUN;\n";
        let some = |v: &str| Some(v.to_string());
        for budget in [None, Some(1)] {
            let v = inspect_all(src, 17, 3, budget);
            let labels: Vec<_> = v.iter().map(|(t, _)| (t.line, t.label.as_str())).collect();
            assert_eq!(labels, [(10, "LOOKUP work.m"), (11, "FOREACH work.m"), (14, "RECALL 前"), (16, "GROUPBY work.g")]);
            // 3行目は '3' で引くが、表には '3 ' しか無い
            let lookup = &v[0].1;
            assert_eq!((lookup.count, &lookup.key, lookup.found_total), (4, &vec![some("'3'")], 0));
            assert_eq!(lookup.near, [[some("'3 '"), some("3")]]);
            assert_eq!(lookup.rows.len(), 4);
            assert_eq!((v[0].0.keys.clone(), v[0].0.values.clone()), (vec!["c".to_string()], vec!["i".to_string()]));
            assert_eq!((v[1].1.count, v[1].1.rows.len()), (4, 8));
            // RECALL は行の終わりに覚え直すので、まだ前の行の値
            assert_eq!(v[2].1.found, [[some("1"), some("2")]]);
            if budget.is_none() {
                assert_eq!(v[3].1.rows, [[some("1"), some("6")]]);
            } else {
                assert!(v[3].1.notes[0].contains("ディスク"), "{:?}", v[3].1);
            }
        }
    }

    #[test]
    fn live_はデバッグできない() {
        let src = "BIND ds 対象 = (a_1);\nSTREAM sys.for keep=i rows=1;\n OUTPUT work.a_1;\nRUN;\nSTREAM @対象;\n n = i;\n GROUPBY work.b key=i sum=n;\nLIVE interval=1;\n";
        let e = debug(src, &[2], &[]).1.unwrap_err().to_string();
        assert!(e.contains("LIVE;"), "{e}");
    }
    /// 止まっている所で変数の値を書き換えると、その後の文と書き出しに効く。通すだけの入力の列も、書き換えた値が書かれる
    #[test]
    fn 変数の値を書き換える() {
        let dir = std::env::temp_dir().join(format!("etl_debug_set_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let folder = dir.to_string_lossy().replace('\\', "/");
        // 3行目（区分 = …）で止まる。i は入力の列（どの文も書き換えない）、名前は文字列、日は日付
        let src = format!("LIB_W t '{folder}';\nSTREAM sys.for keep=i rows=3; 名前 = 'a'; 日 = '2026-01-01'd; 実 = 1.5;\n  区分 = '小';\n  IF i > 100 THEN 区分 = '大';\n  OUTPUT t.o;\nRUN;\n");
        let script = crate::parser::parse_script(&src).unwrap();
        let work = WorkDir::create(None).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let debugger = Arc::new(Debugger::new([4usize], move |p| tx.send(p).unwrap()));
        let opts = RunOptions { debug: Some(debugger.clone()), ..RunOptions::default() };
        struct StopAtEnd(Arc<Debugger>);
        impl Drop for StopAtEnd {
            fn drop(&mut self) {
                self.0.stop();
            }
        }
        let wait = std::time::Duration::from_secs(20);
        let stats = std::thread::scope(|scope| {
            let _stop = StopAtEnd(debugger.clone());
            let run = scope.spawn(|| {
                let mut stats = Vec::new();
                let ran = tokio::runtime::Runtime::new().unwrap().block_on(run_script_in(&script, &opts, &work, &mut |e| {
                    if let StepEvent::Done(_, r) = e {
                        stats = r.stats.iter().map(|s| s.to_string()).collect();
                    }
                }));
                ran.map(|_| stats)
            });
            let p: Pause = rx.recv_timeout(wait).unwrap();
            assert_eq!((p.line, p.row), (4, 1));
            let set = |name: &str, text: &str| debugger.set_var(name, text).unwrap().recv_timeout(wait).unwrap();
            let value = |vars: &[PausedVar], name: &str| vars.iter().find(|v| v.name == name).unwrap().value.clone();
            // 1行目: i を 500 にすると、次の IF が真になる
            let vars = set("I", " 500 ").unwrap();
            assert_eq!(value(&vars, "i").as_deref(), Some("500"));
            assert_eq!(value(&set("名前", "null").unwrap(), "名前"), None);
            assert_eq!(value(&set("日", "2026-12-25").unwrap(), "日").as_deref(), Some("2026-12-25"));
            assert_eq!(value(&set("実", "2").unwrap(), "実").as_deref(), Some("2"));
            // 型に合わない値・無い変数は、理由を返して何も変えない
            assert!(set("i", "abc").unwrap_err().contains("整数として読めません"));
            assert!(set("日", "2026-02-30").unwrap_err().contains("日付として読めません"));
            assert!(set("無い", "1").unwrap_err().contains("変数「無い」がありません"));
            debugger.command(Command::Continue);
            // 2行目: 引用符で囲めば、null という文字列を入れられる
            let p: Pause = rx.recv_timeout(wait).unwrap();
            assert_eq!((p.row, value(&p.vars, "i").as_deref(), value(&p.vars, "名前").as_deref()), (2, Some("2"), Some("a")));
            assert_eq!(value(&set("名前", "'null'").unwrap(), "名前").as_deref(), Some("null"));
            debugger.set_breakpoints([0usize; 0]);
            debugger.command(Command::Continue);
            let stats = run.join().unwrap().unwrap();
            // 動いていなければ書き換えられない
            assert!(debugger.set_var("i", "1").is_none());
            stats
        });
        let note = stats.iter().find(|s| s.contains("デバッガで変数の値を書き換えました")).expect("統計で知らせる");
        assert!(note.contains("（5 件）") && note.contains("sys.for の 1 行目（4行目の直前）で I = 500"), "{note}");
        let view = crate::view::view_parquet(&dir.join("o.parquet"), None, 10, &std::sync::atomic::AtomicBool::new(false)).unwrap();
        let rows: Vec<String> = datafusion::arrow::util::pretty::pretty_format_batches(&view.rows).unwrap().to_string().lines().skip(3).take(3).map(|l| l.replace(' ', "")).collect();
        assert_eq!(rows, ["|500||2026-12-25|2.0|大|", "|2|null|2026-01-01|1.5|小|", "|3|a|2026-01-01|1.5|小|"]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
