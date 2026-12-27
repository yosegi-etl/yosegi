//! 実行の統計（spec §7）。1件ごとに、どの文のものか（行・文の名前）と、文章と、数値を持つ。
//!
//! ログ（コマンドの [統計] の行・エディタのログ）には文章を出し、エディタのツリーには、
//! 同じ文の統計を1つにまとめたもの（nodes）を渡す。どちらも同じ統計から作るので、食い違わない。

use std::collections::HashMap;
use std::time::Duration;

use crate::parser::{Stmt, Stream};

/// 表などが使ったメモリの見積もり（いちばん多かったとき）の名前
pub const MEMORY: &str = "メモリ（見積もり）";

/// 数値と単位
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Amount {
    /// 数（単位は「行」「件」「回」「個」など）
    Count(u64, &'static str),
    Bytes(u64),
    Time(Duration),
    /// 数ではない、決まった言葉（例: 並列化 YES ／ NO ※RECALL 使用により解除）
    Text(&'static str),
}

impl Amount {
    /// 画面に出す形（例: 1,234 行 ／ 1.5 MB ／ 0.012 秒）
    pub fn show(&self) -> String {
        match self {
            Amount::Count(n, unit) => format!("{} {unit}", with_commas(*n)),
            Amount::Bytes(n) => crate::memory::show_bytes(*n),
            Amount::Time(d) => format!("{:.3} 秒", d.as_secs_f64()),
            Amount::Text(text) => (*text).to_string(),
        }
    }
}

/// 3桁ごとに , を入れる
fn with_commas(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// 全体に対する割合（画面で横棒にする）
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Share {
    /// 割合（1.0 が全体。超えることもある）
    pub ratio: f64,
    pub of: Amount,
    pub level: Level,
}

/// 割合の見せ方
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    /// 内訳（多くても困らない）
    Plain,
    /// メモリの予算: 余裕がある
    Safe,
    /// メモリの予算に近い（WARN 以上）。データが増えると、ディスクに書き出すようになる
    Near,
    /// 予算を超えて、ディスクに書き出した
    Over,
}

/// メモリの予算のこの割合から、近いと知らせる
const WARN: f64 = 0.7;

/// 数値1つ（例: 読込行数 = 5 行）
#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    pub name: &'static str,
    pub amount: Amount,
    pub share: Option<Share>,
}

/// 統計1件
#[derive(Clone, PartialEq)]
pub struct Stat {
    /// 文の行番号（ステップ全体のことなら None）
    pub line: Option<usize>,
    /// 文の名前（例: LOOKUP 売上.顧客マスタ）。ステップ全体のことなら空
    pub title: String,
    /// ログに出す文章（空なら出さない。数値だけの統計）
    pub text: String,
    pub metrics: Vec<Metric>,
}

impl Stat {
    pub fn new(line: usize, title: impl Into<String>, text: impl Into<String>) -> Self {
        Stat { line: Some(line), title: title.into(), text: text.into(), metrics: Vec::new() }
    }

    /// ステップ全体の統計
    pub fn whole(text: impl Into<String>) -> Self {
        Stat { line: None, title: String::new(), text: text.into(), metrics: Vec::new() }
    }

    pub fn count(mut self, name: &'static str, n: impl TryInto<u64>, unit: &'static str) -> Self {
        self.metrics.push(Metric { name, amount: Amount::Count(n.try_into().unwrap_or(u64::MAX), unit), share: None });
        self
    }

    /// バイト数（0 は「測れていない・使っていない」なので付けない）
    pub fn bytes(mut self, name: &'static str, n: u64) -> Self {
        if n > 0 {
            self.metrics.push(Metric { name, amount: Amount::Bytes(n), share: None });
        }
        self
    }

    /// 数ではない、決まった言葉
    pub fn text(mut self, name: &'static str, text: &'static str) -> Self {
        self.metrics.push(Metric { name, amount: Amount::Text(text), share: None });
        self
    }

    pub fn time(mut self, name: &'static str, d: Duration) -> Self {
        self.metrics.push(Metric { name, amount: Amount::Time(d), share: None });
        self
    }

    /// 直前に付けた数値が、全体 of のどれだけか（内訳）。直前の数値が name でなければ（0 で付かなかったとき）何もしない
    pub fn part_of(mut self, name: &'static str, of: Amount) -> Self {
        let size = |a: Amount| match a {
            Amount::Count(n, _) | Amount::Bytes(n) => n as f64,
            Amount::Time(d) => d.as_secs_f64(),
            Amount::Text(_) => 0.0,
        };
        if let Some(m) = self.metrics.last_mut().filter(|m| m.name == name && size(of) > 0.0) {
            m.share = Some(Share { ratio: size(m.amount) / size(of), of, level: Level::Plain });
        }
        self
    }

    /// 表などが使ったメモリ。budget は使ってよい量。ratio は予算に対する割合
    /// （並列では、いちばん使ったスレッドの割合。スレッドごとに予算を超えるとディスクに書き出すため）。over は、ディスクに書き出したか
    pub fn memory(mut self, used: u64, budget: u64, ratio: f64, over: bool) -> Self {
        if used > 0 {
            let level = if over { Level::Over } else if ratio >= WARN { Level::Near } else { Level::Safe };
            self.metrics.push(Metric { name: MEMORY, amount: Amount::Bytes(used), share: Some(Share { ratio, of: Amount::Bytes(budget), level }) });
        }
        self
    }
}

impl std::ops::Deref for Stat {
    type Target = str;
    fn deref(&self) -> &str {
        &self.text
    }
}

impl std::fmt::Display for Stat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::fmt::Debug for Stat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?} {:?}", self.text, self.metrics.iter().map(|m| format!("{}={}", m.name, m.amount.show())).collect::<Vec<_>>())
    }
}

impl PartialEq<str> for Stat {
    fn eq(&self, other: &str) -> bool {
        self.text == other
    }
}

impl PartialEq<&str> for Stat {
    fn eq(&self, other: &&str) -> bool {
        self.text == *other
    }
}

/// 文1つ分にまとめた統計（ツリーの項目）
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub line: Option<usize>,
    pub title: String,
    /// 字下げの深さ（STREAM は 0、その中の文は 1、FOREACH の中の文は 1つずつ深くなる）
    pub depth: usize,
    pub metrics: Vec<Metric>,
    /// ログの文章（詳しい説明として添える）
    pub texts: Vec<String>,
}

/// 同じ文（行と名前が同じ）の統計を1つにまとめ、文の行の順に並べる（ステップ全体の分は最後）。
/// 同じ行に同じ文が2つあるときは、同じ名前の数値がもうあるかどうかで分ける
pub fn nodes(stream: &Stream, stats: &[Stat]) -> Vec<Node> {
    let mut depths = HashMap::from([(stream.line, 0)]);
    note_depths(&stream.body, 1, &mut depths);
    let mut out: Vec<Node> = Vec::new();
    for s in stats {
        let found = out.iter_mut().find(|n| n.line == s.line && n.title == s.title && !s.metrics.iter().any(|m| n.metrics.iter().any(|k| k.name == m.name)));
        let node = match found {
            Some(n) => n,
            None => {
                out.push(Node { line: s.line, title: s.title.clone(), depth: s.line.map_or(0, |l| depths.get(&l).copied().unwrap_or(1)), metrics: Vec::new(), texts: Vec::new() });
                out.last_mut().expect("直前に足した")
            }
        };
        node.metrics.extend(s.metrics.iter().cloned());
        if !s.text.is_empty() {
            node.texts.push(s.text.clone());
        }
    }
    out.sort_by_key(|n| n.line.unwrap_or(usize::MAX));
    out
}

/// 文ごとの統計を、Markdown の箇条書きにする（AI に渡す。文章は入れず、数値だけ）
pub fn numbers_markdown(nodes: &[Node]) -> String {
    let mut out = String::new();
    for n in nodes.iter().filter(|n| !n.metrics.is_empty()) {
        out += &match n.line {
            Some(l) => format!("- {l}行目 {}\n", n.title),
            None => "- ステップ全体\n".into(),
        };
        for m in &n.metrics {
            out += &format!("  - {}: {}", m.name, m.amount.show());
            if let Some(s) = m.share {
                let (what, note) = match s.level {
                    Level::Plain => ("", ""),
                    Level::Safe => ("使ってよい量 ", ""),
                    Level::Near => ("使ってよい量 ", "。上限に近い"),
                    Level::Over => ("使ってよい量 ", "。超えたので、ディスクに書き出した"),
                };
                out += &format!("（{what}{} の {}{note}）", s.of.show(), show_ratio(s.ratio));
            }
            out.push('\n');
        }
    }
    out
}

/// 割合を画面に出す形（例: 26% ／ 1% 未満）
pub fn show_ratio(ratio: f64) -> String {
    let percent = ratio * 100.0;
    if percent > 0.0 && percent < 1.0 { "1% 未満".into() } else { format!("{}%", percent.round()) }
}

/// 統計の出る文の、行 → 深さ（1行にいくつも書いたときは、最初の文の深さ）
fn note_depths(stmts: &[Stmt], depth: usize, out: &mut HashMap<usize, usize>) {
    for s in stmts {
        let line = match s {
            Stmt::Lookup(l) => l.line,
            Stmt::Output(o) => o.line,
            Stmt::GroupBy(g) => g.line,
            Stmt::Recall(r) => r.line,
            Stmt::ForEach(f) => f.spec.line,
            _ => 0,
        };
        if line > 0 {
            out.entry(line).or_insert(depth);
        }
        match s {
            Stmt::If(i) => {
                note_depths(&i.then, depth, out);
                note_depths(&i.else_, depth, out);
            }
            Stmt::ForEach(f) => note_depths(&f.body, depth + 1, out),
            // 値や変数の並びの繰り返しは統計を持たない（ツリーに出ない）ので、深くしない
            Stmt::Iterate(it) => note_depths(&it.body, depth, out),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 数値の箇条書き() {
        let node = |line, title: &str, s: Stat| Node { line, title: title.into(), depth: 0, metrics: s.metrics, texts: vec!["C:/秘密".into()] };
        let gb = 1u64 << 30;
        let nodes = [
            node(Some(2), "STREAM a.b", Stat::whole("").count("読込行数", 1234u64, "行").bytes("読込サイズ", gb).part_of("読込サイズ", Amount::Bytes(4 * gb))),
            node(Some(3), "RECALL", Stat::whole("").memory(gb, 100 * gb, 0.001, false).memory(8 * gb, 10 * gb, 0.8, false).memory(gb, gb, 1.0, true)),
            node(Some(4), "OUTPUT", Stat::whole("")),
            node(None, "", Stat::whole("").time("合計時間", Duration::from_millis(1500))),
        ];
        assert_eq!(
            numbers_markdown(&nodes),
            "- 2行目 STREAM a.b\n  - 読込行数: 1,234 行\n  - 読込サイズ: 1.0 GB（4.0 GB の 25%）\n\
             - 3行目 RECALL\n  - メモリ（見積もり）: 1.0 GB（使ってよい量 100.0 GB の 1% 未満）\n  - メモリ（見積もり）: 8.0 GB（使ってよい量 10.0 GB の 80%。上限に近い）\n  - メモリ（見積もり）: 1.0 GB（使ってよい量 1.0 GB の 100%。超えたので、ディスクに書き出した）\n\
             - ステップ全体\n  - 合計時間: 1.500 秒\n"
        );
    }

    #[test]
    fn 割合() {
        let s = Stat::whole("").bytes("読込サイズ", 25).part_of("読込サイズ", Amount::Bytes(100)).memory(70, 100, 0.7, false).memory(10, 100, 0.1, true);
        let shares: Vec<_> = s.metrics.iter().map(|m| m.share.map(|s| (s.ratio, s.level)).unwrap()).collect();
        assert_eq!(shares, [(0.25, Level::Plain), (0.7, Level::Near), (0.1, Level::Over)]);
        // 0 で付かなかった数値・全体が 0 のときは、割合も付けない
        let s = Stat::whole("").count("行", 5u64, "行").bytes("読込サイズ", 0).part_of("読込サイズ", Amount::Bytes(100)).part_of("行", Amount::Count(0, "行"));
        assert!(s.metrics.len() == 1 && s.metrics[0].share.is_none());
    }

    #[test]
    fn 同じ文の統計をまとめる() {
        let lookup = |n: u64| Stat::new(3, "LOOKUP a.m", format!("読み {n}")).count("読込行数", n, "行");
        let missed = |n: u64| Stat::new(3, "LOOKUP a.m", "").count("見つからなかった", n, "回");
        let stats = [Stat::whole("WORK"), lookup(1), lookup(2), Stat::new(1, "STREAM a.x", "s").bytes("メモリ", 0), missed(10), missed(20)];
        let p = crate::parser::parse("STREAM a.x;\n  FOREACH a.g key=k keep=v;\n    LOOKUP a.m key=k keep=x; LOOKUP a.m key=k keep=y;\n  END;\nRUN;").unwrap();
        let n = nodes(&p.stream, &stats);
        assert_eq!(n.iter().map(|n| n.depth).collect::<Vec<_>>(), [0, 2, 2, 0]);
        let shown: Vec<(Option<usize>, Vec<String>, usize)> =
            n.iter().map(|n| (n.line, n.metrics.iter().map(|m| m.amount.show()).collect(), n.texts.len())).collect();
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // 同じ行の同じ文は、出てきた順に組にする。文章の無い統計は数値だけ。0 バイトは出さない
        assert_eq!(shown, [(Some(1), vec![], 1), (Some(3), s(&["1 行", "10 回"]), 1), (Some(3), s(&["2 行", "20 回"]), 1), (None, vec![], 1)]);
        assert_eq!(Amount::Count(1234567, "行").show(), "1,234,567 行");
        assert_eq!(Amount::Count(123, "行").show(), "123 行");
    }
}
