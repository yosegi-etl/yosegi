//! デバッガで止まっている間に、参照データの表（LOOKUP・内側 FOREACH）・RECALL・GROUPBY の途中の中身を見る（spec §9）。
//! 本番の大きさの表を想定し、全部は渡さない: 今の値で引いた結果、似ているキー、キーの順の先頭 MAX_ROWS 行だけを返す。

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::time::{Duration, Instant};

use datafusion::error::Result;

use crate::group::merge_order;
use crate::pandora::show_value;
use crate::value::Value;

/// 一度に見せる行の数
pub const MAX_ROWS: usize = 100;
/// 「似ているキー」を見せる数
const MAX_NEAR: usize = 5;
/// 表をたどる時間の上限（大きな表では途中でやめて、そう知らせる）
const SCAN_TIME: Duration = Duration::from_secs(2);
/// 値の文字数の上限
const MAX_CHARS: usize = 200;

/// 見られる表1つ（止まったときに、一覧として画面に渡す）
#[derive(Debug, Clone, PartialEq)]
pub struct TableInfo {
    pub source: TableSource,
    /// 文の行番号と、見出し（例: LOOKUP 売上.顧客）
    pub line: usize,
    pub label: String,
    /// キーの列の名前と、引くときに使う変数（スロットと名前）
    pub keys: Vec<String>,
    pub key_slots: Vec<usize>,
    pub key_vars: Vec<String>,
    /// 値の列の名前
    pub values: Vec<String>,
    /// 参照データに where= がある（合わない行は表に入っていない）
    pub filtered: bool,
}

/// どの表か（番号は Plan の番号と同じ）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableSource {
    Lookup(usize),
    ForEach(usize),
    Recall(usize),
    GroupBy(usize),
}

/// 画面からの質問
#[derive(Debug, Clone)]
pub struct Query {
    /// 何番目の表か（Pause::tables の番号）
    pub table: usize,
    /// キーに含まれる文字（空なら絞らない。大文字小文字・全角半角・空白の違いは無視する）
    pub filter: String,
}

/// 表の1行（キー、続いて値。NULL は None。文字列は、空白が見えるように引用符で囲む）
pub type Row = Vec<Option<String>>;

/// 質問への答え
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TableView {
    /// キーの数
    pub count: usize,
    /// 今の PDV の値で引いたキー
    pub key: Row,
    /// それで見つかった行（MAX_ROWS まで）と、その全部の数
    pub found: Vec<Row>,
    pub found_total: usize,
    /// 見つからないとき: 空白・大文字小文字・全角半角・先頭の 0 だけが違うキー
    pub near: Vec<Row>,
    /// 表の行（キーの順の先頭）と、filter に合ったキーの数
    pub rows: Vec<Row>,
    pub matched: usize,
    /// 利用者に知らせること
    pub notes: Vec<String>,
}

/// 表をたどる関数に渡す: キーと、その行（値の並び）を作る関数。false を返したらやめる
pub(crate) type Visit<'a> = &'a mut dyn FnMut(&[Value], &mut dyn FnMut() -> Vec<Vec<Value>>) -> Result<bool>;

struct Item {
    key: Vec<Value>,
    rows: Vec<Vec<Value>>,
}

impl PartialEq for Item {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Item {}
impl PartialOrd for Item {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Item {
    fn cmp(&self, other: &Self) -> Ordering {
        merge_order(&self.key, &other.key)
    }
}

/// 質問への答えを作る。found は今の値で引いた結果、walk は表をたどる関数
pub(crate) fn view(
    count: usize,
    key: &[Value],
    found: Vec<Vec<Value>>,
    filter: &str,
    walk: impl FnOnce(Visit<'_>) -> Result<()>,
) -> Result<TableView> {
    let started = Instant::now();
    let filter = plain(filter);
    // 見つからなかったキーに似たものを探す（NULL を含むキーは、似たものも無い）
    let target: Option<Vec<String>> = (found.is_empty() && !key.iter().any(Value::is_null)).then(|| key.iter().map(rough).collect());
    let mut top: BinaryHeap<Item> = BinaryHeap::new();
    let mut near = Vec::new();
    let (mut seen, mut matched, mut all) = (0usize, 0usize, true);
    walk(&mut |k, rows| {
        seen += 1;
        if seen.is_multiple_of(1024) && started.elapsed() > SCAN_TIME {
            all = false;
            return Ok(false);
        }
        if let Some(t) = &target
            && near.len() < MAX_NEAR
            && k.iter().zip(t).all(|(v, t)| rough(v) == *t)
        {
            near.extend(rows().into_iter().take(1).map(|r| show_row(k, &r)));
        }
        if !filter.is_empty() && !k.iter().any(|v| plain(&text(v)).contains(&filter)) {
            return Ok(true);
        }
        matched += 1;
        // キーの順の先頭 MAX_ROWS 件だけを残す
        if top.len() < MAX_ROWS || top.peek().is_some_and(|last| merge_order(k, &last.key) == Ordering::Less) {
            top.push(Item { key: k.to_vec(), rows: rows() });
            if top.len() > MAX_ROWS {
                top.pop();
            }
        }
        Ok(true)
    })?;
    let mut view = TableView {
        count,
        key: key.iter().map(show).collect(),
        found_total: found.len(),
        found: found.iter().take(MAX_ROWS).map(|r| show_row(key, r)).collect(),
        near,
        rows: top.into_sorted_vec().iter().flat_map(|i| i.rows.iter().map(|r| show_row(&i.key, r))).take(MAX_ROWS).collect(),
        matched,
        notes: Vec::new(),
    };
    if !all {
        view.notes.push(format!("表が大きいため、{seen} 件のキーだけを調べました（下の一覧と「似ているキー」は、その中のものです）"));
    }
    Ok(view)
}

fn show(v: &Value) -> Option<String> {
    if v.is_null() {
        return None;
    }
    let s = show_value(v);
    Some(match s.char_indices().nth(MAX_CHARS) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s,
    })
}

fn show_row(key: &[Value], values: &[Value]) -> Row {
    key.iter().chain(values).map(show).collect()
}

/// 値の文字（引用符なし）
fn text(v: &Value) -> String {
    match v {
        Value::Str(s) => s.as_str().to_string(),
        v => show_value(v),
    }
}

/// 大文字小文字・全角半角（英数字と記号）・空白の違いを無くした形
fn plain(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_whitespace())
        .map(|c| match c {
            '！'..='～' => char::from_u32(c as u32 - 0xFEE0).expect("全角の英数字・記号に当たる半角がある"),
            c => c,
        })
        .flat_map(char::to_lowercase)
        .collect()
}

/// 似ているかを比べる形（plain に加えて、先頭の 0 も無くす）
fn rough(v: &Value) -> String {
    let s = plain(&text(v));
    match v {
        Value::Str(_) => s.trim_start_matches('0').to_string(),
        _ => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Value {
        Value::Str(v.into())
    }

    fn run(keys: &[&str], key: &str, filter: &str) -> TableView {
        let found = keys.iter().filter(|k| **k == key).map(|_| vec![Value::Int(1)]).collect();
        view(keys.len(), &[s(key)], found, filter, |visit| {
            for k in keys {
                visit(&[s(k)], &mut || vec![vec![Value::Int(1)]])?;
            }
            Ok(())
        })
        .unwrap()
    }

    fn first(rows: &[Row]) -> Vec<&str> {
        rows.iter().map(|r| r[0].as_deref().unwrap()).collect()
    }

    #[test]
    fn 似ているキー() {
        // 空白・全角・大文字小文字・先頭の 0 の違い。空白は引用符で見える
        let keys = ["C001 ", "ｃ００１", "C002", "xC001"];
        assert_eq!(first(&run(&keys, "C001", "").near), ["'C001 '", "'ｃ００１'"]);
        assert_eq!(first(&run(&["0012", "120"], "12", "").near), ["'0012'"]);
        // 見つかったときは探さない
        let v = run(&["C001", "C001 "], "C001", "");
        assert!(v.near.is_empty());
        assert_eq!((v.found_total, first(&v.found)), (1, vec!["'C001'"]));
    }

    #[test]
    fn 絞り込みと順番() {
        let v = run(&["b2", "a1", "B1"], "zz", "Ｂ");
        assert_eq!((first(&v.rows), v.matched, v.count), (vec!["'B1'", "'b2'"], 2, 3));
        // 多ければ、キーの順の先頭だけ
        let many: Vec<String> = (0..500).rev().map(|i| format!("{i:03}")).collect();
        let v = run(&many.iter().map(String::as_str).collect::<Vec<_>>(), "zz", "");
        assert_eq!((v.rows.len(), v.matched), (MAX_ROWS, 500));
        assert_eq!((first(&v.rows)[0], first(&v.rows)[99]), ("'000'", "'099'"));
    }
}
