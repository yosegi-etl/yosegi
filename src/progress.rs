//! 実行中のステップの進み具合（エディタのフローの図に出す）。
//!
//! エンジンは数を足すだけで、画面には送らない。見る側（エディタ）が、決まった間隔で snapshot を取る。
//! - 参照データの表（LOOKUP・FOREACH）を作っている間: どの文の表か、読んだ行数、表の大きさの見積もり
//! - 入力の行を処理している間: 処理した行数

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// 今している作業
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Work {
    /// 準備中（まだ何も読んでいない）
    #[default]
    Preparing,
    /// 参照データの表を作っている（文の行、LOOKUP / FOREACH、データセット名）
    Table { line: usize, how: &'static str, dataset: String },
    /// 入力の行を処理している
    Rows,
}

/// 進み具合の数（1ステップの分）
#[derive(Debug, Default)]
pub struct Progress {
    work: Mutex<Work>,
    /// 今作っている表に読んだ行数
    table_rows: AtomicU64,
    /// 今作っている表の、メモリの大きさの見積もり（バイト）
    table_bytes: AtomicU64,
    /// 今作っている表が使ってよいメモリ（バイト。これを超えるとディスクに置く）
    table_budget: AtomicU64,
    /// 今作っている表が、メモリに収まらずディスクに置くことになった
    table_spilled: AtomicBool,
    /// 作り終えた表
    tables: Mutex<Vec<TableDone>>,
    /// 処理した入力の行数
    input_rows: AtomicU64,
    /// 入力の全体の行数（分からなければ 0。Parquet を where= なしで読むときだけ分かる）
    input_total: AtomicU64,
    /// OUTPUT ごとの (出力先の名前, 書いた行数)。GROUPBY の付かないものだけ
    outputs: Mutex<Vec<(String, u64)>>,
    /// GROUPBY の付いた OUTPUT ごとの、集計の途中の様子
    groups: Mutex<Vec<GroupNow>>,
    /// RECALL の表（ステップの全部の RECALL・全部のワーカーを足したもの）。RECALL の無いステップは None
    recall: Mutex<Option<GroupNow>>,
    /// データセット型のバインド変数の、このステップでの値: (@名前, データセット名)
    aliases: Mutex<Vec<(String, Vec<String>)>>,
}

/// GROUPBY 1つの、集計の途中の様子（ワーカーごとの表を足したもの）
#[derive(Debug, Clone, PartialEq, Default)]
pub struct GroupNow {
    /// 出力先の名前
    pub dataset: String,
    /// 今メモリにあるグループの数（ワーカーごとに数えるので、合わせる前の数）
    pub groups: u64,
    /// メモリの大きさの見積もり
    pub bytes: u64,
    /// 使ってよいメモリ（ワーカーの分を足したもの）
    pub budget: u64,
    /// メモリに収まらず、途中の結果をディスクに書き出した
    pub spilled: bool,
}

/// 作り終えた参照データの表
#[derive(Debug, Clone, PartialEq)]
pub struct TableDone {
    /// 文の行
    pub line: usize,
    pub dataset: String,
    pub rows: u64,
    /// メモリの大きさの見積もり（ディスクに置いたときは、置く前に数えた分は捨てているので 0 に近い）
    pub bytes: u64,
    /// 使ってよいメモリ
    pub budget: u64,
    /// メモリに収まらず、ディスクに置いた
    pub spilled: bool,
}

/// ある時点の進み具合
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub work: Work,
    pub table_rows: u64,
    pub table_bytes: u64,
    pub table_budget: u64,
    pub table_spilled: bool,
    pub tables: Vec<TableDone>,
    pub input_rows: u64,
    /// 入力の全体の行数（分からなければ None）
    pub input_total: Option<u64>,
    /// OUTPUT ごとの (出力先の名前, 書いた行数)
    pub outputs: Vec<(String, u64)>,
    pub groups: Vec<GroupNow>,
    /// RECALL の表（groups はメモリにあるキーの数。dataset は空）
    pub recall: Option<GroupNow>,
    /// データセット型のバインド変数の、このステップでの値: (@名前, データセット名)。
    /// ほかの名前はどれも実際のデータセット名なので、スクリプトに書いた @名前 と結ぶのに使う
    pub aliases: Vec<(String, Vec<String>)>,
}

tokio::task_local! {
    /// 表を作っている間の進み具合の置き場（表を作る関数の引数を増やさずに、読む所から数を足す）
    static CURRENT: Arc<Progress>;
}

impl Progress {
    /// ステップを始める（前のステップの数を消す）
    pub fn reset(&self) {
        *self.work.lock().unwrap() = Work::Preparing;
        self.tables.lock().unwrap().clear();
        self.table_rows.store(0, Ordering::Relaxed);
        self.table_bytes.store(0, Ordering::Relaxed);
        self.input_rows.store(0, Ordering::Relaxed);
        self.input_total.store(0, Ordering::Relaxed);
        self.outputs.lock().unwrap().clear();
        self.groups.lock().unwrap().clear();
        *self.recall.lock().unwrap() = None;
        self.aliases.lock().unwrap().clear();
    }

    /// データセット型のバインド変数の、このステップでの値
    pub fn set_aliases(&self, aliases: Vec<(String, Vec<String>)>) {
        *self.aliases.lock().unwrap() = aliases;
    }

    /// このステップには RECALL がある（budget は、RECALL の全部が使ってよいメモリ）
    pub fn set_recall(&self, budget: usize) {
        *self.recall.lock().unwrap() = Some(GroupNow { budget: budget as u64, ..GroupNow::default() });
    }

    /// RECALL の表が、前に知らせたときから keys 個・bytes バイト変わった
    pub fn change_recall(&self, keys: i64, bytes: i64, spilled: bool) {
        if let Some(r) = self.recall.lock().unwrap().as_mut() {
            r.groups = r.groups.saturating_add_signed(keys);
            r.bytes = r.bytes.saturating_add_signed(bytes);
            r.spilled |= spilled;
        }
    }

    /// このステップの書き出し先（GROUPBY の付かない OUTPUT）
    pub fn set_outputs(&self, names: impl IntoIterator<Item = String>) {
        *self.outputs.lock().unwrap() = names.into_iter().map(|n| (n, 0)).collect();
    }

    /// 何番目かの OUTPUT に、rows 行を書いた
    pub fn add_output(&self, output: usize, rows: usize) {
        if let Some(o) = self.outputs.lock().unwrap().get_mut(output) {
            o.1 += rows as u64;
        }
    }

    /// このステップの GROUPBY（出力先の名前と、使ってよいメモリ）
    pub fn set_groups(&self, groups: impl IntoIterator<Item = (String, usize)>) {
        *self.groups.lock().unwrap() = groups.into_iter().map(|(dataset, budget)| GroupNow { dataset, budget: budget as u64, ..GroupNow::default() }).collect();
    }

    /// 何番目かの GROUPBY の表が、前に知らせたときから groups 個・bytes バイト変わった（減ることもある）
    pub fn change_group(&self, group: usize, groups: i64, bytes: i64, spilled: bool) {
        if let Some(g) = self.groups.lock().unwrap().get_mut(group) {
            g.groups = g.groups.saturating_add_signed(groups);
            g.bytes = g.bytes.saturating_add_signed(bytes);
            g.spilled |= spilled;
        }
    }

    /// 入力の全体の行数が分かった
    pub fn set_input_total(&self, rows: u64) {
        self.input_total.store(rows, Ordering::Relaxed);
    }

    /// 参照データの表を作る間、f の中で読んだ行数と大きさを数える
    /// budget は、この表が使ってよいメモリ（バイト）
    pub async fn table<T>(self: &Arc<Self>, line: usize, how: &'static str, dataset: &str, budget: usize, f: impl std::future::Future<Output = T>) -> T {
        self.table_rows.store(0, Ordering::Relaxed);
        self.table_bytes.store(0, Ordering::Relaxed);
        self.table_budget.store(budget as u64, Ordering::Relaxed);
        self.table_spilled.store(false, Ordering::Relaxed);
        *self.work.lock().unwrap() = Work::Table { line, how, dataset: dataset.to_string() };
        let out = CURRENT.scope(self.clone(), f).await;
        let done = TableDone {
            line,
            dataset: dataset.to_string(),
            rows: self.table_rows.load(Ordering::Relaxed),
            bytes: self.table_bytes.load(Ordering::Relaxed),
            budget: budget as u64,
            spilled: self.table_spilled.load(Ordering::Relaxed),
        };
        self.tables.lock().unwrap().push(done);
        *self.work.lock().unwrap() = Work::Preparing;
        out
    }

    /// 入力の行の処理を始める
    pub fn rows(&self) {
        *self.work.lock().unwrap() = Work::Rows;
    }

    /// 入力の行を処理した
    pub fn add_input(&self, rows: usize) {
        self.input_rows.fetch_add(rows as u64, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            work: self.work.lock().unwrap().clone(),
            table_rows: self.table_rows.load(Ordering::Relaxed),
            table_bytes: self.table_bytes.load(Ordering::Relaxed),
            table_budget: self.table_budget.load(Ordering::Relaxed),
            table_spilled: self.table_spilled.load(Ordering::Relaxed),
            tables: self.tables.lock().unwrap().clone(),
            input_rows: self.input_rows.load(Ordering::Relaxed),
            input_total: Some(self.input_total.load(Ordering::Relaxed)).filter(|n| *n > 0),
            outputs: self.outputs.lock().unwrap().clone(),
            groups: self.groups.lock().unwrap().clone(),
            recall: self.recall.lock().unwrap().clone(),
            aliases: self.aliases.lock().unwrap().clone(),
        }
    }
}

/// 今作っている表に、参照データを rows 行読んだ（表を作っている間でなければ何もしない）
pub(crate) fn table_rows(rows: usize) {
    let _ = CURRENT.try_with(|p| p.table_rows.fetch_add(rows as u64, Ordering::Relaxed));
}

/// 今作っている表の、大きさの見積もり（バイト）
pub(crate) fn table_bytes(bytes: usize) {
    let _ = CURRENT.try_with(|p| p.table_bytes.store(bytes as u64, Ordering::Relaxed));
}

/// 今作っている表の大きさの見積もりに、bytes を足す（表の本体のほかに作るもの。ベクトルの索引など）
pub(crate) fn table_more_bytes(bytes: usize) {
    let _ = CURRENT.try_with(|p| p.table_bytes.fetch_add(bytes as u64, Ordering::Relaxed));
}

/// メモリに収まらず、初めから読み直してディスクに置く（行数を数え直す。大きさは 0 に戻す）
pub(crate) fn table_restart() {
    let _ = CURRENT.try_with(|p| {
        p.table_rows.store(0, Ordering::Relaxed);
        p.table_bytes.store(0, Ordering::Relaxed);
        p.table_spilled.store(true, Ordering::Relaxed);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn 表を作る間の数と_入力の行数() {
        let p = Arc::new(Progress::default());
        // 表を作っている間でなければ、足しても何も起きない
        table_rows(5);
        assert_eq!(p.snapshot().work, Work::Preparing);
        p.table(3, "LOOKUP", "a.顧客", 8192, async {
            table_rows(100);
            table_rows(20);
            table_bytes(4096);
            let s = p.snapshot();
            assert_eq!((s.work, s.table_rows, s.table_bytes, s.table_budget), (Work::Table { line: 3, how: "LOOKUP", dataset: "a.顧客".into() }, 120, 4096, 8192));
        })
        .await;
        p.rows();
        p.add_input(7);
        let s = p.snapshot();
        let done = TableDone { line: 3, dataset: "a.顧客".into(), rows: 120, bytes: 4096, budget: 8192, spilled: false };
        assert_eq!((s.work, s.tables, s.input_rows), (Work::Rows, vec![done], 7));
        // メモリに収まらなかった表は、数え直して、ディスクに置いたと分かる
        p.table(5, "FOREACH", "a.明細", 100, async {
            table_rows(50);
            table_restart();
            table_rows(60);
        })
        .await;
        let spilled = &p.snapshot().tables[1];
        assert_eq!((spilled.rows, spilled.bytes, spilled.spilled), (60, 0, true));
        p.reset();
        let s = p.snapshot();
        assert_eq!((s.work, s.table_rows, s.table_bytes, s.tables.len(), s.input_rows), (Work::Preparing, 0, 0, 0, 0));
    }
}
