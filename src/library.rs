//! ライブラリ（LIB）とデータセット名の解決（リファレンス 4章）。
//!
//! - `ライブラリ名.データセット名` → `ライブラリのフォルダ/データセット名.parquet`（読み込みでは `.vds` も探す）
//! - ライブラリ名を省略した1レベル名は `work` ライブラリ
//! - ライブラリ名は大文字小文字を区別しない
//! - `work` は実行ごとのセッション固有フォルダ。WorkDir が破棄されるときに削除する
//! - `sys` はシステム仮想データセット用の予約ライブラリ（LIB で定義できず、Parquet の読み書きにも使えない）
//! - `LIB 名前 's3://バケット/フォルダ';` は S3 のライブラリ（読み込みだけ。remote.rs）。実行の初めに接続して一覧を取る

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion::error::{DataFusionError, Result};

use crate::parser::Libname;
use crate::remote::{self, S3Lib, S3Options};
use crate::sys_ds::SYS;

pub const WORK: &str = "work";

fn plan_err(message: String) -> DataFusionError {
    DataFusionError::Plan(message)
}

/// work ライブラリ用のセッション固有フォルダ。破棄（drop）されるときに中身ごと削除する。
/// 中に鍵ファイル（LOCK_FILE）を置いて、実行中は鍵をかけておく。強制終了などで消せずに残っても、
/// プロセスが終われば OS が鍵を外すので、次に作るときに「鍵がかけられる＝持ち主はもういない」と分かって消せる（spec §8）
pub struct WorkDir {
    path: PathBuf,
    /// 鍵をかけた鍵ファイル（消すときに先に閉じる）
    lock: Option<std::fs::File>,
    /// 作る前に消した、前の実行の残りのフォルダの数
    cleaned: usize,
}

/// 作業フォルダの名前の始まり（SAS の _TD にならう）
const WORK_PREFIX: &str = "_TD";
/// 作業フォルダの中の鍵ファイルの名前
const LOCK_FILE: &str = ".yosegi.lock";
/// 作りかけの作業フォルダの名前の始まり（Windows 以外）。鍵をかけ終えてから _TD... に名前を変える
/// （鍵をかける前のフォルダを、ほかの実行の後片付けが「前の実行の残り」と見なさないように）
const NEW_PREFIX: &str = "_NEW_TD";
/// 作りかけのまま残ったフォルダ（作っている途中で強制終了した）を消すまでの時間
const NEW_STALE_AFTER: std::time::Duration = std::time::Duration::from_secs(60 * 60);

/// root の中の、前の実行の残りの作業フォルダを消し、消した数を返す。
/// 消すのは、名前が _TD で始まり、中に鍵ファイルがあって、その鍵がかけられる（持ち主のプロセスが終わっている）ものだけ。
/// 鍵ファイルの無いフォルダ（SAS の作業フォルダなど）には触れない。
/// 作りかけの名前（_NEW_TD...）のフォルダは、作ってから1時間たったものだけを消す（今まさに作っているものに触れない）
pub fn clean_stale(root: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(root) else { return 0 };
    let mut cleaned = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !path.is_dir() {
            continue;
        }
        if name.starts_with(NEW_PREFIX) {
            let old = entry.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok());
            if !old.is_some_and(|age| age >= NEW_STALE_AFTER) {
                continue;
            }
        } else if !name.starts_with(WORK_PREFIX) {
            continue;
        }
        let Ok(lock) = std::fs::OpenOptions::new().read(true).write(true).open(path.join(LOCK_FILE)) else { continue };
        // 鍵がかけられない＝ほかのプロセスが使っている
        if lock.try_lock().is_err() {
            continue;
        }
        drop(lock);
        if std::fs::remove_dir_all(&path).is_ok() {
            cleaned += 1;
        }
    }
    cleaned
}

impl WorkDir {
    /// work ルートの下にセッション固有のフォルダを作る（root 省略時は OS の一時フォルダ）
    pub fn create(root: Option<&Path>) -> Result<Self> {
        // root を省いた場合は OS の一時フォルダ（テストなど、ライブラリとして使うとき）。
        // 実行ファイル（main）は、既定で exe と同じフォルダの work を渡す
        let root = root.map(Path::to_path_buf).unwrap_or_else(std::env::temp_dir);
        if !root.is_dir() {
            return Err(plan_err(format!(
                "work ルートのフォルダがありません: {}",
                root.display()
            )));
        }
        // SAS の _TD<プロセスID> にならい、プロセスID・時刻（ナノ秒）・連番でセッション固有の名前にする
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = SEQ.fetch_add(1, AtomicOrdering::Relaxed);
        let cleaned = clean_stale(&root);
        let name = format!("{}_{nanos:x}_{seq}", std::process::id());
        let path = root.join(format!("{WORK_PREFIX}{name}"));
        // 鍵をかける前のフォルダを、ほかの実行の後片付けが「前の実行の残り」と見なして、鍵を奪ったり消したりしないようにする
        let (lock, made) = create_locked(&root, &name, &path)?;
        let lock = lock.try_lock().map(|()| lock).map_err(|e| {
            let _ = std::fs::remove_dir_all(&made);
            plan_err(format!("作業フォルダの鍵をかけられません: {}（{e}）", made.display()))
        })?;
        if made != path {
            if let Err(e) = std::fs::rename(&made, &path) {
                drop(lock);
                let _ = std::fs::remove_dir_all(&made);
                return Err(e.into());
            }
        }
        Ok(Self { path, lock: Some(lock), cleaned })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 作る前に消した、前の実行の残りのフォルダの数
    pub fn cleaned(&self) -> usize {
        self.cleaned
    }

    /// 中身を空にする（鍵ファイルは残す）。エディタのように work を使い続けるとき、実行をやり直す前に呼ぶ
    pub fn clear(&self) -> Result<()> {
        for entry in std::fs::read_dir(&self.path)? {
            let entry = entry?;
            if entry.file_name() == LOCK_FILE {
                continue;
            }
            let path = entry.path();
            let removed = if path.is_dir() { std::fs::remove_dir_all(&path) } else { std::fs::remove_file(&path) };
            removed.map_err(|e| plan_err(format!("work の「{}」を消せません: {e}（ほかのアプリで開いていないか確かめてください）", path.display())))?;
        }
        Ok(())
    }
}

/// 作業フォルダと鍵ファイルを作り、(鍵ファイル, 作ったフォルダ) を返す（鍵はまだかけていない）。
/// Windows: 鍵ファイルを、ほかから開けないように作る（後片付けは開けないので、鍵をかけるまでの間も触れない）。
/// 中のファイルを開いたままのフォルダは名前を変えられないので、はじめから _TD... の名前で作る
#[cfg(windows)]
fn create_locked(_root: &Path, _name: &str, path: &Path) -> std::io::Result<(std::fs::File, PathBuf)> {
    use std::os::windows::fs::OpenOptionsExt;
    std::fs::create_dir(path)?;
    let lock = std::fs::OpenOptions::new().read(true).write(true).create_new(true).share_mode(0).open(path.join(LOCK_FILE));
    match lock {
        Ok(lock) => Ok((lock, path.to_path_buf())),
        Err(e) => {
            let _ = std::fs::remove_dir_all(path);
            Err(e)
        }
    }
}

/// Windows 以外: ほかから開けないようにはできないので、作りかけの名前（_NEW_TD...）で作り、鍵をかけてから名前を変える
#[cfg(not(windows))]
fn create_locked(root: &Path, name: &str, _path: &Path) -> std::io::Result<(std::fs::File, PathBuf)> {
    let new = root.join(format!("{NEW_PREFIX}{name}"));
    std::fs::create_dir(&new)?;
    match std::fs::File::create(new.join(LOCK_FILE)) {
        Ok(lock) => Ok((lock, new)),
        Err(e) => {
            let _ = std::fs::remove_dir_all(&new);
            Err(e)
        }
    }
}

impl Drop for WorkDir {
    fn drop(&mut self) {
        // 鍵ファイルを閉じてから消す（Windows は開いているファイルを消せない）
        drop(self.lock.take());
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// ライブラリ名 → フォルダ の対応表
pub struct Libraries {
    /// キーは小文字にそろえたライブラリ名
    folders: HashMap<String, PathBuf>,
    /// ライブラリに書いてよいこと（キーは小文字にそろえたライブラリ名。work は入れない＝いつでも書ける）
    access: HashMap<String, crate::parser::Access>,
    /// S3 に上げるもの（出力先が S3 のライブラリ。手元の work に書き終えてから上げる）
    staged: std::sync::Mutex<Vec<Staged>>,
    /// ライブラリ名（LIB に書いたとおり。書いた順で、最後が work。sys.ds の並び）
    names: Vec<String>,
    /// S3 のライブラリ（キーは小文字にそろえたライブラリ名）
    remotes: HashMap<String, S3Lib>,
    /// CSV を読むライブラリの、CSV の読み方（キーは小文字にそろえたライブラリ名）
    csv: HashMap<String, crate::parser::CsvDef>,
    /// CSV_W ／ CSV_A のライブラリの、書くときの文字コード
    csv_encoding: HashMap<String, crate::parser::CsvOutEncoding>,
    /// DB のライブラリ（ODBC ／ ODBC_A ／ ODBC_W）の、つなぎ方（キーは小文字にそろえたライブラリ名）
    odbc: HashMap<String, crate::parser::OdbcLib>,
    /// HIVE 形式の Parquet を読むライブラリ（HIVE。小文字にそろえたライブラリ名）
    hive: std::collections::HashSet<String>,
    /// CSV の読めなかった値の記録（1回の実行の分。spec §3B）
    pub csv_notes: std::sync::Arc<crate::csv::CsvNotes>,
    /// 今のステップの STREAM の rownum=: (行番号を入れる変数の名前, STREAM が読むデータセットの名前)。
    /// ステップを始めるときに入れ直す。CSV・Excel を読むとき、ここに名前のあるデータセットに、行番号の列を付ける
    pub rownum: std::sync::Mutex<Option<(String, Vec<String>)>>,
    /// 足している途中の印（.rollback）が残っていて、足す前の部分だけを読んだデータセット: (データセット名, 読んだ長さ, ファイルの長さ)。
    /// 1回の実行の分（src/append.rs。実行の終わりにパンドラの箱に入れる）
    pub pending_notes: std::sync::Arc<std::sync::Mutex<Vec<(String, u64, u64)>>>,
    /// 更新分（UPDATE・DELETE。src/update.rs）を重ねて読んだデータセット: (データセット名, 重ねた版, 更新分の行の数, 消した行の数)。
    /// 1回の実行の分（実行の終わりに統計に出す）
    pub update_notes: std::sync::Arc<std::sync::Mutex<Vec<(String, u32, u64, u64)>>>,
}

/// S3 に上げるもの1つ
struct Staged {
    /// 手元に書くファイル（work の中）
    local: PathBuf,
    /// ライブラリ名（小文字）と、データセットの名前
    lib: String,
    member: String,
    /// APPEND で今あるオブジェクトに足すとき: 足す前に調べた (長さ, 版)
    existing: Option<(u64, Option<String>)>,
    /// HIVE のライブラリのデータセット（local はフォルダ）のとき: OUTPUT で置き換えるか（APPEND なら false）
    hive: Option<bool>,
}

/// S3 の場所か（'s3://...'）
fn is_s3(path: &str) -> bool {
    path.get(..5).is_some_and(|p| p.eq_ignore_ascii_case("s3://"))
}

impl Libraries {
    /// LIB 文と work フォルダから対応表を作り、S3 のライブラリに接続する（実行のときはこちら）
    pub async fn open(libnames: &[Libname], work: &Path) -> Result<Self> {
        let mut libs = Self::new(libnames, work)?;
        // 同じ名前は後の定義が有効（後で S3 でないフォルダに定義し直していれば、そちら）
        let targets: Vec<&Libname> = libnames
            .iter()
            .enumerate()
            .filter(|(i, lib)| is_s3(&lib.path) && !libnames[i + 1..].iter().any(|l| l.name.to_lowercase() == lib.name.to_lowercase()))
            .map(|(_, lib)| lib)
            .collect();
        // 接続の準備（リージョンを調べる・一覧を取る）は、往復の待ち時間が長いので、ライブラリをまとめて同時に行う
        let connected = futures::future::try_join_all(targets.iter().map(|lib| {
            let options = S3Options { anonymous: lib.anonymous, region: lib.region.clone(), endpoint: lib.endpoint.clone() };
            async move { remote::connect(&lib.name, &lib.path, &options, lib.hive).await }
        }))
        .await?;
        for (lib, mut s3) in targets.into_iter().zip(connected) {
            let key = lib.name.to_lowercase();
            // 同じバケットのライブラリとは接続を共有する（DataFusion にはバケットごとに1つだけ登録できるため）
            if let Some(other) = libs.remotes.values().find(|o| o.bucket == s3.bucket) {
                if other.options != s3.options {
                    return Err(plan_err(format!(
                        "LIB {}: バケット「{}」は LIB {} でも使っていて、anonymous / region= の書き方が違います（同じバケットは同じ書き方にしてください）",
                        lib.name, s3.bucket, other.name
                    )));
                }
                s3.store = other.store.clone();
            }
            libs.remotes.insert(key, s3);
        }
        Ok(libs)
    }

    /// S3 のライブラリ（名前の順）
    pub fn remotes(&self) -> Vec<&S3Lib> {
        let mut libs: Vec<&S3Lib> = self.remotes.values().collect();
        libs.sort_by(|a, b| a.name.cmp(&b.name));
        libs
    }

    /// データセットが S3 のライブラリにあれば、(ライブラリ, データセット名)
    /// （HIVE のライブラリは、hive_remote で扱う）
    pub fn remote<'a>(&self, dataset: &'a str) -> Option<(&S3Lib, &'a str)> {
        let (lib, member) = dataset.split_once('.')?;
        if self.is_hive(lib) {
            return None;
        }
        Some((self.remotes.get(&lib.to_lowercase())?, member))
    }

    /// S3 にある HIVE のライブラリのデータセットに書くときの、手元（work）のフォルダ
    pub fn hive_stage(&self, dataset: &str) -> PathBuf {
        let (lib, member) = dataset.split_once('.').unwrap_or(("", dataset));
        self.folders[WORK].join(format!("_s3hive_{}_{member}", lib.to_lowercase()))
    }

    /// データセットが、S3 にある HIVE のライブラリのものなら、(ライブラリ, データセット名)
    pub fn hive_remote<'a>(&self, dataset: &'a str) -> Option<(&S3Lib, &'a str)> {
        let (lib, member) = dataset.split_once('.')?;
        if !self.is_hive(lib) {
            return None;
        }
        Some((self.remotes.get(&lib.to_lowercase())?, member))
    }

    /// LIB 文と work フォルダから対応表を作る。フォルダが無い場合や work の再定義はエラー。
    /// S3 のライブラリは open で接続する（ここでは名前を確かめるだけ）
    pub fn new(libnames: &[Libname], work: &Path) -> Result<Self> {
        let mut folders = HashMap::new();
        let mut access = HashMap::new();
        let mut csv = HashMap::new();
        let mut csv_encoding = HashMap::new();
        let mut odbc = HashMap::new();
        let mut hive = std::collections::HashSet::new();
        folders.insert(WORK.to_string(), work.to_path_buf());
        // バインド変数の置き場（work の下の bind フォルダ。バインド変数 1 つが、Parquet 1 つ）。足すことだけができる
        // （直す・消すのは、STREAM bind.名前; のステップの UPDATE・DELETE。置き換える OUTPUT は、構文で断っている）
        let bind = crate::parser::BIND_LIB.to_string();
        // work が本当にあるときだけ、フォルダを作る（エディタの補完などは、work 無しで呼ぶ）
        if work.is_dir() {
            let _ = std::fs::create_dir_all(work.join(&bind));
        }
        folders.insert(bind.clone(), work.join(&bind));
        access.insert(bind.clone(), crate::parser::Access::Append);
        for lib in libnames {
            let key = lib.name.to_lowercase();
            if key == bind {
                return Err(plan_err("bind ライブラリはバインド変数の置き場なので、LIB で定義できません（バインド変数は、BIND 型 名前; で宣言します）".into()));
            }
            access.insert(key.clone(), lib.access); // 同じ名前は後の定義が有効
            if key == WORK {
                return Err(plan_err(
                    "work ライブラリは LIB で再定義できません（場所は --work=フォルダ で指定します）"
                        .into(),
                ));
            }
            if key == SYS {
                return Err(plan_err(
                    "sys ライブラリはシステム仮想データセット用の予約ライブラリなので、LIB で定義できません".into(),
                ));
            }
            if key == crate::sys_ds::YOUTUBE {
                return Err(plan_err("youtube ライブラリは YouTube Data API 用の予約ライブラリなので、LIB で定義できません".into()));
            }
            // 同じ名前は後の定義が有効（CSV かどうかも）
            match &lib.csv {
                Some(def) => csv.insert(key.clone(), def.clone()),
                None => csv.remove(&key),
            };
            csv_encoding.insert(key.clone(), lib.csv_encoding.unwrap_or(crate::parser::CsvOutEncoding::Utf8));
            if lib.hive {
                hive.insert(key.clone());
            } else {
                hive.remove(&key);
            }
            // DB のライブラリには、フォルダが無い（ここでは、つながない。表を使うときにつなぐ）
            match &lib.odbc {
                Some(def) => {
                    odbc.insert(key.clone(), def.clone());
                    folders.insert(key.clone(), PathBuf::from(format!("<odbc>/{key}")));
                    continue;
                }
                None => odbc.remove(&key),
            };
            if is_s3(&lib.path) {
                folders.remove(&key); // 前のフォルダの定義を取り消す（後の定義が有効）
                continue;
            }
            let path = PathBuf::from(&lib.path);
            // EXCEL のライブラリの場所は、Excel のファイル
            if lib.csv.as_ref().is_some_and(|d| d.excel.is_some()) {
                if !path.is_file() {
                    return Err(plan_err(format!("EXCEL {}: ファイルが存在しません: {}", lib.name, lib.path)));
                }
                folders.insert(key, path);
                continue;
            }
            if !path.is_dir() {
                return Err(plan_err(format!(
                    "{} {}: フォルダが存在しません: {}",
                    match (&lib.csv, lib.access) {
                        (Some(_), crate::parser::Access::Write) => "CSV_W",
                        (Some(_), crate::parser::Access::Append) => "CSV_A",
                        (Some(_), crate::parser::Access::Read) => "CSV",
                        (None, _) if lib.hive => "HIVE",
                        (None, _) => "LIB",
                    }, lib.name, lib.path
                )));
            }
            folders.insert(key, path); // 同じ名前は後の定義で上書き
        }
        let mut names: Vec<String> = Vec::new();
        for lib in libnames {
            names.retain(|n| n.to_lowercase() != lib.name.to_lowercase());
            names.push(lib.name.clone());
        }
        names.push(WORK.to_string());
        names.push(crate::parser::BIND_LIB.to_string());
        Ok(Self { folders, access, staged: Default::default(), names, remotes: HashMap::new(), csv, csv_encoding, odbc, hive, csv_notes: Default::default(), rownum: Default::default(), pending_notes: Default::default(), update_notes: Default::default() })
    }

    /// データセット名（1レベル名 or ライブラリ名.データセット名）から Parquet ファイルのパスを求める
    /// 出力先 dataset に書いてよいか（OUTPUT は write、APPEND は append か write の付いたライブラリにだけ。work はいつでも書ける）。
    /// shown は、エラーに出す文（「OUTPUT 結果.明細」）
    pub fn check_access(&self, dataset: &str, append: bool, shown: &str) -> Result<()> {
        use crate::parser::Access;
        let Some((lib, _)) = dataset.split_once('.') else { return Ok(()) };
        // work と、バインド変数の置き場（bind。足す・直す・消すだけ。置き換える OUTPUT・GROUPBY は、構文で断っている）は、いつでも書ける
        if lib.eq_ignore_ascii_case(WORK) || lib.eq_ignore_ascii_case(crate::parser::BIND_LIB) {
            return Ok(());
        }
        let Some(access) = self.access.get(&lib.to_lowercase()) else { return Ok(()) }; // 定義されていないライブラリは、resolve がエラーにする
        if self.is_excel(lib) {
            return Err(plan_err(format!("{shown}: ライブラリ「{lib}」は Excel を読むライブラリなので、書けません（EXCEL のライブラリは、読むだけです）")));
        }
        // 文の名前と、その後ろに書くもの（フォルダのライブラリか、DB のライブラリか）
        let (a, w, place) = if self.is_odbc(lib) { ("ODBC_A", "ODBC_W", "接続の文字列") } else if self.is_csv(lib) { ("CSV_A", "CSV_W", "フォルダ") } else if self.is_hive(lib) { ("HIVE_A", "HIVE_W", "フォルダ") } else { ("LIB_A", "LIB_W", "フォルダ") };
        match (access, append) {
            (Access::Write, _) | (Access::Append, true) => Ok(()),
            (Access::Read, true) => Err(plan_err(format!(
                "{shown}: ライブラリ「{lib}」は読むだけのライブラリです。行を足すには、{a} {lib} '{place}'; と書きます（{w} でも足せます）"
            ))),
            (Access::Read, false) => Err(plan_err(format!(
                "{shown}: ライブラリ「{lib}」は読むだけのライブラリです。書き出すには、{w} {lib} '{place}'; と書きます"
            ))),
            (Access::Append, false) => Err(plan_err(format!(
                "{shown}: ライブラリ「{lib}」は、行を足すことだけができます（{a}）。OUTPUT で置き換えるには、{w} にします"
            ))),
        }
    }

    pub fn resolve(&self, dataset: &str) -> Result<PathBuf> {
        let (lib, member) = match dataset.split_once('.') {
            Some((lib, member)) => (lib, member),
            None => (WORK, dataset),
        };
        if lib.is_empty() || member.is_empty() || member.contains('.') {
            return Err(plan_err(format!(
                "データセット名「{dataset}」の書き方が正しくありません（ライブラリ名.データセット名）"
            )));
        }
        if lib.eq_ignore_ascii_case(crate::sys_ds::YOUTUBE) {
            return Err(plan_err(format!("データセット「{dataset}」: youtube ライブラリは YouTube Data API を読むためのものなので、書き出しには使えません")));
        }
        if lib.eq_ignore_ascii_case(SYS) {
            return Err(plan_err(format!(
                "データセット「{dataset}」: sys ライブラリはシステム仮想データセット用なので、Parquet の読み書きには使えません"
            )));
        }
        if self.remotes.contains_key(&lib.to_lowercase()) {
            // 読み込みは resolve_input / remote で扱うので、ここに来るのは書き出しのとき。
            // 手元の work に書き終えてから、S3 に上げる（upload_staged）
            if self.access.get(&lib.to_lowercase()).is_none_or(|a| *a == crate::parser::Access::Read) {
                return Err(plan_err(format!(
                    "データセット「{dataset}」: ライブラリ「{lib}」は読むだけの S3 のライブラリです（書き出すには、LIB_W か LIB_A と書きます）"
                )));
            }
            return Ok(self.folders[WORK].join(format!("_s3_{}_{member}.parquet", lib.to_lowercase())));
        }
        let folder = self.folders.get(&lib.to_lowercase()).ok_or_else(|| {
            plan_err(format!(
                "データセット「{dataset}」: ライブラリ「{lib}」は定義されていません（LIB {lib} 'フォルダ'; で定義してください）"
            ))
        })?;
        Ok(folder.join(format!("{member}.parquet")))
    }

    /// ライブラリのフォルダにある Parquet のデータセット名（拡張子を除いたファイル名。名前の順）。
    /// lib は書いたとおりのライブラリ名（1レベル名の並びなら work）
    pub fn parquet_members(&self, lib: &str) -> Result<Vec<String>> {
        if crate::sys_ds::is_builtin_library(lib) {
            return Err(plan_err(format!("{} ライブラリは組み込みの仮想データセット用なので、データセットの並びには使えません", lib.to_lowercase())));
        }
        if let Some(s3) = self.remotes.get(&lib.to_lowercase()) {
            // HIVE のライブラリは、下のフォルダがデータセット
            if self.is_hive(lib) {
                return Ok(s3.hive_folders());
            }
            return Ok(s3.members.iter().map(|(m, _)| m.clone()).collect());
        }
        let folder = self.folders.get(&lib.to_lowercase()).ok_or_else(|| {
            plan_err(format!("ライブラリ「{lib}」は定義されていません（LIB {lib} 'フォルダ'; で定義してください）"))
        })?;
        // DB のライブラリは、DB の表がデータセット（DB に聞く）
        if let Some(odbc) = self.odbc.get(&lib.to_lowercase()) {
            return self.db_tables(lib, odbc);
        }
        // HIVE のライブラリは、下のフォルダがデータセット
        if self.is_hive(lib) {
            return Ok(crate::hive::members(folder));
        }
        // EXCEL のライブラリは、ファイルの中のシートとテーブルがデータセット（シートの並びの順）
        if self.is_excel(lib) {
            let def = self.csv.get(&lib.to_lowercase()).cloned().unwrap_or_else(crate::parser::CsvDef::text);
            return Ok(crate::excel::entries_of(folder, &def).map_err(|m| plan_err(format!("EXCEL {lib}: {m}")))?.into_iter().map(|e| e.name).collect());
        }
        // CSV のライブラリは、フォルダの .csv（filter= があれば、その形に合うファイル）がデータセット。ほかは .parquet
        let csv = self.csv.get(&lib.to_lowercase());
        let ext = csv.map_or("parquet", |def| def.extension());
        let mut names = Vec::new();
        for entry in std::fs::read_dir(folder)? {
            let path = entry?.path();
            let is_parquet = path.extension().is_some_and(|e| e.eq_ignore_ascii_case(ext));
            let stem = path.file_stem().and_then(|s| s.to_str());
            if let (true, Some(stem)) = (is_parquet && path.is_file(), stem.filter(|s| csv.is_none_or(|def| def.accepts(s)))) {
                names.push(stem.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    /// 全部のライブラリの、読めるデータセット（Parquet と、CSV のライブラリの CSV）: (ライブラリ名, データセット名, 更新日時, 大きさ)。
    /// ライブラリは LIB に書いた順（最後が work）、その中は名前の順。更新日時は、この PC の時刻のマイクロ秒（S3 は分からないので None）。
    /// sys.ds が返す行（リファレンス 24章）
    pub fn datasets(&self) -> Result<Vec<(String, String, Option<i64>, Option<u64>)>> {
        let mut out = Vec::new();
        for lib in &self.names {
            for member in self.parquet_members(lib)? {
                let (modified, size) = match self.resolve_input(&format!("{lib}.{member}"))? {
                    Member::Parquet(path) | Member::Csv { csv: path, .. } => match std::fs::metadata(&path) {
                        Ok(meta) => {
                            let local = meta.modified().ok().map(|t| chrono::DateTime::<chrono::Local>::from(t).naive_local().and_utc().timestamp_micros());
                            (local, Some(meta.len()))
                        }
                        Err(_) => (None, None),
                    },
                    Member::S3 { size, .. } => (None, size),
                    Member::Vds(_) | Member::Db { .. } | Member::HiveS3 { .. } => (None, None),
                    Member::Hive(dir) => (None, crate::hive::scan(&dir, &member).ok().map(|l| l.bytes)),
                };
                out.push((lib.clone(), member, modified, size));
            }
        }
        Ok(out)
    }

    /// CSV を読むライブラリか
    /// EXCEL のライブラリか（Excel のファイルの中のシート・テーブルを読む。is_csv も true）
    pub fn is_excel(&self, lib: &str) -> bool {
        self.csv.get(&lib.to_lowercase()).is_some_and(|d| d.excel.is_some())
    }

    pub fn is_csv(&self, lib: &str) -> bool {
        self.csv.contains_key(&lib.to_lowercase())
    }

    /// HIVE 形式の Parquet を読むライブラリ（HIVE）か
    pub fn is_hive(&self, lib: &str) -> bool {
        self.hive.contains(&lib.to_lowercase())
    }

    /// HIVE のライブラリのデータセットなら、そのフォルダ。フォルダが無ければエラー
    pub fn hive_member(&self, dataset: &str) -> Result<Option<PathBuf>> {
        let Some((lib, member)) = dataset.split_once('.') else { return Ok(None) };
        // S3 にあるものは、hive_remote で扱う
        if !self.is_hive(lib) || self.remotes.contains_key(&lib.to_lowercase()) {
            return Ok(None);
        }
        let dir = self.resolve(dataset)?.with_extension("");
        let dir = dir.parent().map_or(dir.clone(), |p| p.join(member));
        if !dir.is_dir() {
            return Err(plan_err(format!(
                "データセット「{dataset}」が見つかりません（探した場所: {}。ライブラリ「{lib}」は HIVE のライブラリなので、フォルダ「{member}」を読みます）",
                dir.display()
            )));
        }
        Ok(Some(dir))
    }

    /// DB のライブラリ（ODBC ／ ODBC_A ／ ODBC_W）か
    pub fn is_odbc(&self, lib: &str) -> bool {
        self.odbc.contains_key(&lib.to_lowercase())
    }

    /// DB のライブラリの表の名前（名前の順）。schema= があれば、そのスキーマの表（ドライバーがスキーマを答えなければ、全部）。無ければ、スキーマの無い表
    /// （スキーマの無い表が 1 つも無い DB では、全部の表の名前）
    fn db_tables(&self, lib: &str, odbc: &crate::parser::OdbcLib) -> Result<Vec<String>> {
        let def = crate::parser::DbTableDef { shown: lib.to_string(), connection: odbc.connection.clone(), connection_env: odbc.env.clone(), table: String::new(), columns: Vec::new() };
        let connection = crate::db_out::connection_string(&def, lib)?;
        let all = crate::db_info::tables_kept(&connection).map_err(|e| plan_err(format!("{lib}: {}", e.message())))?;
        let mut names: Vec<String> = match &odbc.schema {
            // スキーマを答えないドライバー（どの表にもスキーマが付いてこない）では、絞れないので全部
            Some(_) if all.iter().all(|t| !t.contains('.')) => all.clone(),
            Some(schema) => all.iter().filter_map(|t| t.rsplit_once('.').filter(|(s, _)| s.eq_ignore_ascii_case(schema)).map(|(_, name)| name.to_string())).collect(),
            None if all.iter().any(|t| !t.contains('.')) => all.iter().filter(|t| !t.contains('.')).cloned().collect(),
            None => all.iter().map(|t| t.rsplit_once('.').map_or(t.as_str(), |(_, name)| name).to_string()).collect(),
        };
        names.sort();
        names.dedup();
        Ok(names)
    }

    /// DB のライブラリのデータセットなら、その表の印（src/db_in.rs が覚える。ファイルではない名前）
    pub fn db_member(&self, dataset: &str) -> Result<Option<PathBuf>> {
        let Some((lib, member)) = dataset.split_once('.') else { return Ok(None) };
        let key = lib.to_lowercase();
        let Some(odbc) = self.odbc.get(&key) else { return Ok(None) };
        crate::db_in::register(&key, odbc, member, dataset).map(Some)
    }

    /// CSV のライブラリのデータセットなら (CSV の読み方, CSV ファイル)。リファレンス 14章。
    /// フォルダに「名前.csv」が無ければエラー
    pub fn csv_member(&self, dataset: &str) -> Result<Option<(crate::parser::CsvDef, PathBuf)>> {
        let Some((lib, member)) = dataset.split_once('.') else { return Ok(None) };
        let Some(def) = self.csv.get(&lib.to_lowercase()) else { return Ok(None) };
        // EXCEL のライブラリ: ファイルの中の、その名前のシートかテーブル
        if def.excel.is_some() {
            let file = self.folders.get(&lib.to_lowercase()).cloned().unwrap_or_default();
            let entries = crate::excel::entries_of(&file, def).map_err(|m| plan_err(format!("データセット「{dataset}」: {m}")))?;
            let Some(entry) = entries.iter().find(|e| crate::names::same(&e.name, member)) else {
                let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
                return Err(plan_err(format!(
                    "データセット「{dataset}」が見つかりません（{} に、その名前のシートもテーブルもありません。在るのは: {}）",
                    file.display(),
                    if names.is_empty() { "なし".to_string() } else { names.join("・") }
                )));
            };
            let mut def = def.clone();
            def.excel = Some(entry.source.clone());
            return Ok(Some((def, file)));
        }
        let ext = def.extension();
        let csv = self.resolve(dataset)?.with_extension(ext);
        if !csv.is_file() {
            return Err(plan_err(format!(
                "データセット「{dataset}」が見つかりません（探した場所: {}。ライブラリ「{lib}」は CSV を読むライブラリなので、「{member}.{ext}」を読みます）",
                csv.display()
            )));
        }
        if !def.accepts(member) {
            return Err(plan_err(format!(
                "データセット「{dataset}」は、ライブラリ「{lib}」の filter='{}' に合わないので、読めません",
                def.filter.as_deref().unwrap_or_default()
            )));
        }
        Ok(Some((def.clone(), csv)))
    }

    /// UPDATE の書き先の印（手元の Parquet のデータセットだけ）
    pub fn update_path(&self, dataset: &str, delete: bool, keep: &[String]) -> Result<PathBuf> {
        const ONLY: &str = "UPDATE・DELETE で更新できるのは、手元の Parquet のデータセットだけです";
        if self.remote(dataset).is_some() {
            return Err(plan_err(format!("{ONLY}（S3 のデータセットは、まだ更新できません）")));
        }
        match self.resolve_input(dataset)? {
            Member::Parquet(path) if path.exists() => Ok(crate::update::target_for(&path, delete, keep)),
            Member::Parquet(path) => Err(plan_err(format!("データセットが見つかりません（探した場所: {}）", path.display()))),
            Member::Hive(_) => Err(plan_err(format!("{ONLY}（HIVE のライブラリのデータセットは、更新できません）"))),
            Member::Db { .. } => Err(plan_err(format!("{ONLY}（DB の表の行は、MODIFY 表 key=列; で変更し、ERASE 表 key=列; で消します）"))),
            _ => Err(plan_err(format!("{ONLY}（CSV・仮想データセットは、更新できません）"))),
        }
    }

    /// MODIFY の出力先（DB のライブラリの表だけ）。key は、どの行を変更するかを決める列
    pub fn modify_path(&self, dataset: &str, key: &[String], erase: bool) -> Result<PathBuf> {
        const ONLY: &str = "MODIFY・ERASE は、DB の表（ODBC_W のライブラリのデータセット）にだけ使えます（Parquet の行は、そのデータセットを読む STREAM の中で、UPDATE; で更新し、DELETE; で消します。CSV・S3 は、OUTPUT で書き直します）";
        let Some(table) = self.db_member(dataset)? else { return Err(plan_err(ONLY.to_string())) };
        crate::db_out::target_for_modify(&table, key, erase)?.ok_or_else(|| plan_err(ONLY.to_string()))
    }

    /// 書き出し先のファイル。ふつうは Parquet（resolve と同じ）。CSV のライブラリ（CSV_W ／ CSV_A）なら、フォルダの CSV。同じ名前の定義（.ysgio）が、HIVE 形式の Parquet の定義なら、
    /// その定義で決まる CSV（src/csv_out.rs。定義を読み直して覚える）
    pub fn output_path(&self, dataset: &str, append: bool, partition: &[String]) -> Result<PathBuf> {
        if let Some(table) = self.db_member(dataset)? {
            return crate::db_out::target_for(&table, append)?.ok_or_else(|| plan_err(format!("データセット「{dataset}」: DB の表として書けません")));
        }
        let parquet = self.resolve(dataset)?;
        // HIVE_W ／ HIVE_A のライブラリ: フォルダ「名前」の下に、列の値ごとのフォルダに分けて書く
        if let Some((lib, member)) = dataset.split_once('.').filter(|(lib, _)| self.is_hive(lib)) {
            let remote = self.remotes.get(&lib.to_lowercase());
            let list = |names: &[String]| names.join(" ");
            // 今あるフォルダの分け方（フォルダの名前から分かる）。まだ無い・空なら None。
            // S3 のときは、手元（work）の空のフォルダに書いてから、同じ形で上げる（upload_staged）
            let (folder, existing) = match remote {
                Some(s3) => {
                    let folder = self.hive_stage(dataset);
                    let _ = std::fs::remove_dir_all(&folder);
                    (folder, Some(crate::hive::scan_keys(&s3.folder_keys(member), dataset)?).filter(|l| l.files > 0))
                }
                None => {
                    let folder = parquet.parent().map_or_else(|| PathBuf::from(member), |p| p.join(member));
                    let existing = match folder.is_dir() {
                        true => Some(crate::hive::scan(&folder, dataset)?).filter(|l| l.files > 0),
                        false => None,
                    };
                    (folder, existing)
                }
            };
            // フォルダの名前での、列の書き方（今あるフォルダに合わせる。DataFusion などは、日本語の名前を %E5%B9%B4 のように書く）
            let dirs = existing.as_ref().map(|l| l.dirs.clone()).unwrap_or_default();
            let existing = existing.map(|l| l.partitions.into_iter().map(|(name, _)| name).collect::<Vec<_>>());
            let by = match existing {
                None if partition.is_empty() => {
                    return Err(plan_err(format!(
                        "データセット「{dataset}」のフォルダが、まだありません。初めて書くときは、フォルダを分ける列を partition= に書きます（例: OUTPUT {dataset} partition=(年 月);。次からは、今あるフォルダの分け方で書くので、partition= は要りません）"
                    )));
                }
                None => partition.to_vec(),
                Some(have) if partition.is_empty() => have,
                Some(have) => {
                    let same = have.len() == partition.len() && have.iter().zip(partition).all(|(a, b)| crate::names::same(a, b));
                    if !same {
                        let now = if have.is_empty() { "分けてありません".to_string() } else { format!("{} で分けてあります", list(&have)) };
                        return Err(plan_err(format!(
                            "データセット「{dataset}」: partition=({}) が、今あるフォルダの分け方と違います（今あるフォルダは、{now}。partition= を消せば、今ある分け方で書きます）",
                            list(partition)
                        )));
                    }
                    have
                }
            };
            crate::partition_out::target_for_lib(&folder, dataset, by, dirs, append);
            if let Some(s3) = remote {
                let mut staged = self.staged.lock().expect("上げるものの表のロック");
                staged.retain(|s| s.local != folder);
                staged.push(Staged { local: folder.clone(), lib: s3.name.to_lowercase(), member: member.to_string(), existing: None, hive: Some(!append) });
            }
            return Ok(folder);
        }
        if !partition.is_empty() {
            return Err(plan_err(format!("データセット「{dataset}」: partition= は、HIVE のライブラリ（HIVE_W ／ HIVE_A）のデータセットに書くときにだけ書けます")));
        }
        // CSV_W ／ CSV_A のライブラリ: フォルダの「名前.csv」に、文字にして書く
        if let Some((lib, _)) = dataset.split_once('.') {
            let key = lib.to_lowercase();
            if let Some(def) = self.csv.get(&key) {
                let csv = parquet.with_extension("csv");
                let encoding = self.csv_encoding.get(&key).copied().unwrap_or(crate::parser::CsvOutEncoding::Utf8);
                crate::csv_out::target_for_lib(&csv, dataset, def, encoding, append);
                return Ok(csv);
            }
        }
        if let Some((s3, member)) = self.remote(dataset) {
            let mut staged = self.staged.lock().expect("上げるものの表のロック");
            if !staged.iter().any(|s| s.local == parquet) {
                staged.push(Staged { local: parquet.clone(), lib: s3.name.to_lowercase(), member: member.to_string(), existing: None, hive: None });
            }
            return Ok(parquet);
        }
        Ok(parquet)
    }

    /// 手元のファイル local が S3 に上げるものなら、上げる先（s3://バケット/フォルダ/名前.parquet）
    pub fn staged_target(&self, local: &Path) -> Option<String> {
        let staged = self.staged.lock().expect("上げるものの表のロック");
        let s = staged.iter().find(|s| s.local == local)?;
        let s3 = self.remotes.get(&s.lib)?;
        Some(if s.hive.is_some() { s3.folder_url(&s.member).trim_end_matches('/').to_string() } else { s3.url(&s.member) })
    }

    /// S3 に上げるものがあるか
    pub fn has_staged(&self) -> bool {
        !self.staged.lock().expect("上げるものの表のロック").is_empty()
    }

    /// APPEND の出力先 local が S3 で、足す先のオブジェクトがもうあるなら、足す分だけを手元に書く書き出し役を返す。
    /// S3 でない・オブジェクトがまだ無いなら None（ふつうに新しく作る）
    pub async fn open_remote_append(&self, local: &Path, schema: &datafusion::arrow::datatypes::SchemaRef) -> Result<Option<crate::output::OutputWriter>> {
        let found = {
            let staged = self.staged.lock().expect("上げるものの表のロック");
            staged.iter().find(|s| s.local == local && s.hive.is_none()).map(|s| (s.lib.clone(), s.member.clone()))
        };
        let Some((lib, member)) = found else { return Ok(None) };
        let s3 = &self.remotes[&lib];
        let Some(existing) = s3.existing(&s3.key(&member)).await? else { return Ok(None) };
        if let Some(s) = self.staged.lock().expect("上げるものの表のロック").iter_mut().find(|s| s.local == local) {
            s.existing = Some((existing.len, existing.e_tag.clone()));
        }
        crate::output::OutputWriter::append_remote(local.to_path_buf(), &s3.url(&member), schema.clone(), existing.metadata, existing.len).map(Some)
    }

    /// 手元に書き終えたものを、S3 に上げる（上げたら、手元のファイルは消す）。返すのは、上げたものの手元の場所
    pub async fn upload_staged(&self) -> Result<Vec<PathBuf>> {
        let staged = std::mem::take(&mut *self.staged.lock().expect("上げるものの表のロック"));
        let mut done = Vec::new();
        for s in staged {
            // HIVE のライブラリのデータセット: 手元のフォルダに書いたファイルを、同じ形で上げる
            if let Some(replace) = s.hive {
                let s3 = &self.remotes[&s.lib];
                // OUTPUT で置き換えるもの: 前からあった、列=値 のフォルダの中の、データとして読む .parquet（と、横の .crc）
                let before = s3.folder_keys(&s.member);
                let old: Vec<&String> = before
                    .iter()
                    .map(|(k, _)| k)
                    .filter(|k| {
                        let (dirs, file) = k.rsplit_once('/').unwrap_or(("", k.as_str()));
                        let part = file.strip_prefix('.').and_then(|f| f.strip_suffix(".crc")).unwrap_or(file);
                        replace && !dirs.is_empty() && dirs.split('/').all(|d| d.contains('=') && !crate::hive::hidden(d)) && crate::hive::is_data_file(part)
                    })
                    .collect();
                let mut files = Vec::new();
                let mut stack = vec![s.local.clone()];
                while let Some(dir) = stack.pop() {
                    for path in std::fs::read_dir(&dir).into_iter().flatten().flatten().map(|e| e.path()) {
                        if path.is_dir() {
                            stack.push(path);
                        } else if let Ok(rel) = path.strip_prefix(&s.local) {
                            files.push((rel.to_string_lossy().replace('\\', "/"), path));
                        }
                    }
                }
                files.sort();
                for (key, path) in &files {
                    s3.upload_under(&s.member, key, path).await?;
                }
                // 新しいものを全部上げ終えてから、前のものを消す
                for key in old {
                    if !files.iter().any(|(k, _)| k == key) {
                        s3.delete_under(&s.member, key).await?;
                    }
                }
                let _ = std::fs::remove_dir_all(&s.local);
                done.push(s.local);
                continue;
            }
            // 行が無くて足さなかったものは、手元のファイルが無い
            if s.local.is_file() {
                let s3 = &self.remotes[&s.lib];
                let key = s3.key(&s.member);
                match &s.existing {
                    Some((len, e_tag)) => s3.append(&key, *len, e_tag.as_deref(), &s.local).await?,
                    None => s3.upload(&key, &s.local).await?,
                }
                let _ = std::fs::remove_file(&s.local);
            }
            done.push(s.local);
        }
        Ok(done)
    }

    /// 読み込むデータセットのファイル（Parquet か、CSV のライブラリの CSV）。仮想データセット・S3 なら None
    pub fn input_path(&self, dataset: &str) -> Result<Option<PathBuf>> {
        Ok(match self.resolve_input(dataset)? {
            Member::Parquet(p) | Member::Csv { csv: p, .. } => Some(p),
            Member::Vds(_) | Member::S3 { .. } | Member::Db { .. } | Member::Hive(_) | Member::HiveS3 { .. } => None,
        })
    }

    /// 読み込むデータセットの実体を求める（Parquet か、ユーザ仮想データセット .vds。リファレンス 4章）。
    /// 同じフォルダに同じ名前の .parquet と .vds があればエラー
    pub fn resolve_input(&self, dataset: &str) -> Result<Member> {
        if let Some((s3, member)) = self.remote(dataset) {
            return Ok(Member::S3 { url: s3.url(member), size: s3.size_of(member) });
        }
        if let Some((s3, member)) = self.hive_remote(dataset) {
            return Ok(Member::HiveS3 { url: s3.folder_url(member) });
        }
        if let Some(def) = self.db_member(dataset)? {
            return Ok(Member::Db { def });
        }
        if let Some(dir) = self.hive_member(dataset)? {
            return Ok(Member::Hive(dir));
        }
        let parquet = self.resolve(dataset)?;
        // 仮想データセットの定義（スクリプト）は .vds、そのほかの定義（type = "…"）は .ysgio
        let vds = parquet.with_extension("vds");
        let io = parquet.with_extension("ysgio");
        if let Some((def, csv)) = self.csv_member(dataset)? {
            return Ok(Member::Csv { def, csv });
        }
        // .ysgio は、仮想データセットになる定義（文の埋め込み）
        let io_virtual = io.exists();
        if vds.exists() && io_virtual {
            return Err(plan_err(format!(
                "データセット「{dataset}」: 同じフォルダに「{}」と「{}」の両方があります（どちらか一方にしてください）",
                file_name(&vds),
                file_name(&io)
            )));
        }
        let virt = if vds.exists() { Some(vds) } else { io_virtual.then_some(io) };
        match (parquet.exists(), virt) {
            (true, Some(v)) => Err(plan_err(format!(
                "データセット「{dataset}」: 同じフォルダに「{}」と「{}」の両方があります（どちらか一方にしてください）",
                file_name(&parquet),
                file_name(&v)
            ))),
            (false, Some(v)) => Ok(Member::Vds(v)),
            _ => Ok(Member::Parquet(parquet)),
        }
    }
}

/// 読み込むデータセットの実体
#[derive(Debug, Clone, PartialEq)]
pub enum Member {
    Parquet(PathBuf),
    /// ユーザ仮想データセット（リファレンス 18章）
    Vds(PathBuf),
    /// S3 の Parquet（url は s3://バケット/フォルダ/名前.parquet。一覧に無ければ size は None）
    S3 { url: String, size: Option<u64> },
    /// S3 にある、HIVE のライブラリのデータセット（url は s3://バケット/フォルダ/名前/）
    HiveS3 { url: String },
    /// CSV のライブラリの CSV（リファレンス 14章）。def は読み方
    Csv { def: crate::parser::CsvDef, csv: PathBuf },
    /// DB のライブラリ（ODBC）の表（リファレンス 16章）。def は、表の印（src/db_in.rs が覚えている。ファイルではない）
    Db { def: PathBuf },
    /// HIVE のライブラリのデータセット（フォルダ。中は 列=値 のフォルダに分けた Parquet。リファレンス 13章）
    Hive(PathBuf),
}

fn file_name(path: &Path) -> String {
    path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lib(name: &str, path: &str) -> Libname {
        Libname { name: name.into(), path: path.into(), ..Default::default() }
    }

    #[test]
    fn work_フォルダは作成され_破棄時に削除される() {
        let work = WorkDir::create(None).unwrap();
        let path = work.path().to_path_buf();
        assert!(path.is_dir());
        std::fs::write(path.join("x.parquet"), b"dummy").unwrap();
        drop(work);
        assert!(!path.exists());
    }

    #[test]
    fn work_ルートを指定できる() {
        let root = WorkDir::create(None).unwrap(); // テスト用の一時フォルダとして使う
        let work = WorkDir::create(Some(root.path())).unwrap();
        assert!(work.path().starts_with(root.path()));
    }

    #[test]
    fn 名前の解決() {
        let work = WorkDir::create(None).unwrap();
        let data = work.path(); // 存在するフォルダなら何でもよい
        let libs = Libraries::new(&[lib("売上", data.to_str().unwrap())], work.path()).unwrap();

        assert_eq!(libs.resolve("売上.明細").unwrap(), data.join("明細.parquet"));
        // 1レベル名は work
        assert_eq!(libs.resolve("明細").unwrap(), work.path().join("明細.parquet"));
        // ライブラリ名は大文字小文字を区別しない
        assert_eq!(libs.resolve("WORK.明細").unwrap(), work.path().join("明細.parquet"));
    }

    #[test]
    fn エラー_未定義のライブラリ() {
        let work = WorkDir::create(None).unwrap();
        let libs = Libraries::new(&[], work.path()).unwrap();
        let e = libs.resolve("売上.明細").unwrap_err().to_string();
        assert!(e.contains("定義されていません"), "{e}");
    }

    #[test]
    fn エラー_書き方の誤り() {
        let work = WorkDir::create(None).unwrap();
        let libs = Libraries::new(&[], work.path()).unwrap();
        for name in ["a.b.c", ".明細", "work."] {
            assert!(libs.resolve(name).is_err(), "{name}");
        }
    }

    #[test]
    fn エラー_フォルダが無い() {
        let work = WorkDir::create(None).unwrap();
        let missing = work.path().join("無いフォルダ");
        let e = Libraries::new(&[lib("a", missing.to_str().unwrap())], work.path())
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("存在しません"), "{e}");
    }

    #[test]
    fn エラー_work_の再定義() {
        let work = WorkDir::create(None).unwrap();
        let e = Libraries::new(&[lib("Work", work.path().to_str().unwrap())], work.path())
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("再定義"), "{e}");
    }

    #[test]
    fn エラー_sys_の定義と読み書き() {
        let work = WorkDir::create(None).unwrap();
        let e = Libraries::new(&[lib("SYS", work.path().to_str().unwrap())], work.path())
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("予約ライブラリ"), "{e}");
        let libs = Libraries::new(&[], work.path()).unwrap();
        let e = libs.resolve("sys.out").unwrap_err().to_string();
        assert!(e.contains("Parquet の読み書きには使えません"), "{e}");
    }

    #[test]
    fn 読み込みでは_vds_も探す() {
        let work = WorkDir::create(None).unwrap();
        let data = work.path().join("暦");
        std::fs::create_dir(&data).unwrap();
        let libs = Libraries::new(&[lib("暦", data.to_str().unwrap())], work.path()).unwrap();
        // どちらも無ければ Parquet（読むときに「ファイルが無い」エラーになる）
        assert_eq!(libs.resolve_input("暦.期間").unwrap(), Member::Parquet(data.join("期間.parquet")));
        std::fs::write(data.join("期間.vds"), "DATASET range=(日付 date); END;").unwrap();
        assert_eq!(libs.resolve_input("暦.期間").unwrap(), Member::Vds(data.join("期間.vds")));
        std::fs::write(data.join("期間.parquet"), b"dummy").unwrap();
        let e = libs.resolve_input("暦.期間").unwrap_err().to_string();
        assert!(e.contains("データセット「暦.期間」: 同じフォルダに「期間.parquet」と「期間.vds」の両方があります"), "{e}");
        // 仮想データセットの定義（.vds）と、仮想データセットになる定義（.ysgio。文の埋め込み）が同じ名前でもエラー
        std::fs::remove_file(data.join("期間.parquet")).unwrap();
        std::fs::write(data.join("期間.ysgio"), "type = \"embedding\"\nmodel = \"a/b\"\n").unwrap();
        let e = libs.resolve_input("暦.期間").unwrap_err().to_string();
        assert!(e.contains("同じフォルダに「期間.vds」と「期間.ysgio」の両方があります"), "{e}");
        std::fs::remove_file(data.join("期間.ysgio")).unwrap();
    }

    #[test]
    fn csv_のライブラリでなければ_csv_は読まない() {
        let work = WorkDir::create(None).unwrap();
        let data = work.path().join("出力");
        std::fs::create_dir(&data).unwrap();
        let libs = Libraries::new(&[lib("出力", data.to_str().unwrap())], work.path()).unwrap();
        // CSV のライブラリではないので、CSV は読まない
        std::fs::write(data.join("月次レポート2612.csv"), "顧客ID\nC001\n").unwrap();
        assert_eq!(libs.csv_member("出力.月次レポート2612").unwrap(), None);
        assert!(libs.parquet_members("出力").unwrap().is_empty());
    }

    #[test]
    fn 同じライブラリ名は後の定義が有効() {
        let work = WorkDir::create(None).unwrap();
        let a = work.path().join("a");
        let b = work.path().join("b");
        std::fs::create_dir(&a).unwrap();
        std::fs::create_dir(&b).unwrap();
        let libs = Libraries::new(
            &[lib("x", a.to_str().unwrap()), lib("X", b.to_str().unwrap())],
            work.path(),
        )
        .unwrap();
        assert_eq!(libs.resolve("x.t").unwrap(), b.join("t.parquet"));
    }

    /// 前の実行の残りの作業フォルダを消す: 鍵ファイルがあって鍵がかけられる（持ち主が終わっている）ものだけ。
    /// 使っている作業フォルダ、鍵ファイルの無いフォルダ（SAS など）、_TD で始まらないフォルダには触れない（spec §8）
    #[test]
    fn 前の実行の残りだけを消す() {
        let root = WorkDir::create(None).unwrap(); // テスト用の一時フォルダとして使う
        let r = root.path();
        // 使っている作業フォルダ
        let live = WorkDir::create(Some(r)).unwrap();
        assert_eq!(live.cleaned(), 0);
        // 強制終了で残った作業フォルダ（鍵ファイルはあるが、鍵はかかっていない）
        let stale = r.join("_TD1_stale_0");
        std::fs::create_dir(&stale).unwrap();
        std::fs::write(stale.join(LOCK_FILE), "").unwrap();
        std::fs::write(stale.join("_spill.arrow"), "x").unwrap();
        // 鍵ファイルの無い _TD フォルダ（SAS の作業フォルダなど）と、ほかの名前のフォルダ
        let sas = r.join("_TD2_sas");
        std::fs::create_dir(&sas).unwrap();
        let other = r.join("data");
        std::fs::create_dir(&other).unwrap();
        std::fs::write(other.join(LOCK_FILE), "").unwrap();

        let next = WorkDir::create(Some(r)).unwrap();
        assert_eq!(next.cleaned(), 1);
        assert!(!stale.exists());
        assert!(live.path().exists() && sas.exists() && other.exists() && next.path().exists());
        // 使い終わった作業フォルダは消える
        let (live_path, next_path) = (live.path().to_path_buf(), next.path().to_path_buf());
        drop(live);
        drop(next);
        assert!(!live_path.exists() && !next_path.exists());
    }
    /// 作りかけのフォルダ（鍵をかける前）は、前の実行の残りと見分けがつかないので、作りかけの名前で作る。
    /// 作りかけの名前のフォルダは、作ったばかりなら消さない
    #[test]
    fn 作りかけのフォルダは消さない() {
        let root = WorkDir::create(None).unwrap();
        let r = root.path();
        let new = r.join(format!("{NEW_PREFIX}1_x_0"));
        std::fs::create_dir(&new).unwrap();
        std::fs::write(new.join(LOCK_FILE), "").unwrap();
        assert_eq!(clean_stale(r), 0);
        assert!(new.exists());
        // 作業フォルダはいつも _TD の名前で、作りかけの名前は残らない
        let w = WorkDir::create(Some(r)).unwrap();
        assert!(w.path().file_name().unwrap().to_str().unwrap().starts_with(WORK_PREFIX));
        let news = std::fs::read_dir(r).unwrap().flatten().filter(|e| e.file_name().to_str().unwrap().starts_with(NEW_PREFIX)).count();
        assert_eq!(news, 1, "作りかけの名前は、テストで置いた1つだけ");
    }

    /// 同時にいくつも作業フォルダを作っても、互いに相手を「前の実行の残り」と見なして鍵を奪ったり消したりしない
    /// （作ってから鍵をかけるまでの間に、ほかの実行の後片付けが割り込んでいた）
    #[test]
    fn 同時に作っても互いに消さない() {
        let root = WorkDir::create(None).unwrap();
        let r = root.path().to_path_buf();
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let r = r.clone();
                scope.spawn(move || {
                    for _ in 0..100 {
                        let w = WorkDir::create(Some(&r)).unwrap();
                        std::fs::write(w.path().join("x"), "x").expect("作業フォルダが消されていないこと");
                    }
                });
            }
        });
    }
}
