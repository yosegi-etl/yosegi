//! OUTPUT の書き出し先（Parquet ファイル）。
//!
//! - 一時ファイル（〜.parquet.tmp）に書き、最後まで書けたら本来の名前に置き換える。
//!   途中でエラーになった場合は一時ファイルを消し、既存のファイルはそのまま残す。
//!   スクリプトの出力は、すべての出力を書き終えてから、まとめて置き換える（finish_pending → Finished::commit。
//!   入力と同じ名前に書けるようにするため。spec §9）。
//! - Row Group（Parquet ライブラリの既定の行数）ごとに、エンコード（値の並べ直し・辞書・統計・圧縮）をする
//!   スレッドを立て、届いたバッチをその場で渡す（ためてからエンコードすると、最後の Row Group の分だけ待ちが延び、
//!   データがキャッシュから追い出されて遅くなるため）。Row Group が満杯になったら次の Row Group のスレッドを立てるので、
//!   入力が速いときは複数の Row Group を同時にエンコードする。できた Row Group は元の順にファイルへ書く
//!   （行の順番は1つのスレッドで書いた場合と同じ。spec §6）。
//! - 同時にエンコードする Row Group の数は、すべての書き出し先を合わせて、CPU のコア数と
//!   「同時に抱える行の上限 ÷ Row Group の行数」の小さい方まで（メモリを使いすぎないため）。
//! - 圧縮は zstd（レベル 3、DataFusion の既定と同じ）。
//! - 書き終えたファイルの後ろに足すこともできる（OutputWriter::append。`LIVE;` の行ごとの OUTPUT。src/append.rs）。
//!   このときは一時ファイルを使わず、元のファイルの後ろに直接書いて、最後に目次を書き直す。

use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;
use std::thread::JoinHandle;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::properties::EnabledStatistics;
use datafusion::parquet::file::writer::SerializedFileWriter;

use crate::append::{Append, Tail};
use datafusion::parquet::file::metadata::RowGroupMetaData;

/// 書き先: 新しいファイル（一時ファイル）か、前からあるファイルの後ろ
enum Sink {
    New(File),
    Tail(Tail),
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Sink::New(f) => f.write(buf),
            Sink::Tail(t) => t.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Sink::New(f) => f.flush(),
            Sink::Tail(t) => t.flush(),
        }
    }
}

/// 同時にエンコードする Row Group が抱える行の合計の上限（すべての書き出し先の合計）
const MAX_ROWS_IN_FLIGHT: usize = 4 * 1024 * 1024;

/// 同時にエンコードできる Row Group の数（すべての書き出し先で共有する）
struct Slots {
    used: Mutex<usize>,
}

static SLOTS: Slots = Slots { used: Mutex::new(0) };

impl Slots {
    fn capacity(rows_per_group: usize) -> usize {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        cores.min(MAX_ROWS_IN_FLIGHT / rows_per_group.max(1)).max(1)
    }

    /// 空きがあれば枠を取る。always なら、空きが無くても取る（どの書き出し先も、Row Group 1つ分は必ず進められるように）。
    /// ほかの書き出し先が空けるのを待つことはしない: 口の開いた Row Group は枠を持ったままなので、
    /// 書き出し先が枠の数より多いと、互いに待って止まってしまう（出力先がコアの数より多いステップで起きた）
    fn try_acquire(&self, capacity: usize, always: bool) -> bool {
        let mut used = self.used.lock().expect("書き出しの枠");
        if *used < capacity || always {
            *used += 1;
            true
        } else {
            false
        }
    }

    fn release(&self) {
        *self.used.lock().expect("書き出しの枠") -= 1;
    }
}

/// エンコード中の Row Group（スレッドと、バッチを渡す口。満杯になったら口を閉じる）
struct Job {
    handle: JoinHandle<Result<Vec<ArrowColumnChunk>>>,
    sender: Option<std::sync::mpsc::Sender<RecordBatch>>,
}

/// 書き出しの結果（統計の表示用）
pub struct WriteSummary {
    /// CSV に書いたときの説明（CSV のライブラリのデータセットが出力先。Row Group は無い）。Parquet なら None
    pub csv: Option<String>,
    /// 今あるファイルの後ろに足した（APPEND）
    pub appended: bool,
    /// APPEND で Parquet に書いたときの説明（足した・新しく作った）
    pub append_note: Option<&'static str>,
    /// INSERT 文で足した: できる版（1 行も足さなければ、版は増えない。そのときと、版の無い DB の表は 0）
    pub inserted: Option<u32>,
    /// フォルダに分けて書いた（出力先は、ファイルではなくフォルダ。中身を1つの表としては開けない）
    pub folder: bool,
    /// MODIFY 文で、DB の表の行を変更した
    pub modified: bool,
    /// UPDATE 文で、Parquet の行を更新した（更新分を後ろに繋いだ）
    pub updated: bool,
    /// DELETE 文（Parquet の行を消した）・ERASE 文（DB の表の行を消した）
    pub deleted: bool,
    pub rows: usize,
    pub row_groups: usize,
    /// 同時にエンコードした Row Group の数の最大
    pub max_parallel: usize,
}

impl WriteSummary {
    /// 統計に添える説明（Row Group 20 個、最大 4 個を同時にエンコード）
    pub fn detail(&self) -> String {
        if let Some(note) = &self.csv {
            return note.clone();
        }
        // INSERT 文で Parquet に足した（DB の表は、上の csv の説明で返る。版は無い）
        if let Some(version) = self.inserted {
            return match self.rows {
                0 => "足す行が無かったので、版は増えません".to_string(),
                _ => format!("版 {version} ができます。前の版には、足した行はありません"),
            };
        }
        let note = self.append_note.map(|n| format!("。{n}")).unwrap_or_default();
        format!("Row Group {} 個、最大 {} 個を同時にエンコード{note}", self.row_groups, self.max_parallel)
    }
}

pub struct OutputWriter {
    path: PathBuf,
    tmp_path: PathBuf,
    schema: SchemaRef,
    /// finish() 後は None
    writer: Option<SerializedFileWriter<Sink>>,
    /// CSV に書いているとき（出力先が CSV のライブラリのデータセット。finish() 後は None）。このとき writer と factory は None
    csv: Option<crate::csv_out::CsvOut>,
    csv_note: Option<String>,
    /// フォルダに分けて書いているとき（出力先が、HIVE 形式の Parquet の定義。finish() 後は None）
    parts: Option<Box<crate::partition_out::PartitionOut>>,
    /// DB の表に書いているとき（出力先が、DB のライブラリの表。finish() 後は None）
    db: Option<Box<crate::db_out::DbOut>>,
    /// UPDATE 文の行を溜めているとき（finish() 後は None）
    update: Option<Box<crate::update::UpdateOut>>,
    /// APPEND 文の出力先か
    appended: bool,
    /// INSERT 文の書き先（足したことを、新しい版として残す）
    inserted: bool,
    /// APPEND で Parquet に書いたときの説明
    append_note: Option<&'static str>,
    /// 前からあるファイルの後ろに足しているとき（finish() 後は None）
    append: Option<Append>,
    factory: Option<ArrowRowGroupWriterFactory>,
    rows_per_group: usize,
    capacity: usize,
    /// いま埋めている Row Group に渡した行数（jobs の最後の Row Group。口が開いているもの）
    pending_rows: usize,
    /// エンコード中の Row Group（古い順。最後の1つは口が開いていることがある）
    jobs: VecDeque<Job>,
    rows: usize,
    row_groups: usize,
    max_parallel: usize,
}

impl OutputWriter {
    /// 書き出し先を作る（schema は出力する列の定義）
    pub fn create(path: PathBuf, schema: SchemaRef) -> Result<Self> {
        let mut tmp_path = path.clone().into_os_string();
        tmp_path.push(".tmp");
        let tmp_path = PathBuf::from(tmp_path);

        // UPDATE 文の書き先（src/update.rs）: 行を溜めて、ステップの終わりに更新分として繋ぐ
        if let Some(real) = crate::update::target(&path) {
            let update = crate::update::UpdateOut::create(&schema, real.0, real.1)?;
            return Ok(Self {
                path,
                tmp_path,
                schema,
                writer: None,
                csv: None,
                csv_note: None,
                parts: None,
                db: None,
                update: Some(Box::new(update)),
                appended: false,
                append_note: None,
                inserted: false,
                append: None,
                factory: None,
                rows_per_group: 0,
                capacity: 0,
                pending_rows: 0,
                jobs: VecDeque::new(),
                rows: 0,
                row_groups: 0,
                max_parallel: 0,
            });
        }
        // 出力先が、DB のライブラリの表なら、DB に INSERT する（src/db_out.rs）
        if let Some(target) = crate::db_out::target(&path) {
            let appended = target.append;
            let db = crate::db_out::DbOut::create(&schema, target)?;
            return Ok(Self {
                path,
                tmp_path,
                schema,
                writer: None,
                csv: None,
                csv_note: None,
                parts: None,
                db: Some(Box::new(db)),
                update: None,
                appended,
                append_note: None,
                inserted: false,
                append: None,
                factory: None,
                rows_per_group: 0,
                capacity: 0,
                pending_rows: 0,
                jobs: VecDeque::new(),
                rows: 0,
                row_groups: 0,
                max_parallel: 0,
            });
        }

        // 出力先が、HIVE のライブラリ（HIVE_W ／ HIVE_A）のデータセットなら、フォルダに分けて書く（src/partition_out.rs）
        if let Some(target) = crate::partition_out::target(&path) {
            let appended = target.append;
            let parts = crate::partition_out::PartitionOut::create(&schema, target)?;
            return Ok(Self {
                path,
                tmp_path,
                schema,
                writer: None,
                csv: None,
                csv_note: None,
                parts: Some(Box::new(parts)),
                db: None,
                update: None,
                appended,
                append_note: None,
                inserted: false,
                append: None,
                factory: None,
                rows_per_group: 0,
                capacity: 0,
                pending_rows: 0,
                jobs: VecDeque::new(),
                rows: 0,
                row_groups: 0,
                max_parallel: 0,
            });
        }

        // 出力先が CSV のライブラリ（CSV_W ／ CSV_A）のデータセットなら、CSV に書く（src/csv_out.rs）
        if let Some(target) = crate::csv_out::target(&path) {
            let appended = target.append;
            let csv = crate::csv_out::CsvOut::create(&schema, target)?;
            let (path, tmp_path) = csv.first();
            return Ok(Self {
                path,
                tmp_path,
                schema,
                writer: None,
                db: None,
                update: None,
                csv: Some(csv),
                csv_note: None,
                parts: None,
                appended,
                append_note: None,
                inserted: false,
                append: None,
                factory: None,
                rows_per_group: 0,
                capacity: 0,
                pending_rows: 0,
                jobs: VecDeque::new(),
                rows: 0,
                row_groups: 0,
                max_parallel: 0,
            });
        }

        let file = Sink::New(File::create(&tmp_path)?);
        // 圧縮は DataFusion の既定と同じ zstd（レベル 3）。圧縮なしに比べ、書き出し時間はほぼ同じで
        // ファイルは約 6〜8 分の 1 になる（時間の大半は圧縮ではなくエンコード）
        let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?)).build();
        // ArrowWriter を通して作ると、Arrow の型の情報がファイルの付加情報に入る（読み戻したときに同じ型になる）
        Self::start(path, tmp_path, schema, file, props, None)
    }

    /// 前からあるファイル path の後ろに足す（列がそろっていなければエラー）。
    /// 書き終えて commit するまで、前からある部分はそのまま読める。commit せずに破棄したら、足す前に戻す
    pub fn append(path: PathBuf, schema: SchemaRef) -> Result<Self> {
        if crate::csv_out::target(&path).is_some() {
            return Err(DataFusionError::Plan(format!("{}: LIVE; の行ごとの出力先に、CSV のライブラリ（CSV_W ／ CSV_A）は、まだ使えません", path.display())));
        }
        if crate::partition_out::target(&path).is_some() {
            return Err(DataFusionError::Plan(format!("{}: LIVE; の行ごとの出力先に、HIVE のライブラリ（HIVE_W ／ HIVE_A）は、まだ使えません", path.display())));
        }
        if crate::db_out::target(&path).is_some() {
            return Err(DataFusionError::Plan(format!("{}: LIVE; の行ごとの出力先に、DB の表は、まだ使えません", path.display())));
        }
        if let Some(real) = crate::update::target(&path) {
            return Err(DataFusionError::Plan(format!("{}: LIVE; のステップでは、UPDATE・DELETE は、まだ使えません", real.0.display())));
        }
        let (append, tail) = Append::begin(&path, &schema)?;
        // ページ単位の目次は、足した分には付けない（src/append.rs）。作る手間も省く
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        Self::start(path.clone(), path, schema, Sink::Tail(tail), props, Some(append))
    }

    /// APPEND 文の出力先を開く: 今あるファイルの後ろに足す。無ければ、新しく作る。
    /// 出力先が CSV のライブラリのデータセットのときは、CSV の側で同じことをする（csv_out）
    pub fn append_or_create(path: PathBuf, schema: SchemaRef) -> Result<Self> {
        if crate::csv_out::target(&path).is_some() || crate::partition_out::target(&path).is_some() || crate::db_out::target(&path).is_some() {
            return Self::create(path, schema);
        }
        let exists = path.is_file();
        let mut writer = if exists { Self::append(path, schema)? } else { Self::create(path, schema)? };
        writer.appended = true;
        writer.append_note = Some(if exists { "今あるファイルの後ろに足しました" } else { "ファイルが無かったので、新しく作りました" });
        Ok(writer)
    }

    /// S3 のオブジェクト（目次 old・長さ old_len）に足す分だけを、手元のファイル path に書く（APPEND 文。src/append.rs）
    pub fn append_remote(path: PathBuf, shown: &str, schema: SchemaRef, old: datafusion::parquet::file::metadata::ParquetMetaData, old_len: u64) -> Result<Self> {
        let (append, tail) = Append::begin_remote(&path, shown, old, old_len, &schema)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        let mut writer = Self::start(path.clone(), path, schema, Sink::Tail(tail), props, Some(append))?;
        writer.appended = true;
        writer.append_note = Some("今あるオブジェクトの後ろに足しました");
        Ok(writer)
    }

    fn start(path: PathBuf, tmp_path: PathBuf, schema: SchemaRef, file: Sink, props: WriterProperties, append: Option<Append>) -> Result<Self> {
        let rows_per_group = props.max_row_group_row_count().unwrap_or(1024 * 1024);
        let (writer, factory) = ArrowWriter::try_new(file, schema.clone(), Some(props))?.into_serialized_writer()?;
        Ok(Self {
            path,
            tmp_path,
            schema,
            writer: Some(writer),
            csv: None,
            csv_note: None,
            parts: None,
            db: None,
            update: None,
            appended: false,
            append_note: None,
            inserted: false,
            append,
            factory: Some(factory),
            rows_per_group,
            capacity: Slots::capacity(rows_per_group),
            pending_rows: 0,
            jobs: VecDeque::new(),
            rows: 0,
            row_groups: 0,
            max_parallel: 0,
        })
    }

    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if let Some(csv) = &mut self.csv {
            self.rows += batch.num_rows();
            return csv.write(batch);
        }
        if let Some(parts) = &mut self.parts {
            self.rows += batch.num_rows();
            return parts.write(batch);
        }
        if let Some(db) = &mut self.db {
            self.rows += batch.num_rows();
            return db.write(batch);
        }
        if let Some(update) = &mut self.update {
            self.rows += batch.num_rows();
            return update.write(batch);
        }
        if self.writer.is_none() {
            return Ok(());
        }
        self.rows += batch.num_rows();
        // Row Group の行数ちょうどで区切る
        let mut offset = 0;
        while offset < batch.num_rows() {
            if self.jobs.back().is_none_or(|j| j.sender.is_none()) {
                self.start_row_group()?;
            }
            let take = (self.rows_per_group - self.pending_rows).min(batch.num_rows() - offset);
            let sender = self.jobs.back().and_then(|j| j.sender.as_ref()).expect("口が開いている");
            // 送れないのはエンコードのスレッドがエラーで止まったとき。そのエラーは書くときに分かる
            let _ = sender.send(batch.slice(offset, take));
            self.pending_rows += take;
            offset += take;
            if self.pending_rows == self.rows_per_group {
                self.close_current();
            }
        }
        self.append_finished(false)
    }

    /// いま埋めている Row Group の口を閉じる（スレッドは受け取った分をエンコードし終えて終わる）
    fn close_current(&mut self) {
        if let Some(job) = self.jobs.back_mut() {
            job.sender = None;
        }
        self.pending_rows = 0;
    }

    /// 次の Row Group のエンコードのスレッドを立てる
    fn start_row_group(&mut self) -> Result<()> {
        // 空きが無ければ、自分のいちばん古い Row Group を書き終えて空きを作る。
        // エンコード中のものが自分に1つも無ければ、全体の枠が埋まっていても始める（ほかの書き出し先は待たない）
        loop {
            if self.jobs.len() < self.capacity && SLOTS.try_acquire(self.capacity, self.jobs.is_empty()) {
                break;
            }
            self.append_oldest()?;
        }
        let writers = match self.factory.as_ref().expect("Parquet に書いている").create_column_writers(self.row_groups) {
            Ok(w) => w,
            Err(e) => {
                SLOTS.release();
                return Err(e.into());
            }
        };
        let schema = self.schema.clone();
        let (sender, receiver) = std::sync::mpsc::channel::<RecordBatch>();
        let handle = std::thread::spawn(move || {
            let result = encode(&schema, writers, receiver);
            SLOTS.release();
            result
        });
        self.jobs.push_back(Job { handle, sender: Some(sender) });
        self.row_groups += 1;
        self.max_parallel = self.max_parallel.max(self.jobs.len());
        Ok(())
    }

    /// エンコードの終わった Row Group を、古い順にファイルへ書く（all なら全部を待って書く）
    fn append_finished(&mut self, all: bool) -> Result<()> {
        if all {
            self.close_current();
        }
        while self.jobs.front().is_some_and(|j| j.sender.is_none() && (all || j.handle.is_finished())) {
            self.append_oldest()?;
        }
        Ok(())
    }

    fn append_oldest(&mut self) -> Result<()> {
        if self.jobs.front().is_some_and(|j| j.sender.is_some()) {
            self.close_current();
        }
        let Some(job) = self.jobs.pop_front() else { return Ok(()) };
        let chunks = job
            .handle
            .join()
            .map_err(|_| DataFusionError::Internal("Parquet のエンコードのスレッドが止まりました".into()))??;
        let writer = self.writer.as_mut().expect("書き出し中");
        let mut row_group = writer.next_row_group()?;
        for chunk in chunks {
            chunk.append_to_row_group(&mut row_group)?;
        }
        row_group.close()?;
        Ok(())
    }

    /// 書き込みを完了し、本来のファイル名に置き換える
    pub fn finish(self) -> Result<WriteSummary> {
        let (summary, finished) = self.finish_pending()?;
        if let Some(f) = finished {
            f.commit()?;
        }
        Ok(summary)
    }

    /// 書き込みを完了するが、本来のファイル名への置き換えはまだしない（Finished::commit で置き換える）
    pub fn finish_pending(mut self) -> Result<(WriteSummary, Option<Finished>)> {
        let mut finished = None;
        let mut folder = false;
        let mut modified = false;
        let mut updated = false;
        let mut deleted = false;
        if let Some(update) = self.update.take() {
            folder = true;
            updated = true;
            deleted = update.delete();
            self.csv_note = Some(update.note());
            finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: None, children: Vec::new(), remove: Vec::new(), folder: true, db: None, update: Some(update) });
        }
        if let Some(mut db) = self.db.take() {
            folder = true;
            db.finish()?;
            modified = db.modify();
            deleted = db.erase();
            self.csv_note = Some(match (db.modify_note(self.rows), db.append()) {
                (Some(note), _) => note,
                (None, true) => format!("DB の表 {} に足しました", db.table()),
                (None, false) => format!("DB の表 {} の行を置き換えました", db.table()),
            });
            finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: None, children: Vec::new(), remove: Vec::new(), folder: true, db: Some(db), update: None });
        }
        if let Some(parts) = self.parts.take() {
            folder = true;
            let append = parts.append();
            let (children, remove, folders) = parts.finish()?;
            self.csv_note = Some(match (append, remove.len()) {
                (true, _) => format!("HIVE 形式の Parquet。フォルダ {folders} 個にファイルを足しました"),
                (false, 0) => format!("HIVE 形式の Parquet。フォルダ {folders} 個"),
                (false, n) => format!("HIVE 形式の Parquet。フォルダ {folders} 個。前からあったファイル {n} 個を置き換えました"),
            });
            finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: None, children, remove, folder: true, db: None, update: None });
        }
        if let Some(csv) = self.csv.take() {
            let (part, undo) = csv.finish()?;
            self.csv_note = Some(match undo {
                Some(_) => "CSV。今あるファイルの後ろに足しました".to_string(),
                None if self.appended => "CSV。ファイルが無かったので、新しく作りました".to_string(),
                None => "CSV".to_string(),
            });
            finished = Some(match undo {
                // じかに足した: 置き換えるファイルは無い。取りやめるときは、足す前の長さに戻す
                Some(undo) => Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: Some(undo), children: Vec::new(), remove: Vec::new(), folder: false, db: None, update: None },
                None => {
                    let (tmp_path, path) = part.unwrap_or((self.tmp_path.clone(), self.path.clone()));
                    Finished { tmp_path, path, done: false, append: None, more: Vec::new(), undo: None, children: Vec::new(), remove: Vec::new(), folder: false, db: None, update: None }
                }
            });
        }
        if self.writer.is_some() {
            self.append_finished(true)?;
            if let Some(mut w) = self.writer.take() {
                match self.append.take() {
                    None => {
                        w.close()?;
                        finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: None, children: Vec::new(), remove: Vec::new(), folder: false, db: None, update: None });
                    }
                    // APPEND で行が1つも無かった: ファイルには触れない（足す前の長さに戻して、印を消す）
                    Some(append) if self.rows == 0 && self.appended => {
                        drop(w);
                        drop(append);
                        let len = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
                        finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: None, more: Vec::new(), undo: Some((self.path.clone(), len)), children: Vec::new(), remove: Vec::new(), folder: false, db: None, update: None });
                    }
                    Some(append) => {
                        // 足した Row Group をファイルに書き終えてから、書き出し役が最後に書く「足した分だけの目次」を捨てる
                        w.flush()?;
                        let groups = w.flushed_row_groups().to_vec();
                        if let Sink::Tail(t) = w.inner_mut() {
                            t.discard();
                        }
                        let Sink::Tail(tail) = w.into_inner()? else { unreachable!("足すときの書き先は、ファイルの後ろ") };
                        finished = Some(Finished { tmp_path: self.tmp_path.clone(), path: self.path.clone(), done: false, append: Some((append, tail, groups, self.inserted)), more: Vec::new(), undo: None, children: Vec::new(), remove: Vec::new(), folder: false, db: None, update: None });
                    }
                }
            }
        }
        let inserted = match (self.inserted, finished.as_ref().and_then(|f| f.append.as_ref())) {
            (true, Some((append, ..))) => Some(crate::update::with_insert(append.old(), 0)?.1),
            (true, None) => Some(0),
            _ => None,
        };
        Ok((WriteSummary { csv: self.csv_note.clone(), appended: self.appended, append_note: self.append_note, inserted, folder, modified, updated, deleted, rows: self.rows, row_groups: self.row_groups, max_parallel: self.max_parallel }, finished))
    }

    /// INSERT 文の書き先にする（足したことを、新しい版として残す。リファレンス 17.9）
    pub fn set_inserted(&mut self) {
        self.inserted = true;
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }
}

/// 書き終えて、本来の名前に置き換える前の一時ファイル。
/// commit() で置き換える。置き換えずに破棄されたら（後の出力でエラーになった・中断したなど）一時ファイルを消す
pub struct Finished {
    tmp_path: PathBuf,
    path: PathBuf,
    done: bool,
    /// 前からあるファイルの後ろに足したとき: commit で目次を書き直す。破棄されたら、足す前に戻す（Append の Drop）
    /// 足す途中のもの・書き先・足した Row Group・INSERT 文で足したか（足したことを、新しい版として目次に書く）
    append: Option<(Append, Tail, Vec<RowGroupMetaData>, bool)>,
    /// 2個目からのファイル（CSV を分けて書いたとき）: (一時ファイル, 本来の名前)
    more: Vec<(PathBuf, PathBuf)>,
    /// CSV の後ろにじかに足したとき: (ファイル, 足す前の長さ)。置き換えるファイルは無い。破棄されたら、この長さに戻す
    undo: Option<(PathBuf, u64)>,
    /// フォルダに分けて書いたとき: フォルダごとのファイル（それぞれを置き換える）と、その後に消す前からあったファイル
    children: Vec<Finished>,
    remove: Vec<PathBuf>,
    folder: bool,
    /// DB の表に書いたとき: commit で確定する。破棄されたら、取り消す（DbOut の Drop）
    db: Option<Box<crate::db_out::DbOut>>,
    /// UPDATE 文の行を溜めたとき: commit で、更新分としてファイルの後ろに繋ぐ。破棄されたら、何も書かない
    update: Option<Box<crate::update::UpdateOut>>,
}

impl Finished {
    /// 本来の名前に置き換える。置き換えられなければ、書き終えた一時ファイルを残して、その場所を知らせる
    pub fn commit(mut self) -> Result<()> {
        self.done = true;
        if let Some((append, tail, groups, inserted)) = self.append.take() {
            let rows: i64 = groups.iter().map(|g| g.num_rows()).sum();
            if inserted && rows > 0 {
                let ((key, text), _) = crate::update::with_insert(append.old(), rows as u64)?;
                return append.commit_with(tail, &groups, Some((key, text)));
            }
            return append.commit(tail, &groups);
        }
        // じかに足した CSV は、もう書き終えている
        if self.undo.take().is_some() {
            return Ok(());
        }
        // DB の表に書いた: 確定する
        if let Some(db) = self.db.take() {
            return db.commit();
        }
        // UPDATE 文: 更新分を繋ぐ
        if let Some(update) = self.update.take() {
            return update.commit();
        }
        // フォルダに分けて書いた: 新しいファイルをすべて置いてから、前からあったファイルを消す（OUTPUT）
        if self.folder {
            for child in std::mem::take(&mut self.children) {
                child.commit()?;
            }
            for old in std::mem::take(&mut self.remove) {
                std::fs::remove_file(&old).map_err(|e| DataFusionError::Execution(format!("前からあったファイル {} を消せませんでした（{e}）。新しいファイルは書き終えています", old.display())))?;
                // Spark などが横に置く、確かめ用のファイル（.名前.crc）も、一緒に消す（残すと、もう無いファイルのものになる）
                if let Some(name) = old.file_name() {
                    let _ = std::fs::remove_file(old.with_file_name(format!(".{}.crc", name.to_string_lossy())));
                }
            }
            return Ok(());
        }
        std::fs::rename(&self.tmp_path, &self.path).map_err(|e| {
            DataFusionError::Execution(format!(
                "{} に置き換えられませんでした（{e}）。書き終えた結果は {} に残しています（ほかのアプリでファイルを開いていないか確かめてから、名前を変えてください）",
                self.path.display(),
                self.tmp_path.display()
            ))
        })?;
        // ファイルをまるごと置き換えたので、前のファイルの「足している途中」の印が残っていても、もう意味が無い
        let _ = std::fs::remove_file(crate::append::rollback_path(&self.path));
        for (tmp, path) in std::mem::take(&mut self.more) {
            std::fs::rename(&tmp, &path).map_err(|e| {
                DataFusionError::Execution(format!("{} に置き換えられませんでした（{e}）。書き終えた結果は {} に残しています（ほかのアプリでファイルを開いていないか確かめてください）", path.display(), tmp.display()))
            })?;
        }
        Ok(())
    }
}

impl Drop for Finished {
    fn drop(&mut self) {
        // 足したまま破棄されたら、先に書き先を閉じて（排他が外れる）から、足す前に戻す
        if let Some((append, tail, ..)) = self.append.take() {
            drop(tail);
            drop(append);
            return;
        }
        if self.folder {
            return; // フォルダごとのファイルは、それぞれが自分の一時ファイルを片付ける
        }
        if let Some((path, len)) = self.undo.take() {
            if !self.done {
                crate::csv_out::truncate(&path, len);
            }
            return;
        }
        if !self.done {
            let _ = std::fs::remove_file(&self.tmp_path);
            for (tmp, _) in &self.more {
                let _ = std::fs::remove_file(tmp);
            }
        }
    }
}

/// 1つの Row Group のすべての列を、届いたバッチから順にエンコードする（列の並びは compute_leaves の葉の順）
fn encode(
    schema: &SchemaRef,
    mut writers: Vec<ArrowColumnWriter>,
    batches: std::sync::mpsc::Receiver<RecordBatch>,
) -> Result<Vec<ArrowColumnChunk>> {
    for batch in batches {
        let mut next = writers.iter_mut();
        for (array, field) in batch.columns().iter().zip(schema.fields()) {
            for leaf in compute_leaves(field, array)? {
                next.next().expect("列の数が合う").write(&leaf)?;
            }
        }
    }
    Ok(writers.into_iter().map(|w| w.close()).collect::<std::result::Result<Vec<_>, _>>()?)
}

impl Drop for OutputWriter {
    /// finish() されずに破棄された（＝途中でエラーになった）場合は一時ファイルを消す。
    /// エンコード中のスレッドは終わるまで待つ（枠を返すため。結果は捨てる）
    fn drop(&mut self) {
        for mut job in self.jobs.drain(..) {
            job.sender = None;
            let _ = job.handle.join();
        }
        // CSV を書いている途中なら、ファイルを閉じて一時ファイルを消す（CsvOut の Drop）
        self.csv = None;
        if let Some(w) = self.writer.take() {
            drop(w);
            match self.append.take() {
                // 足している途中なら、足す前に戻す（Append の Drop）
                Some(append) => drop(append),
                None => {
                    let _ = std::fs::remove_file(&self.tmp_path);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

    /// 置き換えずに破棄したら一時ファイルを消す。置き換えに失敗したら（ほかのアプリが開いている）、
    /// 書き終えた一時ファイルを残して場所を知らせる（spec §9）
    #[test]
    fn 書き終えてから置き換える() {
        let dir = std::env::temp_dir().join(format!("etl_output_commit_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
        let path = dir.join("o.parquet");
        let tmp = dir.join("o.parquet.tmp");
        let write = || {
            let mut w = OutputWriter::create(path.clone(), schema.clone()).unwrap();
            w.write(&batch).unwrap();
            w.finish_pending().unwrap().1.expect("書いたファイルがある")
        };

        // 破棄すると一時ファイルを消し、本来のファイルは作らない
        drop(write());
        assert!(!tmp.exists() && !path.exists());

        // commit で置き換える
        write().commit().unwrap();
        assert!(path.exists() && !tmp.exists());

        // 置き換え先をほかのアプリが開いている（共有を許さない）と失敗し、一時ファイルを残す
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            let held = std::fs::OpenOptions::new().read(true).share_mode(0).open(&path).unwrap();
            let e = write().commit().unwrap_err().to_string();
            assert!(e.contains("に置き換えられませんでした") && e.contains("o.parquet.tmp に残しています"), "{e}");
            assert!(tmp.exists());
            drop(held);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 書き終えたファイルの後ろに足す（src/append.rs）: 前からある行の後ろに、足した順に並ぶ。
    /// 足し終えずに破棄したら、足す前のファイルに戻る。足している間、前に目次を読んだ人は読めて、新しく開いた人はエラーになる
    #[test]
    fn 書き終えたファイルの後ろに足す() {
        use crate::append::{prev_len, rollback_path};
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let dir = std::env::temp_dir().join(format!("etl_output_append_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("o.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("s", DataType::Utf8, true)]));
        let batch = |from: i64, to: i64| {
            let names: Vec<Option<String>> = (from..to).map(|i| (i % 5 != 0).then(|| format!("名前{i}"))).collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values(from..to)), Arc::new(StringArray::from(names))]).unwrap()
        };
        // 読み戻した n の並びと、s の NULL の数
        let read = |path: &PathBuf| {
            let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
            assert_eq!(reader.schema().fields(), schema.fields(), "読み戻した列の型");
            let (mut ns, mut nulls) = (Vec::new(), 0);
            for b in reader.build().unwrap() {
                let b = b.unwrap();
                ns.extend(b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied());
                nulls += b.column(1).null_count();
            }
            (ns, nulls)
        };
        let len = |path: &PathBuf| std::fs::metadata(path).unwrap().len();
        let groups = |path: &PathBuf| SerializedFileReader::new(File::open(path).unwrap()).unwrap().metadata().clone();

        let mut w = OutputWriter::create(path.clone(), schema.clone()).unwrap();
        w.write(&batch(0, 1000)).unwrap();
        w.finish().unwrap();
        let first_len = len(&path);
        assert_eq!(prev_len(&groups(&path)), None);

        // 足す前に開いて、目次まで読み終えた人
        let early = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();

        // 1回目: 2つのバッチを足す。足している最中（目次を書く前）は、前からある部分だけ読める
        let mut w = OutputWriter::append(path.clone(), schema.clone()).unwrap();
        w.write(&batch(1000, 2500)).unwrap();
        w.write(&batch(2500, 3000)).unwrap();
        let (summary, finished) = w.finish_pending().unwrap();
        assert_eq!((summary.rows, summary.row_groups), (2000, 1));
        assert!(rollback_path(&path).exists());
        assert_eq!(std::fs::read_to_string(rollback_path(&path)).unwrap(), first_len.to_string());
        #[cfg(windows)]
        {
            use std::io::{Read, Seek, SeekFrom};
            let mut other = File::open(&path).unwrap();
            let mut buf = [0u8; 4];
            other.read_exact(&mut buf).unwrap();
            assert_eq!(&buf, b"PAR1");
            other.seek(SeekFrom::Start(first_len)).unwrap();
            assert_eq!(other.read(&mut buf).unwrap_err().raw_os_error(), Some(33), "足している部分は排他");
            assert!(ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).is_err(), "足している最中に開くとエラー");
            // ほかの実行は、同じファイルに足し始められない（前の人の印があるので）
            let e = OutputWriter::append(path.clone(), schema.clone()).err().unwrap().to_string();
            assert!(e.contains("足している途中で止まったままです"), "{e}");
        }
        finished.unwrap().commit().unwrap();
        assert!(!rollback_path(&path).exists());
        assert_eq!(read(&path), ((0..3000).collect(), 600));
        assert_eq!(prev_len(&groups(&path)), Some(first_len));
        // 前に目次を読んだ人は、足した後でも、前からあった行を読める
        assert_eq!(early.build().unwrap().map(|b| b.unwrap().num_rows()).sum::<usize>(), 1000);

        // 2回目・3回目（0行を足す）: 1つ前の長さが、足すたびに入れ替わる
        let second_len = len(&path);
        let mut w = OutputWriter::append(path.clone(), schema.clone()).unwrap();
        w.write(&batch(3000, 3010)).unwrap();
        w.finish().unwrap();
        let third_len = len(&path);
        OutputWriter::append(path.clone(), schema.clone()).unwrap().finish().unwrap();
        assert_eq!(read(&path), ((0..3010).collect(), 602));
        let meta = groups(&path);
        assert_eq!((meta.num_row_groups(), prev_len(&meta)), (3, Some(third_len)));
        assert!(second_len < third_len && third_len < len(&path));

        // 足し終えずに破棄する（書いている途中・書き終えて置き換える前）と、足す前のファイルに戻る
        let before = std::fs::read(&path).unwrap();
        let mut w = OutputWriter::append(path.clone(), schema.clone()).unwrap();
        w.write(&batch(5000, 9000)).unwrap();
        drop(w);
        assert!(std::fs::read(&path).unwrap() == before && !rollback_path(&path).exists());
        let mut w = OutputWriter::append(path.clone(), schema.clone()).unwrap();
        w.write(&batch(5000, 9000)).unwrap();
        let (_, finished) = w.finish_pending().unwrap();
        assert!(len(&path) > before.len() as u64);
        drop(finished);
        assert!(std::fs::read(&path).unwrap() == before && !rollback_path(&path).exists());

        // 列がそろっていないと足せない（ファイルはそのまま）
        let other = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true), Field::new("s", DataType::Int64, true)]));
        let e = OutputWriter::append(path.clone(), other).err().unwrap().to_string();
        assert!(e.contains("列がそろっていません（前からある列: n Int64, s Utf8 ／ 足す列: n Int64, s Int64）"), "{e}");
        assert!(std::fs::read(&path).unwrap() == before && !rollback_path(&path).exists());

        // 途中で止まった印が残っていると足せない。印の長さに切り詰めれば、足す前に戻る
        let mut broken = before.clone();
        broken.extend_from_slice(&[0u8; 3000]);
        std::fs::write(&path, &broken).unwrap();
        std::fs::write(rollback_path(&path), before.len().to_string()).unwrap();
        assert!(ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).is_err());
        let e = OutputWriter::append(path.clone(), schema.clone()).err().unwrap().to_string();
        assert!(e.contains("足している途中で止まったままです"), "{e}");
        let keep: u64 = std::fs::read_to_string(rollback_path(&path)).unwrap().parse().unwrap();
        std::fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(keep).unwrap();
        assert_eq!(read(&path), ((0..3010).collect(), 602));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Row Group の境目をまたぐバッチも、行の順番どおりに書ける
    #[test]
    fn row_group_の境目と行の順番() {
        let dir = std::env::temp_dir().join(format!("etl_output_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("o.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false), Field::new("s", DataType::Utf8, true)]));
        let mut w = OutputWriter::create(path.clone(), schema.clone()).unwrap();
        let per = w.rows_per_group;
        // Row Group 2 個と少し（バッチは Row Group の境目をまたぐ大きさ）
        let total = per * 2 + 10;
        let step = per / 3 + 7;
        let mut start = 0;
        while start < total {
            let n = step.min(total - start);
            let ids: Vec<i64> = (start..start + n).map(|i| i as i64).collect();
            let names: Vec<Option<String>> = ids.iter().map(|i| (i % 5 != 0).then(|| format!("s{i}"))).collect();
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(names))]).unwrap();
            w.write(&batch).unwrap();
            start += n;
        }
        let summary = w.finish().unwrap();
        assert_eq!((summary.rows, summary.row_groups), (total, 3));
        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let rgs: Vec<i64> = (0..reader.num_row_groups()).map(|i| reader.metadata().row_group(i).num_rows()).collect();
        assert_eq!(rgs, vec![per as i64, per as i64, 10]);
        // 行の順番: 読み戻した n が 0, 1, 2, ... の順
        let file = File::open(&path).unwrap();
        let rows = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap().build().unwrap();
        let mut expected = 0i64;
        for b in rows {
            let b = b.unwrap();
            let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for v in n.values() {
                assert_eq!(*v, expected);
                expected += 1;
            }
        }
        assert_eq!(expected as usize, total);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
