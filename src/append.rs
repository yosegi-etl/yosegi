//! 書き終えた Parquet ファイルの後ろに Row Group を足す（`LIVE;` の行ごとの OUTPUT。spec §3.10）。
//!
//! Parquet のファイルは「Row Group の並び＋最後に目次（フッター）」。目次は、各 Row Group がファイルの何バイト目にあるかを
//! 覚えているので、前からある部分を1バイトも動かさずに、
//!   1. 今のファイルの後ろ（古い目次の後ろ）に、新しい Row Group を書く
//!   2. 「前からある Row Group ＋ 足した Row Group」の目次を、最後に書く
//! とすれば足せる。古い目次は消さずに残す（まん中に残っても、読む側は最後の目次しか見ない）。
//!
//! 安全のための決まり（利用者の案。2026-12-22）:
//! - 足す前に、元のファイルの長さを `〜.parquet.rollback` に書く。足し終えたら消す。
//!   途中で止まったら（エラー・電源断）、元の長さに切り詰めれば、足す前のファイルに戻る。
//! - 足している間は、元の長さより後ろを排他にする（Windows）。すでに目次を読み終えた人は、前からある部分だけを読むので
//!   影響を受けない。足している最中に開いた人は、壊れた中身ではなくエラーを受け取る。
//! - 新しい目次の付加情報 `yosegi.append.prev_len` に、元のファイルの長さを入れる（＝1つ前の目次の終わりの位置）。
//!   古い目次にも、その1つ前の長さが入っているので、たどれば足した回ごとの長さが分かる。
//!
//! 読む側（このエンジン）: `.rollback` が残っているファイルは、足している最中か、足している途中で止まったままのどちらか。
//! どちらでも、印に書いてある長さまで（足す前の部分）は完成した Parquet なので、そこまでを読む
//! （pending_len・Readable・PrefixStore）。ファイルは切り詰めない（ほかの実行が足している最中かもしれないため）。
//!
//! 足した Row Group には、ページ単位の目次（中にファイルの位置を持つ）は付かない。Row Group 単位の統計は付くので、
//! where= で Row Group を読み飛ばすのは変わらない。

use std::fs::{File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::error::{DataFusionError, Result};
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::file::metadata::{FileMetaData, KeyValue, ParquetMetaData, ParquetMetaDataBuilder, ParquetMetaDataReader, ParquetMetaDataWriter, RowGroupMetaData};

/// 目次の付加情報の名前: 足す前のファイルの長さ（バイト）
pub const PREV_LEN_KEY: &str = "yosegi.append.prev_len";

/// 足している途中の印のファイル（中身は元のファイルの長さ）の名前
pub fn rollback_path(path: &Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".rollback");
    PathBuf::from(p)
}

fn error(message: String) -> DataFusionError {
    DataFusionError::Execution(message)
}

#[cfg(windows)]
mod lock {
    use std::fs::File;
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        event: *mut std::ffi::c_void,
    }
    unsafe extern "system" {
        fn LockFileEx(file: *mut std::ffi::c_void, flags: u32, reserved: u32, low: u32, high: u32, overlapped: *mut Overlapped) -> i32;
    }
    /// 排他（ほかの人は読めも書けもしない）＋すぐに結果を返す
    const EXCLUSIVE_NOW: u32 = 0x2 | 0x1;

    /// from バイト目より後ろを全部、排他にする（ファイルを閉じると外れる）
    pub fn tail(file: &File, from: u64) -> std::io::Result<()> {
        let mut at = Overlapped { internal: 0, internal_high: 0, offset: from as u32, offset_high: (from >> 32) as u32, event: std::ptr::null_mut() };
        // 長さは「ファイルの終わりより先まで」（位置＋長さが 64 ビットに収まる大きさ）
        // SAFETY: 開いているファイルのハンドルと、この呼び出しの間だけ生きている構造体を渡す
        let ok = unsafe { LockFileEx(file.as_raw_handle() as _, EXCLUSIVE_NOW, 0, u32::MAX, u32::MAX >> 1, &mut at) };
        if ok == 0 { Err(std::io::Error::last_os_error()) } else { Ok(()) }
    }
}

#[cfg(not(windows))]
mod lock {
    /// Windows 以外では、読む人を止める排他が無い（足している最中に開いた人は、目次が壊れているというエラーになる）
    pub fn tail(_file: &std::fs::File, _from: u64) -> std::io::Result<()> {
        Ok(())
    }
}

/// 足す Row Group の書き先。Parquet の書き出し役は「ファイルの先頭から書いている」つもりで動くので、
/// 最初に書く目印（4 バイト）を捨て、最後に書く「足した分だけの目次」も捨てる（discard）
pub struct Tail {
    file: File,
    skip: usize,
    discard: bool,
}

impl Tail {
    /// ここから後に書かれたものは捨てる
    pub fn discard(&mut self) {
        self.discard = true;
    }
}

impl Write for Tail {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if !self.discard {
            let skip = self.skip.min(buf.len());
            self.skip -= skip;
            self.file.write_all(&buf[skip..])?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

/// 足している途中のファイル。commit で目次を書いて足し終える。
/// commit せずに破棄されたら（エラー・中断）、元の長さに切り詰めて、足す前のファイルに戻す
pub struct Append {
    path: PathBuf,
    old: ParquetMetaData,
    old_len: u64,
    done: bool,
    /// S3 のオブジェクトに足すとき（path は、足す分だけを入れる手元のファイル。印・排他・切り詰めは要らない）
    remote: bool,
}

/// 足す行の列が、前からある列と同じか
fn check_columns(shown: &str, old: &ParquetMetaData, schema: &SchemaRef) -> Result<()> {
    let meta = old.file_metadata();
    let old_schema = parquet_to_arrow_schema(meta.schema_descr(), meta.key_value_metadata())?;
    // 文字列は、持ち方（Utf8・Utf8View・LargeUtf8）が違っても、Parquet の中では同じ形なので、同じ列として足せる
    let columns = |s: &datafusion::arrow::datatypes::Schema| {
        s.fields()
            .iter()
            .map(|f| match f.data_type() {
                DataType::Utf8View | DataType::LargeUtf8 => format!("{} {}", f.name(), DataType::Utf8),
                other => format!("{} {other}", f.name()),
            })
            .collect::<Vec<_>>()
    };
    if columns(&old_schema) != columns(schema) {
        return Err(error(format!(
            "{shown} に足せません。列がそろっていません（前からある列: {} ／ 足す列: {}）",
            columns(&old_schema).join(", "),
            columns(schema).join(", ")
        )));
    }
    if old.num_row_groups() >= i16::MAX as usize {
        return Err(error(format!("{shown} にはこれ以上足せません（Row Group が {} 個あります）", old.num_row_groups())));
    }
    Ok(())
}

impl Append {
    /// path の後ろに足し始める（schema は足す行の列。前からある列と同じでなければエラー）
    pub fn begin(path: &Path, schema: &SchemaRef) -> Result<(Append, Tail)> {
        let rollback = rollback_path(path);
        if rollback.exists() {
            return Err(error(format!(
                "{} は、前に足している途中で止まったままです（{} があります）。足す前の中身に戻すには、その中に書いてある長さ（バイト）にファイルを切り詰めてから、{} を消してください",
                path.display(),
                rollback.display(),
                rollback.display()
            )));
        }
        let mut file = OpenOptions::new().read(true).write(true).open(path).map_err(|e| {
            error(format!("{} に足せません（{e}）。ほかのアプリでファイルを開いていないか確かめてください", path.display()))
        })?;
        let old_len = file.metadata()?.len();
        let old = ParquetMetaDataReader::new().parse_and_finish(&file)?;
        check_columns(&path.display().to_string(), &old, schema)?;
        // 戻る位置を、ディスクに書き終えてから足し始める
        let mut mark = File::create(&rollback)?;
        mark.write_all(old_len.to_string().as_bytes())?;
        mark.sync_all()?;
        drop(mark);
        // 排他にできないのは、ほかの実行が足している最中かもしれない。そのファイルには触らず、自分の印だけ消す
        if let Err(e) = lock::tail(&file, old_len) {
            let _ = std::fs::remove_file(&rollback);
            return Err(error(format!("{} の後ろを排他にできません（{e}）。ほかの実行が足している最中かもしれません", path.display())));
        }
        let append = Append { path: path.to_path_buf(), old, old_len, done: false, remote: false };
        file.seek(SeekFrom::Start(old_len))?;
        Ok((append, Tail { file, skip: 4, discard: false }))
    }

    /// path の後ろに、Row Group ではないもの（更新分。src/update.rs）を足し始める。列は確かめない。
    /// 書いたものは、そのままファイルに入る（先頭の目印を捨てない）。返すのは、(足す役, 書き先, 元の長さ＝書き始める位置)
    pub fn begin_raw(path: &Path) -> Result<(Append, Tail, u64)> {
        let schema: SchemaRef = {
            let file = File::open(path).map_err(|e| error(format!("{} を開けません（{e}）", path.display())))?;
            let old = ParquetMetaDataReader::new().parse_and_finish(&file)?;
            Arc::new(parquet_to_arrow_schema(old.file_metadata().schema_descr(), old.file_metadata().key_value_metadata())?)
        };
        let (append, mut tail) = Self::begin(path, &schema)?;
        tail.skip = 0;
        let at = append.old_len;
        Ok((append, tail, at))
    }

    /// 前からある目次（足す前のもの）
    pub fn old(&self) -> &ParquetMetaData {
        &self.old
    }

    /// S3 のオブジェクト（目次 old・長さ old_len。shown は s3://… の名前）に足し始める。
    /// 足す分（新しい Row Group と、全体の新しい目次）だけを、手元のファイル staging に書く。
    /// 書き終えたものを、今あるオブジェクトの後ろにつないで上げるのは、呼んだ側（remote::S3Lib::append）
    pub fn begin_remote(staging: &Path, shown: &str, old: ParquetMetaData, old_len: u64, schema: &SchemaRef) -> Result<(Append, Tail)> {
        check_columns(shown, &old, schema)?;
        let file = File::create(staging).map_err(|e| error(format!("{} を作れません（{e}）", staging.display())))?;
        let append = Append { path: staging.to_path_buf(), old, old_len, done: false, remote: true };
        Ok((append, Tail { file, skip: 4, discard: false }))
    }

    /// 足し終える: 「前からある Row Group ＋ 足した Row Group」の目次を書く。
    /// groups は、tail に書いた Row Group（位置は書き出し役が数えたもの。ここでファイルの中の位置に直す）
    pub fn commit(self, tail: Tail, groups: &[RowGroupMetaData]) -> Result<()> {
        self.commit_with(tail, groups, None)
    }

    /// commit と同じ。extra があれば、目次の付加情報のその名前の値を、置き換える
    pub fn commit_with(mut self, tail: Tail, groups: &[RowGroupMetaData], extra: Option<(&str, String)>) -> Result<()> {
        let mut file = tail.file;
        let delta = self.old_len as i64 - 4;
        let mut all = self.old.row_groups().to_vec();
        for group in groups {
            let columns = group
                .columns()
                .iter()
                .map(|c| {
                    Ok(c.clone()
                        .into_builder()
                        .set_data_page_offset(c.data_page_offset() + delta)
                        .set_dictionary_page_offset(c.dictionary_page_offset().map(|o| o + delta))
                        .set_index_page_offset(c.index_page_offset().map(|o| o + delta))
                        .set_bloom_filter_offset(c.bloom_filter_offset().map(|o| o + delta))
                        // ページ単位の目次は書いていない
                        .set_offset_index_offset(None)
                        .set_offset_index_length(None)
                        .set_column_index_offset(None)
                        .set_column_index_length(None)
                        .build()?)
                })
                .collect::<Result<Vec<_>>>()?;
            let ordinal = i16::try_from(all.len()).map_err(|_| error(format!("{} にはこれ以上足せません（Row Group が多すぎます）", self.path.display())))?;
            let mut builder = group.clone().into_builder().set_column_metadata(columns).set_ordinal(ordinal);
            if let Some(offset) = group.file_offset() {
                builder = builder.set_file_offset(offset + delta);
            }
            all.push(builder.build()?);
        }
        let meta = self.old.file_metadata();
        let mut key_values: Vec<KeyValue> = meta.key_value_metadata().into_iter().flatten().filter(|kv| kv.key != PREV_LEN_KEY).cloned().collect();
        key_values.push(KeyValue::new(PREV_LEN_KEY.to_string(), self.old_len.to_string()));
        if let Some((key, value)) = extra {
            key_values.retain(|kv| kv.key != key);
            key_values.push(KeyValue::new(key.to_string(), value));
        }
        let rows = all.iter().map(|g| g.num_rows()).sum();
        let file_meta =
            FileMetaData::new(meta.version(), rows, meta.created_by().map(str::to_string), Some(key_values), meta.schema_descr_ptr(), meta.column_orders().cloned());
        let metadata = ParquetMetaDataBuilder::new(file_meta).set_row_groups(all).build();
        ParquetMetaDataWriter::new(&mut file, &metadata).finish()?;
        // ディスクに書き終えてから、途中の印を消す
        file.sync_all()?;
        drop(file);
        self.done = true;
        if !self.remote {
            std::fs::remove_file(rollback_path(&self.path))?;
        }
        Ok(())
    }
}

impl Drop for Append {
    /// 足し終えずに破棄された: 元の長さに切り詰めて、足す前のファイルに戻す。
    /// 戻せなかったら、途中の印（.rollback）を残す
    fn drop(&mut self) {
        if self.done {
            return;
        }
        // S3 に足す分の手元のファイルは、消すだけ（S3 には、まだ何も送っていない）
        if self.remote {
            let _ = std::fs::remove_file(&self.path);
            return;
        }
        let restored = OpenOptions::new().write(true).open(&self.path).and_then(|f| {
            f.set_len(self.old_len)?;
            f.sync_all()
        });
        if restored.is_ok() {
            let _ = std::fs::remove_file(rollback_path(&self.path));
        }
    }
}

/// 足す前のファイルの長さ（目次の付加情報から。足したことのないファイルなら None）
pub fn prev_len(metadata: &ParquetMetaData) -> Option<u64> {
    metadata.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == PREV_LEN_KEY)?.value.as_ref()?.parse().ok()
}

// ---------------------------------------------------------------------------
// 読む側: 足している途中の印が残っているファイルは、足す前の部分だけを読む
// ---------------------------------------------------------------------------

/// 足している途中の印（.rollback）が残っているファイルの、足す前の長さ（＝読める部分の長さ）。
/// 印が無い・中身が合わない（その長さの位置が Parquet の終わりの目印になっていない）なら None
pub fn pending_len(path: &Path) -> Option<u64> {
    let len: u64 = std::fs::read_to_string(rollback_path(path)).ok()?.trim().parse().ok()?;
    let mut file = File::open(path).ok()?;
    if len < 12 || len > file.metadata().ok()?.len() {
        return None;
    }
    let mut magic = [0u8; 4];
    file.seek(SeekFrom::Start(len - 4)).ok()?;
    file.read_exact(&mut magic).ok()?;
    (&magic == b"PAR1").then_some(len)
}

/// Parquet ファイルの、読める部分（ふつうは全体。足している途中の印が残っていれば、足す前の長さまで）
pub struct Readable {
    file: File,
    len: u64,
    /// 足している途中の印が残っていた
    pub pending: bool,
}

impl Readable {
    pub fn open(path: &Path) -> std::io::Result<Readable> {
        let pending = pending_len(path);
        let file = File::open(path)?;
        let len = match pending {
            Some(len) => len,
            None => file.metadata()?.len(),
        };
        Ok(Readable { file, len, pending: pending.is_some() })
    }
}

impl datafusion::parquet::file::reader::Length for Readable {
    fn len(&self) -> u64 {
        self.len
    }
}

impl datafusion::parquet::file::reader::ChunkReader for Readable {
    // 読める部分より先は読まない（先読みで、足している最中の排他の部分に触れないように）
    type T = BufReader<std::io::Take<File>>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        let mut file = self.file.try_clone()?;
        file.seek(SeekFrom::Start(start))?;
        Ok(BufReader::new(file.take(self.len.saturating_sub(start))))
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<bytes::Bytes> {
        let mut buffer = vec![0u8; length];
        self.get_read(start)?.read_exact(&mut buffer)?;
        Ok(buffer.into())
    }
}

/// フォルダの置き場のうち、1つのファイル（file）だけを「先頭から len バイトのファイル」として見せる（DataFusion に読ませるため）
#[derive(Debug)]
pub struct PrefixStore {
    inner: Arc<dyn ObjectStore>,
    file: ObjectPath,
    len: u64,
}

impl PrefixStore {
    /// path（フォルダの中のファイル）を、先頭から len バイトだけ読ませる置き場。2つ目は、その置き場の中でのファイルの名前
    pub fn new(path: &Path, len: u64) -> Result<(PrefixStore, String)> {
        let (Some(folder), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
            return Err(error(format!("{} の場所が分かりません", path.display())));
        };
        // from は日本語を %E6… の形に書き換えてしまうので、そのままの名前で作る
        let file = ObjectPath::parse(name).map_err(|e| error(e.to_string()))?;
        let inner = object_store::local::LocalFileSystem::new_with_prefix(folder).map_err(|e| error(e.to_string()))?;
        Ok((PrefixStore { inner: Arc::new(inner), file, len }, name.to_string()))
    }

    fn cut(&self, mut meta: ObjectMeta) -> ObjectMeta {
        if meta.location == self.file {
            meta.size = meta.size.min(self.len);
        }
        meta
    }
}

impl std::fmt::Display for PrefixStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PrefixStore({}, {} バイトまで)", self.inner, self.len)
    }
}

#[async_trait]
impl ObjectStore for PrefixStore {
    async fn put_opts(&self, location: &ObjectPath, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &ObjectPath, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, mut options: GetOptions) -> object_store::Result<GetResult> {
        if *location != self.file {
            return self.inner.get_opts(location, options).await;
        }
        let len = self.len;
        if !options.head {
            // どの読み方も、読める部分の中の「ここからここまで」に直す
            let range: Range<u64> = match options.range.take() {
                None => 0..len,
                Some(GetRange::Bounded(r)) => r.start..r.end.min(len),
                Some(GetRange::Offset(from)) => from..len,
                Some(GetRange::Suffix(n)) => len.saturating_sub(n)..len,
            };
            options.range = Some(GetRange::Bounded(range));
        }
        let mut result = self.inner.get_opts(location, options).await?;
        result.meta = self.cut(result.meta);
        result.range.end = result.range.end.min(len);
        Ok(result)
    }

    fn delete_stream(&self, locations: BoxStream<'static, object_store::Result<ObjectPath>>) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let (file, len) = (self.file.clone(), self.len);
        self.inner
            .list(prefix)
            .map(move |meta| {
                meta.map(|mut m| {
                    if m.location == file {
                        m.size = m.size.min(len);
                    }
                    m
                })
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> object_store::Result<ListResult> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        result.objects = result.objects.into_iter().map(|m| self.cut(m)).collect();
        Ok(result)
    }

    async fn copy_opts(&self, from: &ObjectPath, to: &ObjectPath, options: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
