//! 行（Value の並び）を Arrow IPC のファイルに書いて読む（スピルの中間ファイル・ディスクの索引。spec §6）。
//!
//! 列の型は種類（Kind）ごとにそろえた型（canonical_type）で書く。行は batch_rows 行ずつのバッチ（塊）にまとめ、
//! 塊の番号で読み出せる（IPC のファイルは末尾に塊の場所の一覧を持つ）。

use std::fs::File;
use std::io::{BufReader, BufWriter};
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::error::{DataFusionError, Result};

use crate::value::{ColumnBuilder, ColumnReader, Kind, Value};

fn file_error(path: &Path, e: std::io::Error) -> DataFusionError {
    DataFusionError::Execution(format!("中間ファイル {} を開けません: {e}", path.display()))
}

/// 行をファイルに書く
pub struct RowFileWriter {
    schema: SchemaRef,
    builders: Vec<ColumnBuilder>,
    writer: FileWriter<BufWriter<File>>,
    batch_rows: usize,
    in_batch: usize,
    /// 塊ごとの先頭の行の、先頭 capture 個の値（ディスクの索引のキー。0 個でも塊の目次は要る。None なら目次を作らない）
    capture: Option<usize>,
    firsts: Vec<Vec<Value>>,
}

impl RowFileWriter {
    pub fn create(path: &Path, kinds: &[Kind], batch_rows: usize, capture: Option<usize>) -> Result<Self> {
        let schema: SchemaRef = Arc::new(Schema::new(
            kinds.iter().enumerate().map(|(i, k)| Field::new(format!("c{i}"), k.canonical_type(), true)).collect::<Vec<_>>(),
        ));
        let builders = kinds.iter().enumerate().map(|(i, k)| ColumnBuilder::new(&format!("c{i}"), k, k.canonical_type())).collect();
        let file = File::create(path).map_err(|e| file_error(path, e))?;
        let writer = FileWriter::try_new(BufWriter::new(file), &schema)?;
        Ok(RowFileWriter { schema, builders, writer, batch_rows, in_batch: 0, capture, firsts: Vec::new() })
    }

    pub fn push(&mut self, row: &[Value]) -> Result<()> {
        if let (0, Some(n)) = (self.in_batch, self.capture) {
            self.firsts.push(row[..n].to_vec());
        }
        for (b, v) in self.builders.iter_mut().zip(row) {
            b.append(v)?;
        }
        self.in_batch += 1;
        if self.in_batch == self.batch_rows {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let columns = self.builders.iter_mut().map(ColumnBuilder::finish).collect::<Result<Vec<_>>>()?;
        self.writer.write(&RecordBatch::try_new(self.schema.clone(), columns)?)?;
        self.in_batch = 0;
        Ok(())
    }

    /// 書き終える。塊ごとの先頭の行の値（capture 個）を返す
    pub fn finish(mut self) -> Result<Vec<Vec<Value>>> {
        if self.in_batch > 0 {
            self.flush()?;
        }
        self.writer.finish()?;
        Ok(self.firsts)
    }
}

/// ファイルの行を読む（先頭から1行ずつ、または塊の番号で）
pub struct RowFileReader {
    reader: FileReader<BufReader<File>>,
    kinds: Vec<Kind>,
    columns: Vec<ColumnReader>,
    row: usize,
    rows: usize,
}

impl RowFileReader {
    pub fn open(path: &Path, kinds: Vec<Kind>) -> Result<Self> {
        let file = File::open(path).map_err(|e| file_error(path, e))?;
        let reader = FileReader::try_new(BufReader::new(file), None)?;
        Ok(RowFileReader { reader, kinds, columns: Vec::new(), row: 0, rows: 0 })
    }

    fn decode(&self, batch: &RecordBatch) -> Result<Vec<ColumnReader>> {
        batch.columns().iter().zip(&self.kinds).map(|(a, k)| ColumnReader::new(a, k)).collect()
    }

    /// 次の行
    pub fn next_row(&mut self) -> Result<Option<Vec<Value>>> {
        while self.row == self.rows {
            let Some(batch) = self.reader.next() else { return Ok(None) };
            let batch = batch?;
            self.columns = self.decode(&batch)?;
            self.row = 0;
            self.rows = batch.num_rows();
        }
        let row = self.row;
        self.row += 1;
        Ok(Some(self.columns.iter().map(|c| c.value(row)).collect::<Result<Vec<_>>>()?))
    }

    /// 塊 i を、列の形のまま読む（列ごとの読み手と行数）
    pub fn read_batch(&mut self, i: usize) -> Result<(Vec<ColumnReader>, usize)> {
        self.reader.set_index(i)?;
        let Some(batch) = self.reader.next() else { return Ok((Vec::new(), 0)) };
        let batch = batch?;
        Ok((self.decode(&batch)?, batch.num_rows()))
    }
}
