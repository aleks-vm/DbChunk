use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::diff::DiffRecord;

/// Line-oriented JSON writer for diff records.
pub struct Writer {
    writer: BufWriter<File>,
    written: u64,
}

impl Writer {
    pub fn new(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let file = File::create(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            written: 0,
        })
    }

    pub fn from_file(file: File) -> Self {
        Self {
            writer: BufWriter::new(file),
            written: 0,
        }
    }

    /// Open for appending (used by resume).
    pub fn append(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        Ok(Self {
            writer: BufWriter::new(file),
            written: 0,
        })
    }

    pub fn write_record(&mut self, record: &DiffRecord) -> anyhow::Result<()> {
        serde_json::to_writer(&mut self.writer, record)?;
        self.writer.write_all(b"\n")?;
        self.written += 1;
        Ok(())
    }

    pub fn flush(&mut self) -> anyhow::Result<()> {
        self.writer.flush()?;
        Ok(())
    }

    pub fn written(&self) -> u64 {
        self.written
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::{DiffType, KeyValue, Severity, Value};

    #[test]
    fn writes_jsonl_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("diffs.jsonl");
        let mut w = Writer::new(&path).unwrap();
        let rec = DiffRecord {
            partition_id: 0,
            key: vec![KeyValue::Int(1)],
            column: Some("name".into()),
            left: Some(Value::String("a".into())),
            right: Some(Value::String("b".into())),
            diff_type: DiffType::Changed,
            explanation: "string values differ".into(),
            severity: Severity::Error,
            row_index: 0,
        };
        w.write_record(&rec).unwrap();
        w.flush().unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<_> = content.lines().collect();
        assert_eq!(lines.len(), 1);
        let parsed: DiffRecord = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed, rec);
    }
}
