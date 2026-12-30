use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::diff::KeyValue;
use crate::plan::Partition;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Type-preserving serialization for key values in checkpoints. The compact
/// untagged representation used in diff JSON cannot distinguish timestamps
/// from strings when reading a checkpoint back, so partition bounds use an
/// explicitly tagged form instead.
mod key_serde {
    use super::*;

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum TaggedKey {
        Int(i64),
        String(String),
        Timestamp(DateTime<Utc>),
        Bytes(Vec<u8>),
    }

    impl From<&KeyValue> for TaggedKey {
        fn from(value: &KeyValue) -> Self {
            match value {
                KeyValue::Int(v) => Self::Int(*v),
                KeyValue::String(v) => Self::String(v.clone()),
                KeyValue::Timestamp(v) => Self::Timestamp(*v),
                KeyValue::Bytes(v) => Self::Bytes(v.clone()),
            }
        }
    }

    impl From<TaggedKey> for KeyValue {
        fn from(value: TaggedKey) -> Self {
            match value {
                TaggedKey::Int(v) => Self::Int(v),
                TaggedKey::String(v) => Self::String(v),
                TaggedKey::Timestamp(v) => Self::Timestamp(v),
                TaggedKey::Bytes(v) => Self::Bytes(v),
            }
        }
    }

    pub fn serialize<S>(value: &KeyValue, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        TaggedKey::from(value).serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<KeyValue, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(TaggedKey::deserialize(deserializer)?.into())
    }

    pub mod opt {
        use super::*;

        pub fn serialize<S>(value: &Option<KeyValue>, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            match value {
                Some(v) => TaggedKey::from(v).serialize(serializer),
                None => serializer.serialize_none(),
            }
        }

        pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<KeyValue>, D::Error>
        where
            D: Deserializer<'de>,
        {
            Ok(Option::<TaggedKey>::deserialize(deserializer)?.map(Into::into))
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionStatus {
    Pending,
    InProgress,
    Done,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionState {
    pub id: u32,
    #[serde(with = "key_serde")]
    pub from: KeyValue,
    #[serde(with = "key_serde")]
    pub to: KeyValue,
    #[serde(default)]
    pub inclusive_to: bool,
    pub status: PartitionStatus,
    #[serde(default)]
    pub diffs: u64,
    #[serde(default)]
    pub matched: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "key_serde::opt"
    )]
    pub last_key: Option<KeyValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub skipped: bool,
}

impl PartitionState {
    pub fn pending(partition: &Partition) -> Self {
        Self {
            id: partition.id,
            from: partition.from.clone(),
            to: partition.to.clone(),
            inclusive_to: partition.inclusive_to,
            status: PartitionStatus::Pending,
            diffs: 0,
            matched: 0,
            last_key: None,
            error: None,
            skipped: false,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self.status,
            PartitionStatus::Done | PartitionStatus::Skipped | PartitionStatus::Failed
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub job_id: Uuid,
    pub plan_hash: String,
    pub partitions: Vec<PartitionState>,
}

impl Checkpoint {
    pub fn new(job_id: Uuid, plan_hash: impl Into<String>, partitions: &[Partition]) -> Self {
        Self {
            job_id,
            plan_hash: plan_hash.into(),
            partitions: partitions.iter().map(PartitionState::pending).collect(),
        }
    }

    pub fn partition(&self, id: u32) -> Option<&PartitionState> {
        self.partitions.iter().find(|p| p.id == id)
    }

    pub fn partition_mut(&mut self, id: u32) -> Option<&mut PartitionState> {
        self.partitions.iter_mut().find(|p| p.id == id)
    }

    pub fn mark_in_progress(&mut self, id: u32) -> bool {
        match self.partition_mut(id) {
            Some(p) if p.status == PartitionStatus::Pending => {
                p.status = PartitionStatus::InProgress;
                true
            }
            // A stale in_progress partition from a crashed run is restarted.
            Some(p) if p.status == PartitionStatus::InProgress => true,
            _ => false,
        }
    }

    pub fn mark_done(&mut self, id: u32, diffs: u64, last_key: Option<KeyValue>) {
        self.mark_done_full(id, diffs, 0, last_key);
    }

    pub fn mark_done_full(
        &mut self,
        id: u32,
        diffs: u64,
        matched: u64,
        last_key: Option<KeyValue>,
    ) {
        if let Some(p) = self.partition_mut(id) {
            p.status = PartitionStatus::Done;
            p.diffs = diffs;
            p.matched = matched;
            p.last_key = last_key;
            p.error = None;
        }
    }

    pub fn mark_skipped(&mut self, id: u32) {
        if let Some(p) = self.partition_mut(id) {
            p.status = PartitionStatus::Skipped;
            p.diffs = 0;
            p.skipped = true;
            p.error = None;
        }
    }

    pub fn mark_failed(&mut self, id: u32, error: impl Into<String>) {
        if let Some(p) = self.partition_mut(id) {
            p.status = PartitionStatus::Failed;
            p.error = Some(error.into());
        }
    }

    pub fn pending_or_in_progress(&self) -> Vec<PartitionState> {
        self.partitions
            .iter()
            .filter(|p| {
                matches!(
                    p.status,
                    PartitionStatus::Pending | PartitionStatus::InProgress
                )
            })
            .cloned()
            .collect()
    }

    pub fn from_partitions(&self) -> Vec<Partition> {
        self.partitions
            .iter()
            .map(|p| Partition {
                id: p.id,
                from: p.from.clone(),
                to: p.to.clone(),
                inclusive_to: p.inclusive_to,
            })
            .collect()
    }

    /// Atomically write checkpoint: temp file in the same directory + rename.
    pub fn write_atomic(path: &Path, checkpoint: &Checkpoint) -> anyhow::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let tmp = temp_path(path);
        let data = serde_json::to_vec_pretty(checkpoint)?;
        {
            use std::io::Write;
            let mut file = std::fs::File::create(&tmp)?;
            file.write_all(&data)?;
            file.sync_all()?;
        }
        if cfg!(windows) && path.exists() {
            let _ = std::fs::remove_file(path);
        }
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    pub fn read(path: &Path) -> anyhow::Result<Checkpoint> {
        let data = std::fs::read(path)?;
        Ok(serde_json::from_slice(&data)?)
    }
}

fn temp_path(path: &Path) -> PathBuf {
    let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "checkpoint".to_string());
    let tmp_name = format!(".{file_name}.{pid}.{counter}.tmp");
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_roundtrip_and_atomic_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let job_id = Uuid::new_v4();
        let parts = vec![
            Partition::new(0, KeyValue::Int(1), KeyValue::Int(100)),
            Partition::inclusive(1, KeyValue::Int(100), KeyValue::Int(200)),
        ];
        let mut cp = Checkpoint::new(job_id, "deadbeef", &parts);
        cp.mark_in_progress(0);
        cp.mark_done(0, 5, Some(KeyValue::Int(99)));
        cp.mark_in_progress(1);
        Checkpoint::write_atomic(&path, &cp).unwrap();

        let loaded = Checkpoint::read(&path).unwrap();
        assert_eq!(loaded, cp);
        assert_eq!(loaded.partition(0).unwrap().status, PartitionStatus::Done);
        assert_eq!(
            loaded.partition(1).unwrap().status,
            PartitionStatus::InProgress
        );
        assert_eq!(loaded.pending_or_in_progress().len(), 1);
        assert_eq!(loaded.pending_or_in_progress()[0].id, 1);

        // No temp files left behind.
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
    }

    #[test]
    fn checkpoint_old_file_survives_failed_serialization() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let cp = Checkpoint::new(
            Uuid::new_v4(),
            "hash",
            &[Partition::new(0, KeyValue::Int(1), KeyValue::Int(2))],
        );
        Checkpoint::write_atomic(&path, &cp).unwrap();
        let before = std::fs::read(&path).unwrap();
        // Simulate a failed write by creating a temp file and not renaming.
        let _ = std::fs::write(dir.path().join(".checkpoint.json.tmp"), b"garbage");
        let after = std::fs::read(&path).unwrap();
        assert_eq!(before, after);
        assert_eq!(Checkpoint::read(&path).unwrap(), cp);
    }

    #[test]
    fn checkpoint_preserves_timestamp_and_bytes_key_types() {
        use chrono::TimeZone;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("checkpoint.json");
        let ts = Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap();
        let parts = vec![
            Partition::new(0, KeyValue::Timestamp(ts), KeyValue::Timestamp(ts)),
            Partition::new(1, KeyValue::Bytes(vec![1, 2]), KeyValue::Bytes(vec![3, 4])),
        ];
        let mut cp = Checkpoint::new(Uuid::new_v4(), "hash", &parts);
        cp.mark_done(0, 1, Some(KeyValue::Timestamp(ts)));
        cp.mark_done(1, 2, Some(KeyValue::Bytes(vec![9])));
        Checkpoint::write_atomic(&path, &cp).unwrap();
        let loaded = Checkpoint::read(&path).unwrap();
        assert_eq!(loaded, cp);
        assert!(matches!(
            loaded.partition(0).unwrap().from,
            KeyValue::Timestamp(_)
        ));
        assert!(matches!(
            loaded.partition(1).unwrap().last_key,
            Some(KeyValue::Bytes(_))
        ));
    }
}
