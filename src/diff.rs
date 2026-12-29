use std::cmp::Ordering;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Value of a key column. Keys are sortable and not necessarily unique.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum KeyValue {
    Int(i64),
    String(String),
    Timestamp(DateTime<Utc>),
    Bytes(Vec<u8>),
}

impl KeyValue {
    fn rank(&self) -> u8 {
        match self {
            KeyValue::Int(_) => 0,
            KeyValue::String(_) => 1,
            KeyValue::Timestamp(_) => 2,
            KeyValue::Bytes(_) => 3,
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            KeyValue::Int(v) => Value::Int(*v),
            KeyValue::String(v) => Value::String(v.clone()),
            KeyValue::Timestamp(v) => Value::Timestamp(*v),
            KeyValue::Bytes(v) => Value::Bytes(v.clone()),
        }
    }

    /// Best-effort conversion from a generic column value to a key value.
    pub fn from_value(value: &Value) -> Option<KeyValue> {
        match value {
            Value::Int(v) => Some(KeyValue::Int(*v)),
            Value::String(v) => Some(KeyValue::String(v.clone())),
            Value::Timestamp(v) => Some(KeyValue::Timestamp(*v)),
            Value::Bytes(v) => Some(KeyValue::Bytes(v.clone())),
            Value::Decimal(d) => i64::try_from(*d).ok().map(KeyValue::Int),
            Value::Date(d) => Some(KeyValue::String(d.to_string())),
            _ => None,
        }
    }

    pub fn parse_boundary(s: &str, like: &KeyValue) -> Result<KeyValue, String> {
        match like {
            KeyValue::Int(_) => s
                .parse::<i64>()
                .map(KeyValue::Int)
                .map_err(|e| format!("invalid integer boundary {s:?}: {e}")),
            KeyValue::String(_) => Ok(KeyValue::String(s.to_string())),
            KeyValue::Timestamp(_) => DateTime::parse_from_rfc3339(s)
                .map(|d| KeyValue::Timestamp(d.with_timezone(&Utc)))
                .map_err(|e| format!("invalid timestamp boundary {s:?}: {e}")),
            KeyValue::Bytes(_) => Ok(KeyValue::Bytes(s.as_bytes().to_vec())),
        }
    }
}

impl Ord for KeyValue {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.rank().cmp(&other.rank()), (self, other)) {
            (Ordering::Equal, (KeyValue::Int(a), KeyValue::Int(b))) => a.cmp(b),
            (Ordering::Equal, (KeyValue::String(a), KeyValue::String(b))) => a.cmp(b),
            (Ordering::Equal, (KeyValue::Timestamp(a), KeyValue::Timestamp(b))) => a.cmp(b),
            (Ordering::Equal, (KeyValue::Bytes(a), KeyValue::Bytes(b))) => a.cmp(b),
            (rank, _) => rank,
        }
    }
}

impl PartialOrd for KeyValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl std::fmt::Display for KeyValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeyValue::Int(v) => write!(f, "{v}"),
            KeyValue::String(v) => write!(f, "{v}"),
            KeyValue::Timestamp(v) => write!(f, "{}", v.to_rfc3339()),
            KeyValue::Bytes(v) => write!(f, "{}", hex::encode(v)),
        }
    }
}

/// Generic column value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal(Decimal),
    String(String),
    Timestamp(DateTime<Utc>),
    NaiveTimestamp(NaiveDateTime),
    Date(NaiveDate),
    Time(NaiveTime),
    Json(serde_json::Value),
    Bytes(Vec<u8>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::Decimal(_) => "decimal",
            Value::String(_) => "string",
            Value::Timestamp(_) => "timestamp",
            Value::NaiveTimestamp(_) => "naive_timestamp",
            Value::Date(_) => "date",
            Value::Time(_) => "time",
            Value::Json(_) => "json",
            Value::Bytes(_) => "bytes",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffType {
    MissingLeft,
    MissingRight,
    Changed,
    DuplicateMismatch,
    TypeMismatch,
}

impl std::fmt::Display for DiffType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            DiffType::MissingLeft => "missing_left",
            DiffType::MissingRight => "missing_right",
            DiffType::Changed => "changed",
            DiffType::DuplicateMismatch => "duplicate_mismatch",
            DiffType::TypeMismatch => "type_mismatch",
        };
        f.write_str(s)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Error,
    Warning,
    Info,
}

impl std::fmt::Display for Severity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Severity::Error => "error",
            Severity::Warning => "warning",
            Severity::Info => "info",
        };
        f.write_str(s)
    }
}

/// Single difference record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiffRecord {
    #[serde(rename = "partition")]
    pub partition_id: u32,
    pub key: Vec<KeyValue>,
    pub column: Option<String>,
    pub left: Option<Value>,
    pub right: Option<Value>,
    pub diff_type: DiffType,
    pub explanation: String,
    pub severity: Severity,
    pub row_index: u64,
}

impl DiffRecord {
    /// Used by UI/MCP to address a specific diff record.
    pub fn diff_id(&self) -> u64 {
        self.row_index
    }

    pub fn key_map(&self, key_columns: &[String]) -> serde_json::Map<String, serde_json::Value> {
        let mut map = serde_json::Map::new();
        for (name, value) in key_columns.iter().zip(self.key.iter()) {
            map.insert(
                name.clone(),
                serde_json::to_value(value).unwrap_or(serde_json::Value::Null),
            );
        }
        map
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diff_record_json() {
        let rec = DiffRecord {
            partition_id: 3,
            key: vec![KeyValue::Int(12345)],
            column: Some("amount".to_string()),
            left: Some(Value::Decimal(Decimal::new(10000, 2))),
            right: Some(Value::Decimal(Decimal::new(10001, 2))),
            diff_type: DiffType::Changed,
            explanation: "numeric difference 0.01 exceeds tolerance 1e-6".to_string(),
            severity: Severity::Error,
            row_index: 7,
        };
        let json = serde_json::to_string(&rec).unwrap();
        assert!(json.contains("\"partition\":3"));
        assert!(json.contains("\"diff_type\":\"changed\""));
        assert!(json.contains("\"severity\":\"error\""));
        assert!(json.contains("\"column\":\"amount\""));
        let back: DiffRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(back, rec);

        let missing = DiffRecord {
            partition_id: 0,
            key: vec![KeyValue::String("abc".into())],
            column: None,
            left: None,
            right: None,
            diff_type: DiffType::MissingRight,
            explanation: "key missing on right".into(),
            severity: Severity::Error,
            row_index: 0,
        };
        let j = serde_json::to_string(&missing).unwrap();
        assert!(j.contains("\"diff_type\":\"missing_right\""));
        assert!(j.contains("\"left\":null"));
    }

    #[test]
    fn key_value_ordering() {
        let mut keys = vec![
            KeyValue::String("b".into()),
            KeyValue::Int(3),
            KeyValue::Int(1),
            KeyValue::String("a".into()),
        ];
        keys.sort();
        assert_eq!(
            keys,
            vec![
                KeyValue::Int(1),
                KeyValue::Int(3),
                KeyValue::String("a".into()),
                KeyValue::String("b".into())
            ]
        );
    }
}
