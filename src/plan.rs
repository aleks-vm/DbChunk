use std::fmt;

use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::diff::KeyValue;

fn default_batch_size() -> usize {
    5000
}

fn default_parallelism() -> usize {
    4
}

fn default_max_group_size() -> usize {
    10000
}

fn default_aggregate_timeout_ms() -> u64 {
    30_000
}

/// Complete comparison plan (see docs/plan-schema.md).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    pub source: SourceSpec,
    pub target: SourceSpec,
    pub key: Vec<String>,
    #[serde(default = "default_columns")]
    pub columns: Columns,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default)]
    pub tolerances: Tolerance,
    #[serde(default)]
    pub partitioning: Partitioning,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_parallelism")]
    pub parallelism: usize,
    #[serde(default = "default_max_group_size")]
    pub max_group_size: usize,
    #[serde(default)]
    pub allow_null_key: bool,
    /// Server-side `statement_timeout` in milliseconds; `None` means 0
    /// (disabled) which is recommended for streaming cursors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement_timeout_ms: Option<u64>,
    /// Client-side timeout for aggregate queries (count/minmax/hash/quantiles).
    #[serde(default = "default_aggregate_timeout_ms")]
    pub aggregate_timeout_ms: u64,
}

fn default_columns() -> Columns {
    Columns::All
}

/// Source or target endpoint description.
///
/// `dsn` is kept in a `SecretString` and redacted from `Debug` output.
#[derive(Clone, Serialize, Deserialize)]
pub struct SourceSpec {
    #[serde(with = "secret_string_serde")]
    pub dsn: SecretString,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    pub table: String,
}

impl SourceSpec {
    pub fn new(dsn: impl Into<String>, table: impl Into<String>) -> Self {
        Self {
            dsn: SecretString::new(dsn.into()),
            schema: None,
            table: table.into(),
        }
    }

    pub fn dsn(&self) -> &str {
        self.dsn.expose_secret()
    }
}

impl fmt::Debug for SourceSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceSpec")
            .field("dsn", &"<redacted>")
            .field("schema", &self.schema)
            .field("table", &self.table)
            .finish()
    }
}

mod secret_string_serde {
    use super::*;

    pub fn serialize<S: Serializer>(
        value: &SecretString,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(value.expose_secret())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<SecretString, D::Error> {
        let s = String::deserialize(deserializer)?;
        Ok(SecretString::new(s))
    }
}

/// Column selection: explicit list or `"*"` (all columns except key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Columns {
    All,
    List(Vec<String>),
}

impl Serialize for Columns {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Columns::All => serializer.serialize_str("*"),
            Columns::List(list) => list.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Columns {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Helper {
            Star(String),
            List(Vec<String>),
        }

        match Helper::deserialize(deserializer)? {
            Helper::Star(s) if s == "*" => Ok(Columns::All),
            Helper::Star(other) => Err(serde::de::Error::custom(format!(
                "columns must be \"*\" or a list of column names, got {other:?}"
            ))),
            Helper::List(list) => Ok(Columns::List(list)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Fast,
    Strict,
    Precheck,
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Mode::Fast => "fast",
            Mode::Strict => "strict",
            Mode::Precheck => "precheck",
        };
        f.write_str(s)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Tolerance {
    pub float_abs: f64,
    pub float_rel: f64,
    pub decimal_scale: u32,
    pub timestamp_tz: String,
    pub string_trim: bool,
    pub null_equals_empty: bool,
}

impl Default for Tolerance {
    fn default() -> Self {
        Self {
            float_abs: 1e-6,
            float_rel: 1e-9,
            decimal_scale: 6,
            timestamp_tz: "UTC".to_string(),
            string_trim: false,
            null_equals_empty: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PartitionStrategy {
    #[default]
    Auto,
    Ranges,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Partitioning {
    pub strategy: PartitionStrategy,
    pub count: usize,
    pub boundaries: Vec<KeyValue>,
}

impl Default for Partitioning {
    fn default() -> Self {
        Self {
            strategy: PartitionStrategy::Auto,
            count: 16,
            boundaries: Vec::new(),
        }
    }
}

/// A key range `[from, to)` (or `[from, to]` when `inclusive_to` is set).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partition {
    pub id: u32,
    pub from: KeyValue,
    pub to: KeyValue,
    #[serde(default)]
    pub inclusive_to: bool,
}

impl Partition {
    pub fn new(id: u32, from: KeyValue, to: KeyValue) -> Self {
        Self {
            id,
            from,
            to,
            inclusive_to: false,
        }
    }

    pub fn inclusive(id: u32, from: KeyValue, to: KeyValue) -> Self {
        Self {
            id,
            from,
            to,
            inclusive_to: true,
        }
    }
}

impl Plan {
    /// Basic structural validation independent of database metadata.
    pub fn validate(&self) -> Result<(), String> {
        if self.key.is_empty() {
            return Err("key must contain at least one column".to_string());
        }
        if self.batch_size == 0 {
            return Err("batch_size must be > 0".to_string());
        }
        if self.parallelism == 0 {
            return Err("parallelism must be > 0".to_string());
        }
        if self.max_group_size == 0 {
            return Err("max_group_size must be > 0".to_string());
        }
        if self.source.table.is_empty() || self.target.table.is_empty() {
            return Err("table names must not be empty".to_string());
        }
        if self.mode != Mode::Precheck
            && self.partitioning.strategy == PartitionStrategy::Auto
            && self.partitioning.count == 0
        {
            return Err("partitioning.count must be > 0 for auto strategy".to_string());
        }
        if self.partitioning.strategy == PartitionStrategy::Ranges
            && self.partitioning.boundaries.len() < 2
        {
            return Err(
                "partitioning.boundaries must contain at least 2 values for ranges strategy"
                    .to_string(),
            );
        }
        if self.tolerances.float_abs < 0.0 || self.tolerances.float_rel < 0.0 {
            return Err("float tolerances must be >= 0".to_string());
        }
        Ok(())
    }

    /// Resolve `columns: "*"` using table metadata: all non-key columns in table order.
    pub fn resolve_columns(&self, available: &[String]) -> Vec<String> {
        match &self.columns {
            Columns::All => available
                .iter()
                .filter(|c| !self.key.contains(c))
                .cloned()
                .collect(),
            Columns::List(list) => list.clone(),
        }
    }

    /// Stable hash of the plan (credentials excluded).
    pub fn plan_hash(&self) -> String {
        let mut clone = self.clone();
        // Do not include credentials in the hash.
        clone.source.dsn = SecretString::new(String::new());
        clone.target.dsn = SecretString::new(String::new());
        let json = serde_json::to_string(&clone).unwrap_or_default();
        let mut hasher = Sha256::new();
        hasher.update(json.as_bytes());
        hex::encode(hasher.finalize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = r#"
source:
  dsn: postgres://postgres:pg@localhost:5432/postgres
  table: t1
target:
  dsn: postgres://postgres:pg@localhost:5432/postgres
  table: t2
key: [id]
columns: "*"
mode: strict
tolerances:
  float_abs: 1e-5
  float_rel: 1e-8
  decimal_scale: 4
  timestamp_tz: UTC
  string_trim: true
  null_equals_empty: true
partitioning:
  strategy: auto
  count: 4
batch_size: 1000
parallelism: 2
"#;

    #[test]
    fn plan_roundtrip_yaml() {
        let plan: Plan = serde_yaml::from_str(YAML).unwrap();
        assert_eq!(plan.mode, Mode::Strict);
        assert_eq!(plan.columns, Columns::All);
        assert_eq!(plan.batch_size, 1000);
        assert_eq!(plan.parallelism, 2);
        assert_eq!(plan.partitioning.count, 4);
        assert!((plan.tolerances.float_abs - 1e-5).abs() < 1e-12);
        assert!(plan.tolerances.string_trim);
        let yaml = serde_yaml::to_string(&plan).unwrap();
        let again: Plan = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(again.mode, plan.mode);
        assert_eq!(again.columns, plan.columns);
        assert_eq!(again.key, plan.key);
        assert_eq!(again.source.table, plan.source.table);
        assert_eq!(again.source.dsn(), plan.source.dsn());
        // Debug output must not leak the password.
        assert!(!format!("{:?}", plan).contains("pg@localhost"));
    }

    #[test]
    fn plan_defaults() {
        let yaml = r#"
source: { dsn: "postgres://x", table: t1 }
target: { dsn: "postgres://x", table: t2 }
key: [id]
"#;
        let plan: Plan = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(plan.mode, Mode::Fast);
        assert_eq!(plan.batch_size, 5000);
        assert_eq!(plan.parallelism, 4);
        assert_eq!(plan.tolerances.decimal_scale, 6);
        assert_eq!(plan.partitioning.strategy, PartitionStrategy::Auto);
        assert!(plan.validate().is_ok());
    }

    #[test]
    fn plan_columns_list_and_hash_stable() {
        let yaml = r#"
source: { dsn: "postgres://a:secret@h/db", table: t1 }
target: { dsn: "postgres://a:secret@h/db", table: t2 }
key: [id]
columns: [name, amount]
"#;
        let plan: Plan = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            plan.columns,
            Columns::List(vec!["name".into(), "amount".into()])
        );
        let h1 = plan.plan_hash();
        let mut plan2 = plan.clone();
        plan2.source.dsn = secrecy::SecretString::new("postgres://other:creds@h/db".into());
        assert_eq!(h1, plan2.plan_hash());
        plan2.batch_size = 42;
        assert_ne!(h1, plan2.plan_hash());
    }
}
