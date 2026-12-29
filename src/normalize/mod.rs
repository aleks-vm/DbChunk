//! Type normalization and value comparison rules (Phase 6).

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::Value as Json;

use crate::diff::Value;
use crate::plan::Tolerance;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiffResult {
    Equal,
    Different { explanation: String },
    TypeMismatch { explanation: String },
}

impl DiffResult {
    pub fn is_equal(&self) -> bool {
        matches!(self, DiffResult::Equal)
    }

    pub fn explanation(&self) -> Option<&str> {
        match self {
            DiffResult::Equal => None,
            DiffResult::Different { explanation } | DiffResult::TypeMismatch { explanation } => {
                Some(explanation)
            }
        }
    }
}

/// Canonical JSON: sorted object keys, no whitespace.
pub fn canonical_json(value: &Json) -> String {
    fn sort(value: &Json) -> Json {
        match value {
            Json::Object(map) => {
                let mut entries: Vec<(&String, &Json)> = map.iter().collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));
                let mut out = serde_json::Map::new();
                for (k, v) in entries {
                    out.insert(k.clone(), sort(v));
                }
                Json::Object(out)
            }
            Json::Array(items) => Json::Array(items.iter().map(sort).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&sort(value)).unwrap_or_default()
}

/// Parse a JSON string and canonicalize it; returns the input unchanged if it
/// is not valid JSON.
pub fn canonical_json_str(s: &str) -> Option<String> {
    serde_json::from_str::<Json>(s)
        .ok()
        .map(|v| canonical_json(&v))
}

#[derive(Debug, Clone, Default)]
pub struct TypeNormalizer {
    pub tolerance: Tolerance,
}

impl TypeNormalizer {
    pub fn new(tolerance: Tolerance) -> Self {
        Self { tolerance }
    }

    pub fn compare(&self, left: &Value, right: &Value) -> DiffResult {
        Self::compare_with(left, right, &self.tolerance)
    }

    pub fn compare_with(left: &Value, right: &Value, tolerance: &Tolerance) -> DiffResult {
        match (left, right) {
            (Value::Null, Value::Null) => DiffResult::Equal,
            (Value::Null, Value::String(s)) | (Value::String(s), Value::Null) => {
                if tolerance.null_equals_empty && s.is_empty() {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("NULL vs {}", describe(right)),
                    }
                }
            }
            (Value::Null, other) | (other, Value::Null) => DiffResult::Different {
                explanation: format!("NULL vs {}", describe(other)),
            },
            (Value::Bool(a), Value::Bool(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("boolean values differ: {a} vs {b}"),
                    }
                }
            }
            (Value::Int(a), Value::Int(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("integer values differ: {a} vs {b}"),
                    }
                }
            }
            (Value::Bytes(a), Value::Bytes(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!(
                            "binary values differ ({} vs {} bytes)",
                            a.len(),
                            b.len()
                        ),
                    }
                }
            }
            (Value::Date(a), Value::Date(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("date values differ: {a} vs {b}"),
                    }
                }
            }
            (Value::Time(a), Value::Time(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("time values differ: {a} vs {b}"),
                    }
                }
            }
            (Value::Timestamp(a), Value::Timestamp(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!(
                            "timestamp values differ: {} vs {}",
                            a.to_rfc3339(),
                            b.to_rfc3339()
                        ),
                    }
                }
            }
            (Value::NaiveTimestamp(a), Value::NaiveTimestamp(b)) => {
                if a == b {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("timestamp values differ: {a} vs {b}"),
                    }
                }
            }
            (Value::Timestamp(_), Value::NaiveTimestamp(_))
            | (Value::NaiveTimestamp(_), Value::Timestamp(_)) => DiffResult::TypeMismatch {
                explanation: "cannot compare timezone-aware timestamp with naive timestamp; \
                              configure timestamp_tz or align column types"
                    .to_string(),
            },
            (Value::String(a), Value::String(b)) => compare_strings(a, b, tolerance),
            (Value::Json(a), Value::Json(b)) => {
                let ca = canonical_json(a);
                let cb = canonical_json(b);
                if ca == cb {
                    DiffResult::Equal
                } else {
                    DiffResult::Different {
                        explanation: format!("canonical JSON values differ: {ca} vs {cb}"),
                    }
                }
            }
            (Value::Json(a), Value::String(b)) => compare_json_with_str(a, b, tolerance),
            (Value::String(a), Value::Json(b)) => compare_json_with_str(b, a, tolerance),
            // Numeric cross-type comparisons.
            (a, b) if is_numeric(a) && is_numeric(b) => compare_numeric(a, b, tolerance),
            // Attempt string coercion towards the other side's type.
            (Value::String(s), other) => coerce_and_compare(s, other, tolerance, true),
            (other, Value::String(s)) => coerce_and_compare(s, other, tolerance, false),
            (a, b) => DiffResult::TypeMismatch {
                explanation: format!("type mismatch: {} vs {}", a.type_name(), b.type_name()),
            },
        }
    }
}

fn describe(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::String(s) => format!("{s:?}"),
        other => format!("{} {:?}", other.type_name(), other),
    }
}

fn is_numeric(v: &Value) -> bool {
    matches!(v, Value::Int(_) | Value::Float(_) | Value::Decimal(_))
}

fn compare_strings(a: &str, b: &str, tolerance: &Tolerance) -> DiffResult {
    let (na, nb) = if tolerance.string_trim {
        (a.trim(), b.trim())
    } else {
        (a, b)
    };
    if na.as_bytes() == nb.as_bytes() {
        DiffResult::Equal
    } else {
        DiffResult::Different {
            explanation: format!("string values differ: {na:?} vs {nb:?}"),
        }
    }
}

fn compare_json_with_str(json: &Json, s: &str, tolerance: &Tolerance) -> DiffResult {
    let Some(parsed) = canonical_json_str(s) else {
        return DiffResult::TypeMismatch {
            explanation: "cannot parse string as JSON".to_string(),
        };
    };
    let canonical = canonical_json(json);
    if parsed == canonical {
        DiffResult::Equal
    } else {
        let _ = tolerance;
        DiffResult::Different {
            explanation: format!("canonical JSON values differ: {canonical} vs {parsed}"),
        }
    }
}

fn compare_numeric(a: &Value, b: &Value, tolerance: &Tolerance) -> DiffResult {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => {
            if x == y {
                DiffResult::Equal
            } else {
                DiffResult::Different {
                    explanation: format!("integer values differ: {x} vs {y}"),
                }
            }
        }
        (Value::Decimal(x), Value::Decimal(y)) => compare_decimals(*x, *y, tolerance.decimal_scale),
        (Value::Decimal(x), Value::Int(y)) => {
            compare_decimals(*x, Decimal::from(*y), tolerance.decimal_scale)
        }
        (Value::Int(x), Value::Decimal(y)) => {
            compare_decimals(Decimal::from(*x), *y, tolerance.decimal_scale)
        }
        (Value::Decimal(x), Value::Float(y)) => {
            compare_floats(x.to_f64().unwrap_or(f64::NAN), *y, tolerance)
        }
        (Value::Float(x), Value::Decimal(y)) => {
            compare_floats(*x, y.to_f64().unwrap_or(f64::NAN), tolerance)
        }
        (Value::Float(x), Value::Float(y)) => compare_floats(*x, *y, tolerance),
        (Value::Float(x), Value::Int(y)) => compare_floats(*x, *y as f64, tolerance),
        (Value::Int(x), Value::Float(y)) => compare_floats(*x as f64, *y, tolerance),
        _ => DiffResult::TypeMismatch {
            explanation: "type mismatch in numeric comparison".to_string(),
        },
    }
}

fn compare_decimals(a: Decimal, b: Decimal, scale: u32) -> DiffResult {
    let mut a = a;
    let mut b = b;
    a.rescale(scale);
    b.rescale(scale);
    if a == b {
        DiffResult::Equal
    } else {
        let diff = (a - b).abs();
        let max_abs = a.abs().max(b.abs());
        let rel = if max_abs.is_zero() {
            String::new()
        } else {
            format!(
                " ({}%)",
                ((diff / max_abs) * Decimal::from(100)).round_dp(4)
            )
        };
        DiffResult::Different {
            explanation: format!(
                "numeric difference {diff}{rel} exceeds tolerance scale {scale} (left {a}, right {b})"
            ),
        }
    }
}

fn compare_floats(a: f64, b: f64, tolerance: &Tolerance) -> DiffResult {
    if a == b || (a.is_nan() && b.is_nan()) {
        return DiffResult::Equal;
    }
    if a.is_nan() || b.is_nan() {
        return DiffResult::Different {
            explanation: format!("NaN compared with non-NaN: {a} vs {b}"),
        };
    }
    let diff = (a - b).abs();
    let allowed = tolerance
        .float_abs
        .max(tolerance.float_rel * a.abs().max(b.abs()));
    if diff <= allowed {
        DiffResult::Equal
    } else {
        DiffResult::Different {
            explanation: format!("float difference {diff} exceeds tolerance {allowed}"),
        }
    }
}

fn coerce_and_compare(
    s: &str,
    other: &Value,
    tolerance: &Tolerance,
    string_on_left: bool,
) -> DiffResult {
    let coerced = match other {
        Value::Int(_) => s.trim().parse::<i64>().ok().map(Value::Int),
        Value::Float(_) => s.trim().parse::<f64>().ok().map(Value::Float),
        Value::Decimal(_) => s.trim().parse::<Decimal>().ok().map(Value::Decimal),
        Value::Bool(_) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "1" => Some(Value::Bool(true)),
            "false" | "f" | "0" => Some(Value::Bool(false)),
            _ => None,
        },
        Value::Timestamp(_) => DateTime::parse_from_rfc3339(s.trim())
            .ok()
            .map(|d| Value::Timestamp(d.with_timezone(&Utc))),
        Value::Date(_) => chrono::NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d")
            .ok()
            .map(Value::Date),
        _ => None,
    };
    let Some(coerced) = coerced else {
        return DiffResult::TypeMismatch {
            explanation: format!(
                "type mismatch: string vs {} (coercion failed)",
                other.type_name()
            ),
        };
    };
    if string_on_left {
        TypeNormalizer::compare_with(&coerced, other, tolerance)
    } else {
        TypeNormalizer::compare_with(other, &coerced, tolerance)
    }
}

/// Compare two arbitrary numeric values as f64 (used for multiset sorting).
pub fn cmp_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, NaiveTime, TimeZone};
    use rust_decimal::Decimal;

    fn norm() -> TypeNormalizer {
        TypeNormalizer::new(Tolerance::default())
    }

    #[test]
    fn int_exact() {
        assert_eq!(
            norm().compare(&Value::Int(1), &Value::Int(1)),
            DiffResult::Equal
        );
        assert!(matches!(
            norm().compare(&Value::Int(1), &Value::Int(2)),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn float_within_tolerance_is_equal() {
        assert_eq!(
            norm().compare(&Value::Float(1.0), &Value::Float(1.0 + 1e-9)),
            DiffResult::Equal
        );
    }

    #[test]
    fn float_outside_tolerance_is_diff() {
        let r = norm().compare(&Value::Float(1.0), &Value::Float(1.0 + 1e-3));
        assert!(matches!(r, DiffResult::Different { .. }));
    }

    #[test]
    fn float_relative_tolerance() {
        let r = norm().compare(&Value::Float(1e9), &Value::Float(1e9 + 0.5));
        assert_eq!(r, DiffResult::Equal); // rel 1e-9 * 1e9 = 1.0
        let r = norm().compare(&Value::Float(1e9), &Value::Float(1e9 + 2.0));
        assert!(matches!(r, DiffResult::Different { .. }));
    }

    #[test]
    fn decimal_scale_rounding() {
        let a = Value::Decimal(Decimal::new(100000, 4)); // 10.0000
        let b = Value::Decimal(Decimal::new(1000004, 5)); // 10.00004
        let t = Tolerance {
            decimal_scale: 3,
            ..Default::default()
        };
        assert_eq!(TypeNormalizer::compare_with(&a, &b, &t), DiffResult::Equal);
        let t2 = Tolerance {
            decimal_scale: 6,
            ..Default::default()
        };
        assert!(matches!(
            TypeNormalizer::compare_with(&a, &b, &t2),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn string_trim() {
        let a = Value::String(" abc ".into());
        let b = Value::String("abc".into());
        assert!(matches!(
            norm().compare(&a, &b),
            DiffResult::Different { .. }
        ));
        let t = Tolerance {
            string_trim: true,
            ..Default::default()
        };
        assert_eq!(TypeNormalizer::compare_with(&a, &b, &t), DiffResult::Equal);
    }

    #[test]
    fn null_semantics() {
        assert_eq!(
            norm().compare(&Value::Null, &Value::Null),
            DiffResult::Equal
        );
        assert!(matches!(
            norm().compare(&Value::Null, &Value::Int(0)),
            DiffResult::Different { .. }
        ));
        let empty = Value::String(String::new());
        assert!(matches!(
            norm().compare(&Value::Null, &empty),
            DiffResult::Different { .. }
        ));
        let t = Tolerance {
            null_equals_empty: true,
            ..Default::default()
        };
        assert_eq!(
            TypeNormalizer::compare_with(&Value::Null, &empty, &t),
            DiffResult::Equal
        );
    }

    #[test]
    fn timestamps_with_different_timezone_same_instant() {
        let utc = Utc.with_ymd_and_hms(2024, 1, 1, 12, 0, 0).unwrap();
        let plus3 = DateTime::parse_from_rfc3339("2024-01-01T15:00:00+03:00")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(utc, plus3);
        assert_eq!(
            norm().compare(&Value::Timestamp(utc), &Value::Timestamp(plus3)),
            DiffResult::Equal
        );
        let other = Utc.with_ymd_and_hms(2024, 1, 1, 12, 0, 1).unwrap();
        assert!(matches!(
            norm().compare(&Value::Timestamp(utc), &Value::Timestamp(other)),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn naive_vs_aware_is_type_mismatch() {
        let aware = Value::Timestamp(Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap());
        let naive = Value::NaiveTimestamp(
            NaiveDate::from_ymd_opt(2024, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
        );
        assert!(matches!(
            norm().compare(&aware, &naive),
            DiffResult::TypeMismatch { .. }
        ));
    }

    #[test]
    fn date_and_time() {
        let d1 = Value::Date(NaiveDate::from_ymd_opt(2024, 5, 1).unwrap());
        let d2 = Value::Date(NaiveDate::from_ymd_opt(2024, 5, 2).unwrap());
        assert_eq!(norm().compare(&d1, &d1.clone()), DiffResult::Equal);
        assert!(matches!(
            norm().compare(&d1, &d2),
            DiffResult::Different { .. }
        ));
        let t1 = Value::Time(NaiveTime::from_hms_opt(1, 2, 3).unwrap());
        let t2 = Value::Time(NaiveTime::from_hms_opt(1, 2, 4).unwrap());
        assert_eq!(norm().compare(&t1, &t1.clone()), DiffResult::Equal);
        assert!(matches!(
            norm().compare(&t1, &t2),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn json_canonicalization() {
        let a: Json = serde_json::from_str(r#"{ "b": 2, "a": {"y": 1, "x": 2} }"#).unwrap();
        let b: Json = serde_json::from_str(r#"{"a":{"x":2,"y":1},"b":2}"#).unwrap();
        assert_eq!(canonical_json(&a), r#"{"a":{"x":2,"y":1},"b":2}"#);
        assert_eq!(
            norm().compare(&Value::Json(a), &Value::Json(b)),
            DiffResult::Equal
        );
        let c: Json = serde_json::from_str(r#"{"a":1}"#).unwrap();
        let d: Json = serde_json::from_str(r#"{"a":2}"#).unwrap();
        assert!(matches!(
            norm().compare(&Value::Json(c), &Value::Json(d)),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn bytes_exact() {
        assert_eq!(
            norm().compare(&Value::Bytes(vec![1, 2]), &Value::Bytes(vec![1, 2])),
            DiffResult::Equal
        );
        assert!(matches!(
            norm().compare(&Value::Bytes(vec![1, 2]), &Value::Bytes(vec![1, 3])),
            DiffResult::Different { .. }
        ));
    }

    #[test]
    fn type_mismatch_reported() {
        assert!(matches!(
            norm().compare(
                &Value::Bool(true),
                &Value::Date(NaiveDate::from_ymd_opt(2024, 1, 1).unwrap())
            ),
            DiffResult::TypeMismatch { .. }
        ));
    }

    #[test]
    fn numeric_string_coercion() {
        assert_eq!(
            norm().compare(&Value::String("10".into()), &Value::Int(10)),
            DiffResult::Equal
        );
        assert!(matches!(
            norm().compare(&Value::String("abc".into()), &Value::Int(10)),
            DiffResult::TypeMismatch { .. }
        ));
    }
}
