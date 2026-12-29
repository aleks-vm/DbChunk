use std::sync::Arc;

use arrow_array::builder::BinaryBuilder;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array,
    Int64Array, NullArray, RecordBatch, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Timelike, Utc};
use rust_decimal::Decimal;

use crate::diff::Value;
use crate::source::SourceError;

fn epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid epoch date")
}

fn infer_type(values: &[Value]) -> DataType {
    for v in values {
        match v {
            Value::Null => continue,
            Value::Bool(_) => return DataType::Boolean,
            Value::Int(_) => return DataType::Int64,
            Value::Float(_) => return DataType::Float64,
            Value::Decimal(d) => return DataType::Decimal128(38, d.scale() as i8),
            Value::String(_) => return DataType::Utf8,
            Value::Timestamp(_) => {
                return DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            Value::NaiveTimestamp(_) => return DataType::Timestamp(TimeUnit::Microsecond, None),
            Value::Date(_) => return DataType::Date32,
            Value::Time(_) => return DataType::Time64(TimeUnit::Microsecond),
            Value::Json(_) => return DataType::Utf8,
            Value::Bytes(_) => return DataType::Binary,
        }
    }
    DataType::Null
}

fn decimal_scale(values: &[Value]) -> i8 {
    values
        .iter()
        .filter_map(|v| match v {
            Value::Decimal(d) => Some(d.scale() as u8),
            _ => None,
        })
        .max()
        .unwrap_or(0)
        .min(38) as i8
}

fn build_array(data_type: &DataType, values: &[Value]) -> Result<ArrayRef, SourceError> {
    let len = values.len();
    let array: ArrayRef = match data_type {
        DataType::Null => Arc::new(NullArray::new(len)),
        DataType::Boolean => {
            let vals: Vec<Option<bool>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Bool(b) => Ok(Some(*b)),
                    other => Err(SourceError::Codec(format!(
                        "expected bool, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(BooleanArray::from(vals))
        }
        DataType::Int64 => {
            let vals: Vec<Option<i64>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Int(i) => Ok(Some(*i)),
                    other => Err(SourceError::Codec(format!(
                        "expected int, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(Int64Array::from(vals))
        }
        DataType::Float64 => {
            let vals: Vec<Option<f64>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Float(f) => Ok(Some(*f)),
                    Value::Int(i) => Ok(Some(*i as f64)),
                    other => Err(SourceError::Codec(format!(
                        "expected float, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(Float64Array::from(vals))
        }
        DataType::Decimal128(_, scale) => {
            let vals: Vec<Option<i128>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Decimal(d) => {
                        let mut d = *d;
                        if d.scale() != *scale as u32 {
                            d.rescale(*scale as u32);
                        }
                        Ok(Some(d.mantissa()))
                    }
                    Value::Int(i) => {
                        let mut d = Decimal::from(*i);
                        if *scale > 0 {
                            d.rescale(*scale as u32);
                        }
                        Ok(Some(d.mantissa()))
                    }
                    other => Err(SourceError::Codec(format!(
                        "expected decimal, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            let arr = Decimal128Array::from(vals)
                .with_precision_and_scale(38, *scale)
                .map_err(|e| SourceError::Codec(e.to_string()))?;
            Arc::new(arr)
        }
        DataType::Utf8 => {
            let vals: Vec<Option<String>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::String(s) => Ok(Some(s.clone())),
                    Value::Json(j) => Ok(Some(serde_json::to_string(j).unwrap_or_default())),
                    other => Err(SourceError::Codec(format!(
                        "expected string, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            let refs: Vec<Option<&str>> = vals.iter().map(|v| v.as_deref()).collect();
            Arc::new(StringArray::from(refs))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            if tz.is_some() {
                let vals: Vec<Option<i64>> = values
                    .iter()
                    .map(|v| match v {
                        Value::Null => Ok(None),
                        Value::Timestamp(ts) => Ok(Some(ts.timestamp_micros())),
                        Value::NaiveTimestamp(ts) => Ok(Some(ts.and_utc().timestamp_micros())),
                        other => Err(SourceError::Codec(format!(
                            "expected timestamp, got {}",
                            other.type_name()
                        ))),
                    })
                    .collect::<Result<_, _>>()?;
                Arc::new(TimestampMicrosecondArray::from(vals).with_timezone("UTC"))
            } else {
                let vals: Vec<Option<i64>> = values
                    .iter()
                    .map(|v| match v {
                        Value::Null => Ok(None),
                        Value::NaiveTimestamp(ts) => Ok(Some(ts.and_utc().timestamp_micros())),
                        Value::Timestamp(ts) => {
                            Ok(Some(ts.naive_utc().and_utc().timestamp_micros()))
                        }
                        other => Err(SourceError::Codec(format!(
                            "expected naive timestamp, got {}",
                            other.type_name()
                        ))),
                    })
                    .collect::<Result<_, _>>()?;
                Arc::new(TimestampMicrosecondArray::from(vals))
            }
        }
        DataType::Date32 => {
            let vals: Vec<Option<i32>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Date(d) => {
                        Ok(Some(d.signed_duration_since(epoch_date()).num_days() as i32))
                    }
                    other => Err(SourceError::Codec(format!(
                        "expected date, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(Date32Array::from(vals))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let vals: Vec<Option<i64>> = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::Time(t) => Ok(Some(
                        t.num_seconds_from_midnight() as i64 * 1_000_000
                            + (t.nanosecond() / 1000) as i64,
                    )),
                    other => Err(SourceError::Codec(format!(
                        "expected time, got {}",
                        other.type_name()
                    ))),
                })
                .collect::<Result<_, _>>()?;
            Arc::new(Time64MicrosecondArray::from(vals))
        }
        DataType::Binary => {
            let mut builder = BinaryBuilder::new();
            for v in values {
                match v {
                    Value::Null => builder.append_null(),
                    Value::Bytes(b) => builder.append_value(b),
                    other => {
                        return Err(SourceError::Codec(format!(
                            "expected bytes, got {}",
                            other.type_name()
                        )))
                    }
                }
            }
            Arc::new(builder.finish())
        }
        other => {
            return Err(SourceError::Codec(format!(
                "unsupported arrow type: {other}"
            )));
        }
    };
    Ok(array)
}

/// Build a RecordBatch from row-major values with the given column names.
pub fn batch_from_rows(names: &[String], rows: &[Vec<Value>]) -> Result<RecordBatch, SourceError> {
    let ncols = names.len();
    let mut columns: Vec<Vec<Value>> = vec![Vec::with_capacity(rows.len()); ncols];
    for row in rows {
        if row.len() != ncols {
            return Err(SourceError::Codec(format!(
                "row has {} values, expected {ncols}",
                row.len()
            )));
        }
        for (i, v) in row.iter().enumerate() {
            columns[i].push(v.clone());
        }
    }
    batch_from_columns(names, &columns)
}

/// Build a RecordBatch from column-major values.
pub fn batch_from_columns(
    names: &[String],
    columns: &[Vec<Value>],
) -> Result<RecordBatch, SourceError> {
    if names.len() != columns.len() {
        return Err(SourceError::Codec(format!(
            "schema has {} names but {} columns",
            names.len(),
            columns.len()
        )));
    }
    let mut fields = Vec::with_capacity(names.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(names.len());
    for (name, values) in names.iter().zip(columns.iter()) {
        let mut data_type = infer_type(values);
        if let DataType::Decimal128(_, _) = data_type {
            data_type = DataType::Decimal128(38, decimal_scale(values));
        }
        fields.push(Field::new(name, data_type.clone(), true));
        arrays.push(build_array(&data_type, values)?);
    }
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays).map_err(|e| SourceError::Codec(e.to_string()))
}

/// Extract a single value from an Arrow array.
pub fn value_at(array: &ArrayRef, idx: usize) -> Result<Value, SourceError> {
    if array.is_null(idx) {
        return Ok(Value::Null);
    }
    match array.data_type() {
        DataType::Null => Ok(Value::Null),
        DataType::Boolean => {
            let a = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| SourceError::Codec("bool downcast".into()))?;
            Ok(Value::Bool(a.value(idx)))
        }
        DataType::Int64 => {
            let a = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| SourceError::Codec("int downcast".into()))?;
            Ok(Value::Int(a.value(idx)))
        }
        DataType::Float64 => {
            let a = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| SourceError::Codec("float downcast".into()))?;
            Ok(Value::Float(a.value(idx)))
        }
        DataType::Decimal128(_, scale) => {
            let a = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| SourceError::Codec("decimal downcast".into()))?;
            Ok(Value::Decimal(Decimal::from_i128_with_scale(
                a.value(idx),
                *scale as u32,
            )))
        }
        DataType::Utf8 => {
            let a = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| SourceError::Codec("utf8 downcast".into()))?;
            Ok(Value::String(a.value(idx).to_string()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| SourceError::Codec("timestamp downcast".into()))?;
            let dt = DateTime::<Utc>::from_timestamp_micros(a.value(idx))
                .ok_or_else(|| SourceError::Codec("invalid timestamp value".into()))?;
            Ok(Value::Timestamp(dt))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| SourceError::Codec("timestamp downcast".into()))?;
            let dt = DateTime::<Utc>::from_timestamp_micros(a.value(idx))
                .ok_or_else(|| SourceError::Codec("invalid timestamp value".into()))?
                .naive_utc();
            Ok(Value::NaiveTimestamp(dt))
        }
        DataType::Date32 => {
            let a = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| SourceError::Codec("date downcast".into()))?;
            let d = epoch_date() + Duration::days(a.value(idx) as i64);
            Ok(Value::Date(d))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let a = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| SourceError::Codec("time downcast".into()))?;
            let micros = a.value(idx);
            let secs = (micros / 1_000_000) as u32;
            let nanos = ((micros % 1_000_000) * 1000) as u32;
            let t = NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)
                .ok_or_else(|| SourceError::Codec("invalid time value".into()))?;
            Ok(Value::Time(t))
        }
        DataType::Binary => {
            let a = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| SourceError::Codec("binary downcast".into()))?;
            Ok(Value::Bytes(a.value(idx).to_vec()))
        }
        other => Err(SourceError::Codec(format!(
            "unsupported arrow type in value_at: {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_values() {
        let names = vec![
            "i".to_string(),
            "f".to_string(),
            "s".to_string(),
            "d".to_string(),
            "ts".to_string(),
            "b".to_string(),
        ];
        let rows = vec![
            vec![
                Value::Int(1),
                Value::Float(1.5),
                Value::String("x".into()),
                Value::Decimal(Decimal::new(12345, 2)),
                Value::Timestamp(DateTime::<Utc>::from_timestamp(1000, 0).unwrap()),
                Value::Bytes(vec![1, 2, 3]),
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ];
        let batch = batch_from_rows(&names, &rows).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(value_at(batch.column(0), 0).unwrap(), Value::Int(1));
        assert_eq!(value_at(batch.column(1), 0).unwrap(), Value::Float(1.5));
        assert_eq!(
            value_at(batch.column(2), 0).unwrap(),
            Value::String("x".into())
        );
        assert_eq!(
            value_at(batch.column(3), 0).unwrap(),
            Value::Decimal(Decimal::new(12345, 2))
        );
        assert_eq!(value_at(batch.column(4), 0).unwrap(), rows[0][4]);
        assert_eq!(
            value_at(batch.column(5), 0).unwrap(),
            Value::Bytes(vec![1, 2, 3])
        );
        for i in 0..6 {
            assert_eq!(value_at(batch.column(i), 1).unwrap(), Value::Null);
        }
    }
}
