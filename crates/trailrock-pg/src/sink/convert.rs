//! etl cells to JSON values and typed fields.

use std::{collections::HashMap, fmt::Write, net::IpAddr};

use chrono::{DateTime, Utc};
use etl::{
    data::{
        ArrayCell, Cell, TableRow, Timestamp, format_date, format_timestamp, format_timestamptz,
    },
    schema::ReplicatedTableSchema,
};
use serde_json::{Number, Value};
use trailrock_core::policy::Row;
use uuid::Uuid;

use super::error::SinkError;

fn float(value: f64) -> Value {
    Number::from_f64(value).map_or_else(|| Value::String(value.to_string()), Value::Number)
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("\\x");
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn list<T>(items: &[Option<T>], f: impl Fn(&T) -> Value) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| item.as_ref().map_or(Value::Null, &f))
            .collect(),
    )
}

fn array_json(array: &ArrayCell) -> Value {
    match array {
        ArrayCell::Bool(v) => list(v, |x| Value::Bool(*x)),
        ArrayCell::String(v) => list(v, |x| Value::String(x.clone())),
        ArrayCell::I16(v) => list(v, |x| Value::from(*x)),
        ArrayCell::I32(v) => list(v, |x| Value::from(*x)),
        ArrayCell::U32(v) => list(v, |x| Value::from(*x)),
        ArrayCell::I64(v) => list(v, |x| Value::from(*x)),
        ArrayCell::F32(v) => list(v, |x| float(f64::from(*x))),
        ArrayCell::F64(v) => list(v, |x| float(*x)),
        ArrayCell::Numeric(v) => list(v, |x| Value::String(x.to_string())),
        ArrayCell::Date(v) => list(v, |x| Value::String(format_date(x).to_string())),
        ArrayCell::Time(v) => list(v, |x| Value::String(x.to_string())),
        ArrayCell::TimeTz(v) => list(v, |x| Value::String(x.to_string())),
        ArrayCell::Timestamp(v) => list(v, |x| Value::String(format_timestamp(x).to_string())),
        ArrayCell::TimestampTz(v) => list(v, |x| Value::String(format_timestamptz(x).to_string())),
        ArrayCell::Uuid(v) => list(v, |x| Value::String(x.to_string())),
        ArrayCell::Json(v) => list(v, Clone::clone),
        ArrayCell::Bytes(v) => list(v, |x| Value::String(hex(x))),
    }
}

/// A cell as JSON text-compatible value; this is what the column policy stores.
pub(crate) fn cell_json(cell: &Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Bool(v) => Value::Bool(*v),
        Cell::String(v) => Value::String(v.clone()),
        Cell::I16(v) => Value::from(*v),
        Cell::I32(v) => Value::from(*v),
        Cell::U32(v) => Value::from(*v),
        Cell::I64(v) => Value::from(*v),
        Cell::F32(v) => float(f64::from(*v)),
        Cell::F64(v) => float(*v),
        Cell::Numeric(v) => Value::String(v.to_string()),
        Cell::Date(v) => Value::String(format_date(v).to_string()),
        Cell::Time(v) => Value::String(v.to_string()),
        Cell::TimeTz(v) => Value::String(v.to_string()),
        Cell::Timestamp(v) => Value::String(format_timestamp(v).to_string()),
        Cell::TimestampTz(v) => Value::String(format_timestamptz(v).to_string()),
        Cell::Uuid(v) => Value::String(v.to_string()),
        Cell::Json(v) => v.clone(),
        Cell::Bytes(v) => Value::String(hex(v)),
        Cell::Array(v) => array_json(v),
    }
}

/// One row, by column name.
pub(crate) struct RowView<'a> {
    table: String,
    cells: HashMap<&'a str, &'a Cell>,
}

impl<'a> RowView<'a> {
    pub(crate) fn new(
        schema: &'a ReplicatedTableSchema,
        row: &'a TableRow,
    ) -> Result<Self, SinkError> {
        let name = schema.name();
        let table = format!("{}.{}", name.schema, name.name);
        let columns: Vec<&str> = schema.column_schemas().map(|c| c.name.as_str()).collect();
        if columns.len() != row.values().len() {
            return Err(SinkError::Column {
                table,
                column: String::new(),
                problem: format!(
                    "{} columns in the schema and {} values in the row",
                    columns.len(),
                    row.values().len()
                ),
            });
        }
        Ok(Self {
            table,
            cells: columns.into_iter().zip(row.values()).collect(),
        })
    }

    fn bad(&self, column: &str, problem: &str) -> SinkError {
        SinkError::Column {
            table: self.table.clone(),
            column: column.to_owned(),
            problem: problem.to_owned(),
        }
    }

    /// Every column as JSON, the input of the column policy.
    pub(crate) fn json(&self) -> Row {
        self.cells
            .iter()
            .map(|(name, cell)| ((*name).to_owned(), cell_json(cell)))
            .collect()
    }

    fn cell(&self, column: &str) -> Result<Option<&'a Cell>, SinkError> {
        match self.cells.get(column) {
            None => Err(self.bad(column, "is not in the replicated columns")),
            Some(Cell::Null) => Ok(None),
            Some(cell) => Ok(Some(*cell)),
        }
    }

    pub(crate) fn opt_uuid(&self, column: &str) -> Result<Option<Uuid>, SinkError> {
        match self.cell(column)? {
            None => Ok(None),
            Some(Cell::Uuid(value)) => Ok(Some(*value)),
            Some(Cell::String(text)) => Uuid::parse_str(text)
                .map(Some)
                .map_err(|_| self.bad(column, "is not a uuid")),
            Some(_) => Err(self.bad(column, "is not a uuid")),
        }
    }

    pub(crate) fn uuid(&self, column: &str) -> Result<Uuid, SinkError> {
        self.opt_uuid(column)?
            .ok_or_else(|| self.bad(column, "is null"))
    }

    pub(crate) fn opt_text(&self, column: &str) -> Result<Option<String>, SinkError> {
        match self.cell(column)? {
            None => Ok(None),
            Some(Cell::String(text)) => Ok(Some(text.clone())),
            Some(_) => Err(self.bad(column, "is not text")),
        }
    }

    pub(crate) fn text(&self, column: &str) -> Result<String, SinkError> {
        self.opt_text(column)?
            .ok_or_else(|| self.bad(column, "is null"))
    }

    pub(crate) fn boolean(&self, column: &str) -> Result<bool, SinkError> {
        match self.cell(column)? {
            Some(Cell::Bool(value)) => Ok(*value),
            _ => Err(self.bad(column, "is not a boolean")),
        }
    }

    pub(crate) fn date(&self, column: &str) -> Result<DateTime<Utc>, SinkError> {
        match self.cell(column)? {
            Some(Cell::TimestampTz(Timestamp::Value(value))) => Ok(*value),
            _ => Err(self.bad(column, "is not a finite timestamptz")),
        }
    }

    /// A `text[]` or enum array, which etl may deliver as an array or as the text `{a,b}`.
    pub(crate) fn text_list(&self, column: &str) -> Result<Vec<String>, SinkError> {
        match self.cell(column)? {
            None => Ok(Vec::new()),
            Some(Cell::Array(ArrayCell::String(items))) => {
                Ok(items.iter().flatten().cloned().collect())
            }
            Some(Cell::String(text)) => Ok(text
                .trim_matches(['{', '}'])
                .split(',')
                .map(|item| item.trim_matches('"').trim().to_owned())
                .filter(|item| !item.is_empty())
                .collect()),
            Some(_) => Err(self.bad(column, "is not an array of text")),
        }
    }

    /// An `inet`, as text with an optional `/prefix`.
    pub(crate) fn opt_addr(&self, column: &str) -> Result<Option<IpAddr>, SinkError> {
        let Some(text) = self.opt_text(column)? else {
            return Ok(None);
        };
        let host = text.split_once('/').map_or(text.as_str(), |(host, _)| host);
        host.parse()
            .map(Some)
            .map_err(|_| self.bad(column, "is not an inet address"))
    }
}
