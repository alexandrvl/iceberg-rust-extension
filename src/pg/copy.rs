//! `COPY table FROM STDIN` for the Postgres writer.
//!
//! Text and CSV are accepted. Decoded rows take the same insert path as `INSERT`:
//! an open transaction buffers them, and autocommit append / merge-on-read may join
//! [`crate::write_lock::InsertGroups`]. `COPY TO` and binary `COPY` stay unimplemented.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef, TimeUnit};
use datafusion::sql::sqlparser::ast::{CopyOption, CopySource, CopyTarget, ObjectName, Statement};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::PrimitiveLiteral;
use iceberg::{Catalog, Result, TableIdent};

use crate::error::{invalid, unexpected};

/// Text or CSV decode settings for one `COPY FROM STDIN`.
#[derive(Clone, Debug)]
pub(crate) struct CopyFormat {
    pub csv: bool,
    pub delimiter: char,
    pub null: String,
    pub header: bool,
    pub quote: char,
    pub escape: char,
}

impl CopyFormat {
    fn text() -> Self {
        Self {
            csv: false,
            delimiter: '\t',
            null: "\\N".to_string(),
            header: false,
            quote: '"',
            escape: '"',
        }
    }

    fn csv() -> Self {
        Self {
            csv: true,
            delimiter: ',',
            null: String::new(),
            header: false,
            quote: '"',
            escape: '"',
        }
    }
}

/// Parsed `COPY ... FROM STDIN` ready to receive bytes.
#[derive(Clone, Debug)]
pub(crate) struct CopyPlan {
    pub ident: TableIdent,
    pub columns: Vec<String>,
    pub format: CopyFormat,
}

/// Bytes collected between `CopyInResponse` and `CopyDone`.
pub(crate) struct CopyInState {
    pub plan: CopyPlan,
    pub data: Vec<u8>,
}

/// Parse `COPY` and reject forms this slice does not implement.
pub(crate) fn plan_copy(stmt: &Statement, catalog_name: &str, search_path: &str) -> Result<CopyPlan> {
    let Statement::Copy {
        source,
        to,
        target,
        options,
        legacy_options,
        ..
    } = stmt
    else {
        return Err(invalid("not supported: expected COPY"));
    };
    if *to {
        return Err(invalid("not supported: COPY TO"));
    }
    if !matches!(target, CopyTarget::Stdin) {
        return Err(invalid("not supported: COPY FROM requires STDIN"));
    }
    let CopySource::Table { table_name, columns } = source else {
        return Err(invalid("not supported: COPY FROM a query"));
    };
    let ident = resolve_table(table_name, catalog_name, search_path)?;
    let mut format = CopyFormat::text();
    apply_legacy_options(&mut format, legacy_options)?;
    apply_options(&mut format, options)?;
    if format.header && !format.csv {
        return Err(invalid("not supported: COPY HEADER requires CSV"));
    }
    Ok(CopyPlan {
        ident,
        columns: columns.iter().map(|c| c.value.clone()).collect(),
        format,
    })
}

fn apply_options(format: &mut CopyFormat, options: &[CopyOption]) -> Result<()> {
    for option in options {
        match option {
            CopyOption::Format(name) => set_format_name(format, &name.value)?,
            CopyOption::Delimiter(ch) => format.delimiter = *ch,
            CopyOption::Null(value) => format.null = value.clone(),
            CopyOption::Header(true) => format.header = true,
            CopyOption::Header(false) => format.header = false,
            CopyOption::Quote(ch) => format.quote = *ch,
            CopyOption::Escape(ch) => format.escape = *ch,
            other => return Err(invalid(format!("not supported: COPY option {other}"))),
        }
    }
    Ok(())
}

fn apply_legacy_options(format: &mut CopyFormat, options: &[datafusion::sql::sqlparser::ast::CopyLegacyOption]) -> Result<()> {
    use datafusion::sql::sqlparser::ast::CopyLegacyOption::*;
    for option in options {
        match option {
            Binary => return Err(invalid("not supported: COPY BINARY")),
            Csv(_) => *format = CopyFormat::csv(),
            Delimiter(ch) => format.delimiter = *ch,
            Null(value) => format.null = value.clone(),
            Header => format.header = true,
            other => return Err(invalid(format!("not supported: COPY option {other}"))),
        }
    }
    Ok(())
}

fn set_format_name(format: &mut CopyFormat, name: &str) -> Result<()> {
    match name.to_ascii_lowercase().as_str() {
        "text" => {
            let header = format.header;
            *format = CopyFormat::text();
            format.header = header;
            Ok(())
        }
        "csv" => {
            let header = format.header;
            *format = CopyFormat::csv();
            format.header = header;
            Ok(())
        }
        "binary" => Err(invalid("not supported: COPY BINARY")),
        other => Err(invalid(format!("not supported: COPY FORMAT {other}"))),
    }
}

fn resolve_table(name: &ObjectName, catalog_name: &str, search_path: &str) -> Result<TableIdent> {
    let parts: Vec<String> = name.0.iter().map(|part| part.to_string().trim_matches('"').to_string()).collect();
    let parts = match parts.as_slice() {
        [c, rest @ ..] if rest.len() == 2 && c == catalog_name => rest.to_vec(),
        other => other.to_vec(),
    };
    match parts.as_slice() {
        [table] => TableIdent::from_strs([search_path, table]),
        [ns, table] => TableIdent::from_strs([ns, table]),
        _ => Err(invalid(format!("cannot resolve table {name}"))),
    }
}

/// Decode COPY payload into one Arrow batch aligned to `schema`.
pub(crate) fn decode_copy(schema: &ArrowSchemaRef, columns: &[String], format: &CopyFormat, bytes: &[u8]) -> Result<RecordBatch> {
    let text = std::str::from_utf8(bytes).map_err(|e| invalid(format!("COPY payload is not UTF-8: {e}")))?;
    let mut lines = split_records(text);
    if format.header && !lines.is_empty() {
        lines.remove(0);
    }
    let targets = column_targets(schema, columns)?;
    let mut rows: Vec<Vec<Option<String>>> = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        if line.is_empty() || *line == "\\." {
            continue;
        }
        let fields = if format.csv {
            parse_csv_line(line, format)?
        } else {
            parse_text_line(line, format)?
        };
        if fields.len() != targets.len() {
            return Err(invalid(format!(
                "COPY row {} has {} columns, expected {}",
                idx + 1,
                fields.len(),
                targets.len()
            )));
        }
        rows.push(fields);
    }
    rows_to_batch(schema, &targets, &rows)
}

fn column_targets(schema: &ArrowSchemaRef, columns: &[String]) -> Result<Vec<usize>> {
    if columns.is_empty() {
        return Ok((0..schema.fields().len()).collect());
    }
    columns
        .iter()
        .map(|name| schema.index_of(name).map_err(|_| invalid(format!("column {name} not found"))))
        .collect()
}

fn split_records(text: &str) -> Vec<&str> {
    text.split('\n').map(|line| line.strip_suffix('\r').unwrap_or(line)).collect()
}

fn parse_text_line(line: &str, format: &CopyFormat) -> Result<Vec<Option<String>>> {
    let mut fields = Vec::new();
    for raw in line.split(format.delimiter) {
        if raw == format.null {
            fields.push(None);
        } else {
            fields.push(Some(unescape_text(raw)?));
        }
    }
    Ok(fields)
}

fn unescape_text(raw: &str) -> Result<String> {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        let Some(next) = chars.next() else {
            return Err(invalid("COPY text ends with a backslash"));
        };
        out.push(match next {
            'b' => '\u{0008}',
            'f' => '\u{000c}',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'v' => '\u{000b}',
            '\\' => '\\',
            other => other,
        });
    }
    Ok(out)
}

fn parse_csv_line(line: &str, format: &CopyFormat) -> Result<Vec<Option<String>>> {
    let mut fields = Vec::new();
    let mut chars = line.chars().peekable();
    loop {
        let quoted = chars.peek() == Some(&format.quote);
        let mut value = String::new();
        if quoted {
            chars.next();
            loop {
                let Some(ch) = chars.next() else {
                    return Err(invalid("COPY CSV quoted field is not closed"));
                };
                if ch == format.escape && chars.peek() == Some(&format.quote) {
                    chars.next();
                    value.push(format.quote);
                    continue;
                }
                if ch == format.quote {
                    break;
                }
                value.push(ch);
            }
            if let Some(ch) = chars.next()
                && ch != format.delimiter
            {
                return Err(invalid("COPY CSV has trailing data after a quoted field"));
            }
            fields.push(Some(value));
        } else {
            while let Some(&ch) = chars.peek() {
                if ch == format.delimiter {
                    break;
                }
                value.push(ch);
                chars.next();
            }
            chars.next();
            if value == format.null {
                fields.push(None);
            } else {
                fields.push(Some(value));
            }
        }
        if chars.peek().is_none() {
            if line.ends_with(format.delimiter) {
                fields.push(if format.null.is_empty() { None } else { Some(String::new()) });
            }
            break;
        }
    }
    Ok(fields)
}

fn rows_to_batch(schema: &ArrowSchemaRef, targets: &[usize], rows: &[Vec<Option<String>>]) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let source = targets.iter().position(|t| *t == col_idx);
        let mut values: Vec<Option<&str>> = Vec::with_capacity(rows.len());
        for row in rows {
            match source {
                Some(src) => values.push(row[src].as_deref()),
                None if field.is_nullable() => values.push(None),
                None => return Err(invalid(format!("COPY is missing required column {}", field.name()))),
            }
        }
        columns.push(build_column(field.data_type(), field.is_nullable(), field.name(), &values)?);
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(crate::error::ext("build COPY batch"))
}

fn build_column(data_type: &DataType, nullable: bool, name: &str, values: &[Option<&str>]) -> Result<ArrayRef> {
    match data_type {
        DataType::Boolean => {
            let mut b = BooleanBuilder::new();
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => b.append_value(parse_bool(text)?),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::new();
            append_parsed(&mut b, values, nullable, name, |s| {
                s.parse::<i32>().map_err(|_| invalid(format!("invalid int {s}")))
            })?;
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::new();
            append_parsed(&mut b, values, nullable, name, |s| {
                s.parse::<i64>().map_err(|_| invalid(format!("invalid long {s}")))
            })?;
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::new();
            append_parsed(&mut b, values, nullable, name, |s| {
                s.parse::<f32>().map_err(|_| invalid(format!("invalid float {s}")))
            })?;
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::new();
            append_parsed(&mut b, values, nullable, name, |s| {
                s.parse::<f64>().map_err(|_| invalid(format!("invalid double {s}")))
            })?;
            Ok(Arc::new(b.finish()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut b = StringBuilder::new();
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => b.append_value(text),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Date32 => {
            let mut b = Date32Builder::new();
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => {
                        let datum = iceberg::spec::Datum::date_from_str(*text).map_err(|e| invalid(e.to_string()))?;
                        b.append_value(datum_int(&datum)?);
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut b = TimestampMicrosecondBuilder::new();
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => {
                        let micros = if tz.is_some() {
                            datum_long(&iceberg::spec::Datum::timestamptz_from_str(*text).map_err(|e| invalid(e.to_string()))?)?
                        } else {
                            datum_long(&iceberg::spec::Datum::timestamp_from_str(*text).map_err(|e| invalid(e.to_string()))?)?
                        };
                        b.append_value(micros);
                    }
                }
            }
            let array = b.finish();
            if let Some(zone) = tz {
                Ok(Arc::new(array.with_timezone(zone.clone())))
            } else {
                Ok(Arc::new(array))
            }
        }
        DataType::Decimal128(precision, scale) => {
            let mut b = Decimal128Builder::new()
                .with_precision_and_scale(*precision, *scale)
                .map_err(crate::error::ext("decimal column"))?;
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => {
                        let datum = iceberg::spec::Datum::decimal_from_str(*text).map_err(|e| invalid(e.to_string()))?;
                        b.append_value(datum_i128(&datum)?);
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::FixedSizeBinary(16) => {
            let mut b = FixedSizeBinaryBuilder::new(16);
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => {
                        let uuid = uuid::Uuid::parse_str(text).map_err(|e| invalid(format!("invalid uuid {text}: {e}")))?;
                        b.append_value(uuid.as_bytes()).map_err(crate::error::ext("uuid column"))?;
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            let mut b = BinaryBuilder::new();
            for value in values {
                match value {
                    None if nullable => b.append_null(),
                    None => return Err(invalid(format!("null in required column {name}"))),
                    Some(text) => b.append_value(parse_binary(text)?),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(invalid(format!("not supported: COPY column {name} type {other}"))),
    }
}

fn append_parsed<B, T>(builder: &mut B, values: &[Option<&str>], nullable: bool, name: &str, parse: impl Fn(&str) -> Result<T>) -> Result<()>
where
    B: AppendValue<T>,
{
    for value in values {
        match value {
            None if nullable => builder.append_null(),
            None => return Err(invalid(format!("null in required column {name}"))),
            Some(text) => builder.append_value(parse(text)?),
        }
    }
    Ok(())
}

trait AppendValue<T> {
    fn append_null(&mut self);
    fn append_value(&mut self, value: T);
}

impl AppendValue<i32> for Int32Builder {
    fn append_null(&mut self) {
        Int32Builder::append_null(self);
    }
    fn append_value(&mut self, value: i32) {
        Int32Builder::append_value(self, value);
    }
}
impl AppendValue<i64> for Int64Builder {
    fn append_null(&mut self) {
        Int64Builder::append_null(self);
    }
    fn append_value(&mut self, value: i64) {
        Int64Builder::append_value(self, value);
    }
}
impl AppendValue<f32> for Float32Builder {
    fn append_null(&mut self) {
        Float32Builder::append_null(self);
    }
    fn append_value(&mut self, value: f32) {
        Float32Builder::append_value(self, value);
    }
}
impl AppendValue<f64> for Float64Builder {
    fn append_null(&mut self) {
        Float64Builder::append_null(self);
    }
    fn append_value(&mut self, value: f64) {
        Float64Builder::append_value(self, value);
    }
}

fn parse_bool(text: &str) -> Result<bool> {
    match text.to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "y" | "yes" => Ok(true),
        "f" | "false" | "0" | "n" | "no" => Ok(false),
        other => Err(invalid(format!("invalid boolean {other}"))),
    }
}

fn parse_binary(text: &str) -> Result<Vec<u8>> {
    let hex = text.strip_prefix("\\x").or_else(|| text.strip_prefix("\\X")).unwrap_or(text);
    if hex.len() % 2 != 0 {
        return Err(invalid("invalid bytea hex"));
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|_| invalid(format!("invalid bytea {text}"))))
        .collect()
}

fn datum_int(datum: &iceberg::spec::Datum) -> Result<i32> {
    match datum.literal() {
        PrimitiveLiteral::Int(v) => Ok(*v),
        _ => Err(unexpected("date literal")),
    }
}

fn datum_long(datum: &iceberg::spec::Datum) -> Result<i64> {
    match datum.literal() {
        PrimitiveLiteral::Long(v) => Ok(*v),
        _ => Err(unexpected("timestamp literal")),
    }
}

fn datum_i128(datum: &iceberg::spec::Datum) -> Result<i128> {
    match datum.literal() {
        PrimitiveLiteral::Int128(v) => Ok(*v),
        _ => Err(unexpected("decimal literal")),
    }
}

/// Load the table Arrow schema used to decode COPY rows.
pub(crate) async fn table_arrow_schema(catalog: &dyn Catalog, ident: &TableIdent) -> Result<(ArrowSchemaRef, usize)> {
    let table = catalog.load_table(ident).await?;
    let schema = Arc::new(schema_to_arrow_schema(table.metadata().current_schema())?);
    let columns = schema.fields().len();
    Ok((schema, columns))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{Field, Schema};
    use datafusion::sql::sqlparser::dialect::GenericDialect;
    use datafusion::sql::sqlparser::parser::Parser;

    fn parse(sql: &str) -> Statement {
        Parser::parse_sql(&GenericDialect {}, sql).unwrap().pop().unwrap()
    }

    #[test]
    fn text_and_csv_decode() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, false),
        ]));
        let text = decode_copy(&schema, &[], &CopyFormat::text(), b"1\ta@x\t10\n2\t\\N\t20\n").unwrap();
        assert_eq!(text.num_rows(), 2);
        let csv = decode_copy(
            &schema,
            &[],
            &CopyFormat {
                header: true,
                ..CopyFormat::csv()
            },
            b"id,email,amount\n1,a@x,10\n2,,20\n",
        )
        .unwrap();
        assert_eq!(csv.num_rows(), 2);
    }

    #[test]
    fn copy_to_and_binary_are_rejected() {
        let err = plan_copy(&parse("COPY ns.orders TO STDOUT"), "ice", "ns").unwrap_err();
        assert!(err.to_string().contains("COPY TO"), "{err}");
        let err = plan_copy(&parse("COPY ns.orders FROM STDIN WITH (FORMAT binary)"), "ice", "ns").unwrap_err();
        assert!(err.to_string().contains("BINARY"), "{err}");
    }
}
