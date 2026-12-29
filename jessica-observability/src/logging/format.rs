//! Log event formatting with structured fields and redaction.

use std::fmt::{self, Write as _};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};
use tracing::Event;
use tracing::field::{Field, Visit};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

use super::LogFormat;
use super::redact::{is_sensitive_field, redact_text};

#[derive(Debug, Clone, Copy)]
pub(crate) struct RedactingFormatter {
    pub(crate) format: LogFormat,
    pub(crate) redact: bool,
}

impl<S, N> FormatEvent<S, N> for RedactingFormatter
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _context: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut visitor = FieldVisitor::new(self.redact);
        event.record(&mut visitor);
        let timestamp = format_utc_time(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        );
        let mut output = String::new();
        match self.format {
            LogFormat::Pretty => {
                write!(
                    &mut output,
                    "{timestamp} {:>5} {}: ",
                    metadata.level().as_str(),
                    metadata.target()
                )
                .map_err(|_| fmt::Error)?;
                if let Some(message) = visitor.message.as_deref() {
                    output.push_str(message);
                }
                for (key, value) in &visitor.fields {
                    write!(&mut output, " {key}={}", value.render_text())
                        .map_err(|_| fmt::Error)?;
                }
                output.push('\n');
            }
            _ => {
                let mut map = Map::new();
                for (key, value) in visitor.fields {
                    map.insert(key, value.to_json());
                }
                map.insert("ts".to_owned(), Value::String(timestamp));
                map.insert(
                    "level".to_owned(),
                    Value::String(metadata.level().as_str().to_owned()),
                );
                map.insert(
                    "target".to_owned(),
                    Value::String(metadata.target().to_owned()),
                );
                if let Some(message) = visitor.message {
                    map.insert("message".to_owned(), Value::String(message));
                }
                let line = serde_json::to_string(&Value::Object(map)).map_err(|_| fmt::Error)?;
                output.push_str(&line);
                output.push('\n');
            }
        }
        writer.write_str(&output)
    }
}

struct FieldVisitor {
    redact: bool,
    message: Option<String>,
    fields: Vec<(String, FieldValue)>,
}

impl FieldVisitor {
    fn new(redact: bool) -> Self {
        Self {
            redact,
            message: None,
            fields: Vec::new(),
        }
    }

    fn maybe_redact(&self, value: String) -> String {
        if self.redact {
            redact_text(&value)
        } else {
            value
        }
    }

    fn record_value(&mut self, field: &Field, value: FieldValue) {
        if self.redact && is_sensitive_field(field.name()) {
            self.fields.push((
                field.name().to_owned(),
                FieldValue::Text("[REDACTED]".to_owned()),
            ));
            return;
        }
        let value = match value {
            FieldValue::Text(text) => FieldValue::Text(self.maybe_redact(text)),
            other => other,
        };
        self.fields.push((field.name().to_owned(), value));
    }

    fn record_text(&mut self, field: &Field, value: String) {
        if field.name() == "message" {
            self.message = Some(self.maybe_redact(value));
        } else {
            self.record_value(field, FieldValue::Text(value));
        }
    }
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_text(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_text(field, value.to_owned());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_value(field, FieldValue::I64(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_value(field, FieldValue::U64(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_value(field, FieldValue::Bool(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record_value(field, FieldValue::F64(value));
    }
}

enum FieldValue {
    Text(String),
    I64(i64),
    U64(u64),
    Bool(bool),
    F64(f64),
}

impl FieldValue {
    fn to_json(&self) -> Value {
        match self {
            Self::Text(text) => Value::String(text.clone()),
            Self::I64(value) => Value::from(*value),
            Self::U64(value) => Value::from(*value),
            Self::Bool(value) => Value::from(*value),
            Self::F64(value) => {
                serde_json::Number::from_f64(*value).map_or(Value::Null, Value::Number)
            }
        }
    }

    fn render_text(&self) -> String {
        match self {
            Self::Text(text) => {
                if text
                    .chars()
                    .any(|character| character.is_whitespace() || matches!(character, '"' | '='))
                {
                    serde_json::to_string(text).unwrap_or_else(|_| format!("{text:?}"))
                } else {
                    text.clone()
                }
            }
            Self::I64(value) => value.to_string(),
            Self::U64(value) => value.to_string(),
            Self::Bool(value) => value.to_string(),
            Self::F64(value) => value.to_string(),
        }
    }
}

/// Formats a duration since the Unix epoch as UTC RFC 3339 with milliseconds.
pub(crate) fn format_utc_time(duration: Duration) -> String {
    let seconds = duration.as_secs();
    let millis = duration.subsec_millis();
    let days = (seconds / 86_400) as i64;
    let seconds_of_day = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = seconds_of_day / 3_600;
    let minute = (seconds_of_day % 3_600) / 60;
    let second = seconds_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Converts days since 1970-01-01 to a proleptic Gregorian calendar date.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = (z - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month as u32, day as u32)
}
