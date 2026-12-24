// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fmt::{Arguments, Display};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};
use tantivy::schema::Type;

const MAX_PATTERN_BYTES: usize = 1024;
const MAX_WIDTH: usize = 1024;
const MAX_PRECISION: usize = 1024;

/// A bounded printf-style pattern compiled once when reading the mapping.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PrintfFormat {
    pattern: String,
    prefix: String,
    suffix: String,
    width: usize,
    precision: Option<usize>,
    zero_pad: bool,
    conversion: char,
}

impl TryFrom<String> for PrintfFormat {
    type Error = anyhow::Error;

    fn try_from(pattern: String) -> anyhow::Result<Self> {
        if pattern.len() > MAX_PATTERN_BYTES {
            bail!("output_format pattern exceeds {MAX_PATTERN_BYTES} bytes");
        }
        let (prefix, conversion) = read_literal(&pattern);
        let Some(conversion) = conversion else {
            bail!("output_format requires one conversion");
        };
        let (zero_pad, conversion) = match conversion.strip_prefix('0') {
            Some(remainder) => (true, remainder),
            None => (false, conversion),
        };
        let (width, remainder) = read_digits(conversion);
        let width = if width.is_empty() {
            0
        } else {
            bounded_number(width, MAX_WIDTH, "width")?
        };
        let (precision, remainder) = if let Some(precision) = remainder.strip_prefix('.') {
            let (digits, remainder) = read_digits(precision);
            let precision = bounded_number(digits, MAX_PRECISION, "precision")?;
            (Some(precision), remainder)
        } else {
            (None, remainder)
        };
        let Some(conversion) = remainder.chars().next() else {
            bail!("output_format conversion is missing");
        };
        match conversion {
            'd' | 'u' | 'x' | 'X' if precision.is_some() => {
                bail!("output_format precision is only supported for %f and %s");
            }
            's' if zero_pad => bail!("output_format zero padding is only supported for numbers"),
            'd' | 'u' | 'x' | 'X' | 'f' | 's' => {}
            _ => bail!("unsupported output_format conversion"),
        }
        let (suffix, second_conversion) = read_literal(&remainder[conversion.len_utf8()..]);
        if second_conversion.is_some() {
            bail!("output_format requires exactly one conversion; escape literal % as %%");
        }
        Ok(Self {
            pattern,
            prefix,
            suffix,
            width,
            precision,
            zero_pad,
            conversion,
        })
    }
}

impl From<PrintfFormat> for String {
    fn from(format: PrintfFormat) -> Self {
        format.pattern
    }
}

impl PrintfFormat {
    pub(super) fn validate_for(&self, field_type: Type) -> anyhow::Result<()> {
        let valid = match field_type {
            Type::U64 => matches!(self.conversion, 'd' | 'u' | 'x' | 'X'),
            Type::I64 => matches!(self.conversion, 'd' | 'x' | 'X'),
            Type::F64 => self.conversion == 'f',
            Type::Str => self.conversion == 's',
            _ => false,
        };
        if !valid {
            bail!(
                "output_format conversion %{} is incompatible with the field type",
                self.conversion
            );
        }
        Ok(())
    }

    fn render(&self, value: Arguments<'_>) -> String {
        format!("{}{value}{}", self.prefix, self.suffix)
    }

    pub(super) fn integer(&self, decimal: impl Display, unsigned: u64) -> String {
        let width = self.width;
        match (self.conversion, self.zero_pad) {
            ('x', true) => self.render(format_args!("{unsigned:0width$x}")),
            ('x', false) => self.render(format_args!("{unsigned:width$x}")),
            ('X', true) => self.render(format_args!("{unsigned:0width$X}")),
            ('X', false) => self.render(format_args!("{unsigned:width$X}")),
            (_, true) => self.render(format_args!("{decimal:0width$}")),
            (_, false) => self.render(format_args!("{decimal:width$}")),
        }
    }

    pub(super) fn float(&self, value: f64) -> String {
        let width = self.width;
        let precision = self.precision.unwrap_or(6);
        if self.zero_pad {
            self.render(format_args!("{value:0width$.precision$}"))
        } else {
            self.render(format_args!("{value:width$.precision$}"))
        }
    }

    pub(super) fn text(&self, value: &str) -> String {
        let width = self.width;
        if let Some(precision) = self.precision {
            self.render(format_args!("{value:>width$.precision$}"))
        } else {
            self.render(format_args!("{value:>width$}"))
        }
    }
}

/// Unescape the literal up to the first conversion, then return the rest of the pattern.
fn read_literal(mut input: &str) -> (String, Option<&str>) {
    let mut literal = String::new();
    while let Some((part, remainder)) = input.split_once('%') {
        literal.push_str(part);
        let Some(remainder) = remainder.strip_prefix('%') else {
            return (literal, Some(remainder));
        };
        literal.push('%');
        input = remainder;
    }
    literal.push_str(input);
    (literal, None)
}

fn read_digits(input: &str) -> (&str, &str) {
    let end = input.bytes().take_while(u8::is_ascii_digit).count();
    input.split_at(end)
}

fn bounded_number(digits: &str, max: usize, name: &str) -> anyhow::Result<usize> {
    let number = digits
        .parse::<usize>()
        .with_context(|| format!("output_format {name} must be an integer from 0 to {max}"))?;
    if number > max {
        bail!("output_format {name} exceeds {max}");
    }
    Ok(number)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use tantivy::Document;

    use crate::doc_mapper::DocMapper;

    #[test]
    fn test_printf_output_format_round_trip() {
        let config = json!({
            "field_mappings": [
                {"name": "id", "type": "u64", "output_format": "V:%08x GG%%"},
                {"name": "signed", "type": "array<i64>", "output_format": "%05d"},
                {"name": "hex", "type": "i64", "output_format": "%X"},
                {"name": "fraction", "type": "array<f64>", "output_format": "%.2f"},
                {"name": "label", "type": "array<text>", "output_format": "%%[%4.2s]"},
                {"name": "number", "type": "u64", "output_format": "number"},
                {"name": "string", "type": "u64", "output_format": "string"},
                {"name": "unchanged", "type": "text"}
            ]
        });
        let mapper: DocMapper = serde_json::from_value(config.clone()).unwrap();
        let serialized = serde_json::to_value(&mapper).unwrap();
        let fields = serialized["field_mappings"].as_array().unwrap();
        for field in fields {
            let original = config["field_mappings"]
                .as_array()
                .unwrap()
                .iter()
                .find(|original| original["name"] == field["name"])
                .unwrap();
            assert_eq!(field.get("output_format"), original.get("output_format"));
        }
        let mapper: DocMapper = serde_json::from_value(serialized).unwrap();
        let input = json!({
            "id": 42, "signed": [-12, 3], "hex": -1, "fraction": [2.5, -1.625],
            "label": ["é水🐸", "z"], "number": 7, "string": 42, "unchanged": "Raw %"
        });
        let (_, document) = mapper
            .doc_from_json_obj(input.as_object().unwrap().clone(), 0)
            .unwrap();
        let named_doc = document.to_named_doc(&mapper.schema());
        assert_eq!(
            Value::Object(mapper.doc_to_json(named_doc.0).unwrap()),
            json!({
                "id": "V:0000002a GG%", "signed": ["-0012", "00003"],
                "hex": "FFFFFFFFFFFFFFFF", "fraction": ["2.50", "-1.62"],
                "label": ["%[  é水]", "%[   z]"], "number": 7, "string": "42", "unchanged": "Raw %"
            })
        );
    }

    #[test]
    fn test_printf_reject_invalid_output_format() {
        let too_long_pattern = format!("{}%d", "a".repeat(1024));
        for (field_type, format) in [
            ("u64", "literal %%"),
            ("u64", "%"),
            ("i64", "%d:%d"),
            ("u64", "%d %"),
            ("u64", "%*x"),
            ("u64", "%n"),
            ("i64", "%u"),
            ("u64", "%.3d"),
            ("u64", "%s"),
            ("f64", "%x"),
            ("text", "%5d"),
            ("text", "%04s"),
            ("text", "%.s"),
            ("array<text>", "%1025s"),
            ("array<f64>", "%.1025f"),
            ("u64", "%99999999999999999999999999999999999x"),
            ("i64", &too_long_pattern),
        ] {
            let error = serde_json::from_value::<DocMapper>(json!({
                "field_mappings": [
                    {"name": "formatted", "type": field_type, "output_format": format}
                ]
            }))
            .unwrap_err();
            assert!(
                error.to_string().contains("output_format"),
                "{field_type} {format}: {error}"
            );
        }
    }
}
