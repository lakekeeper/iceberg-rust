// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Reading Avro files whose header `apache-avro` rejects.
//!
//! The Avro specification allows one definition per full name. iceberg-rust
//! wrote manifests that define a `fixed` or `decimal` type once for every field
//! that uses it, while `apache-avro` 0.21 accepted that. `apache-avro` 0.22
//! rejects such a file's header. Rewriting each repeated definition as a
//! reference to the first one keeps those files readable, because a reference
//! decodes the same bytes as the definition it refers to.
//!
//! Java writes field names with non-ASCII letters as they are, and iceberg-rust
//! wrote any partition field name as it is, while `apache-avro` accepts only
//! `[A-Za-z_][A-Za-z0-9_]*`. Field names don't change how a record is encoded,
//! so renaming them in the header keeps those files readable.

use std::collections::HashMap;
use std::io::Cursor;

use apache_avro::Schema as AvroSchema;
use apache_avro::error::Details;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::{MapSchema, ResolvedSchema};
use apache_avro::types::Value as AvroValue;
use apache_avro::writer::datum::GenericDatumWriter;
use serde_json::{Map, Value as JsonValue};

use super::{ICEBERG_FIELD_NAME_PROP, is_valid_avro_name, sanitize_avro_name};
use crate::error::invalid_data;
use crate::{Error, Result};

const MAGIC: &[u8] = b"Obj\x01";
const SCHEMA_KEY: &str = "avro.schema";

/// Parses the `avro.schema` value of an Avro file header, repairing two kinds
/// of schema that `apache-avro` rejects.
///
/// A record field name that Avro does not allow comes back sanitized, with the
/// original name in `iceberg-field-name` unless the field already has one. A
/// repeated definition of a named type comes back as a reference to the first.
/// Neither repair changes the binary encoding, but decoded records carry the
/// sanitized field names.
///
/// # Errors
///
/// Returns an error of kind [`ErrorKind::DataInvalid`](crate::ErrorKind::DataInvalid)
/// if `json` is not JSON, or if `apache-avro` rejects the schema and no repair
/// makes it valid. For a rejected schema, the error's source is `apache-avro`'s
/// error for the schema as written. When the repaired schema is rejected too,
/// the error's `Display` also shows that error.
pub fn parse_writer_schema(json: &[u8]) -> Result<AvroSchema> {
    let error = match parse_resolved(serde_json::from_slice(json)?) {
        Ok(parsed) => return Ok(parsed),
        Err(error) => error,
    };
    if !is_repairable(&error) {
        return Err(error.into());
    }
    let mut schema = serde_json::from_slice(json)?;
    if repair_schema(&mut schema).is_none() {
        return Err(error.into());
    }
    parse_resolved(schema).map_err(|retry_error| {
        Error::from(error).with_context(
            "error after repairing the Avro schema",
            retry_error.to_string(),
        )
    })
}

/// Parses `schema` and resolves its names, as `apache-avro` does when it reads
/// a file's header. Resolving finds a repeated definition, which parsing
/// accepts. Returns the parsed schema.
fn parse_resolved(schema: JsonValue) -> apache_avro::AvroResult<AvroSchema> {
    let parsed = AvroSchema::parse(schema)?;
    ResolvedSchema::try_from(&parsed)?;
    Ok(parsed)
}

/// Whether `apache-avro` rejected a schema with `error` for one of the two
/// causes [`repair_schema`] repairs.
pub(crate) fn is_repairable(error: &apache_avro::Error) -> bool {
    matches!(
        error.details(),
        Details::FieldName(_) | Details::AmbiguousSchemaDefinition(_)
    )
}

/// What [`repair_schema`] changed in a schema.
pub(crate) struct SchemaRepairs {
    /// The field names that Avro does not allow, before they were sanitized.
    pub(crate) renamed: Vec<String>,
    /// The full name of each repeated definition that became a reference.
    pub(crate) repeated: Vec<String>,
}

/// Repairs a schema that `apache-avro` rejected for a reason
/// [`is_repairable`] accepts. Sanitizes each record field name that Avro does
/// not allow, with the original name in `iceberg-field-name` unless the field
/// has one, and replaces each repeated definition of a named type with a
/// reference to the first unless [`reference_repeated_definitions`] declines.
/// Returns `None` if nothing changed.
pub(crate) fn repair_schema(schema: &mut JsonValue) -> Option<SchemaRepairs> {
    // A schema with both problems fails on its field names first, as
    // `apache-avro` checks them before it resolves named types, so both
    // repairs run.
    let mut renamed = Vec::new();
    sanitize_record_field_names(schema, &mut renamed);
    let repeated = reference_repeated_definitions(schema).unwrap_or_default();
    (!renamed.is_empty() || !repeated.is_empty()).then_some(SchemaRepairs { renamed, repeated })
}

fn sanitize_record_field_names(schema: &mut JsonValue, renamed: &mut Vec<String>) {
    match schema {
        JsonValue::Array(schemas) => schemas
            .iter_mut()
            .for_each(|schema| sanitize_record_field_names(schema, renamed)),
        JsonValue::Object(object) => {
            if let Some(JsonValue::Array(fields)) = object.get_mut("fields") {
                for field in fields.iter_mut().filter_map(JsonValue::as_object_mut) {
                    let Some(name) = field.get("name").and_then(JsonValue::as_str) else {
                        continue;
                    };
                    if is_valid_avro_name(name) {
                        continue;
                    }
                    let name = name.to_string();
                    field.insert(
                        "name".to_string(),
                        JsonValue::String(sanitize_avro_name(&name)),
                    );
                    field
                        .entry(ICEBERG_FIELD_NAME_PROP)
                        .or_insert_with(|| JsonValue::String(name.clone()));
                    renamed.push(name);
                }
            }
            for key in ["type", "items", "values", "fields"] {
                if let Some(child) = object.get_mut(key) {
                    sanitize_record_field_names(child, renamed);
                }
            }
        }
        _ => {}
    }
}

/// Rewrites the schema in the header of an Avro object container file with
/// `rewrite`, leaving the data blocks as they are. Returns `None` if `rewrite`
/// does.
pub(crate) fn rewrite_schema<T>(
    bs: &[u8],
    rewrite: impl FnOnce(&mut JsonValue) -> Option<T>,
) -> Result<Option<(Vec<u8>, T)>> {
    let body = bs
        .strip_prefix(MAGIC)
        .ok_or_else(|| invalid_data!("Not an Avro object container file"))?;
    // The header's metadata is an Avro `map<bytes>`, followed by the sync marker.
    let metadata_schema = AvroSchema::Map(MapSchema {
        types: Box::new(AvroSchema::Bytes),
        attributes: Default::default(),
    });
    let mut cursor = Cursor::new(body);
    let AvroValue::Map(mut metadata) = GenericDatumReader::builder(&metadata_schema)
        .build()?
        .read_value(&mut cursor)?
    else {
        return Err(invalid_data!("Avro file metadata is not a map"));
    };
    let rest = usize::try_from(cursor.position())
        .ok()
        .and_then(|position| body.get(position..))
        .ok_or_else(|| invalid_data!("Avro file metadata extends past the end of the file"))?;

    let Some(AvroValue::Bytes(schema)) = metadata.get(SCHEMA_KEY) else {
        return Err(invalid_data!("Avro file metadata has no {SCHEMA_KEY}"));
    };
    let mut schema: JsonValue = serde_json::from_slice(schema)?;
    let Some(rewritten) = rewrite(&mut schema) else {
        return Ok(None);
    };
    metadata.insert(
        SCHEMA_KEY.to_string(),
        AvroValue::Bytes(serde_json::to_vec(&schema)?),
    );
    let metadata = GenericDatumWriter::builder(&metadata_schema)
        .build()?
        .write_value_to_vec(AvroValue::Map(metadata))?;

    Ok(Some(([MAGIC, &metadata, rest].concat(), rewritten)))
}

/// Rewrites the header of an Avro object container file so that each reference
/// to a named type repeats its definition, as iceberg-rust wrote manifests with
/// `apache-avro` 0.21.
#[cfg(test)]
pub(crate) fn define_named_types_repeatedly(bs: &[u8]) -> Vec<u8> {
    fn inline_references(schema: &mut JsonValue, defined: &mut HashMap<String, JsonValue>) {
        match schema {
            JsonValue::String(name) => {
                if let Some(definition) = defined.get(name.as_str()) {
                    *schema = definition.clone();
                }
            }
            JsonValue::Array(schemas) => schemas
                .iter_mut()
                .for_each(|schema| inline_references(schema, defined)),
            JsonValue::Object(object) => {
                if let (Some(JsonValue::String(name)), Some("record" | "enum" | "fixed")) = (
                    object.get("name"),
                    object.get("type").and_then(JsonValue::as_str),
                ) {
                    defined.insert(name.clone(), JsonValue::Object(object.clone()));
                }
                for key in ["type", "items", "values", "fields"] {
                    if let Some(child) = object.get_mut(key) {
                        inline_references(child, defined);
                    }
                }
            }
            _ => {}
        }
    }

    rewrite_schema(bs, |schema| {
        inline_references(schema, &mut HashMap::new());
        Some(())
    })
    .unwrap()
    .unwrap()
    .0
}

/// Replaces each repeated definition of a named type in `schema` with its full
/// name. Returns the replaced names. Returns `None` and leaves `schema` as it
/// is if a repeated definition differs from the first one or if a named type
/// has no [`full_name`].
fn reference_repeated_definitions(schema: &mut JsonValue) -> Option<Vec<String>> {
    let mut referenced = schema.clone();
    let mut defined = HashMap::new();
    let mut repeated = Vec::new();
    if !reference_repeated(&mut referenced, None, &mut defined, &mut repeated) {
        return None;
    }
    *schema = referenced;
    Some(repeated)
}

/// Walks `schema` in the order Avro resolves names, recording each named type's
/// definition without its name. Returns `false` on a repeated name whose
/// definition differs from the first one, and on a named type without a
/// [`full_name`].
fn reference_repeated(
    schema: &mut JsonValue,
    namespace: Option<&str>,
    defined: &mut HashMap<String, Map<String, JsonValue>>,
    repeated: &mut Vec<String>,
) -> bool {
    let object = match schema {
        JsonValue::Array(variants) => {
            return variants
                .iter_mut()
                .all(|variant| reference_repeated(variant, namespace, defined, repeated));
        }
        JsonValue::Object(object) => object,
        _ => return true,
    };
    let type_name = match object.get_mut("type") {
        Some(JsonValue::String(type_name)) => type_name.as_str(),
        Some(nested) => return reference_repeated(nested, namespace, defined, repeated),
        None => return true,
    };
    match type_name {
        "record" | "error" | "enum" | "fixed" => {}
        "array" => {
            return object
                .get_mut("items")
                .is_none_or(|items| reference_repeated(items, namespace, defined, repeated));
        }
        "map" => {
            return object
                .get_mut("values")
                .is_none_or(|values| reference_repeated(values, namespace, defined, repeated));
        }
        _ => return true,
    }

    let Some(full_name) = full_name(object, namespace) else {
        // A reference to this type could name another type, or it has no name.
        return false;
    };
    let mut definition = object.clone();
    definition.remove("name");
    definition.remove("namespace");
    if let Some(first) = defined.get(&full_name) {
        if *first != definition {
            return false;
        }
        *schema = JsonValue::String(full_name.clone());
        repeated.push(full_name);
        return true;
    }
    defined.insert(full_name.clone(), definition);

    let record_namespace = full_name.rsplit_once('.').map(|(namespace, _)| namespace);
    match object.get_mut("fields") {
        Some(JsonValue::Array(fields)) => fields.iter_mut().all(|field| {
            field.get_mut("type").is_none_or(|field_type| {
                reference_repeated(field_type, record_namespace, defined, repeated)
            })
        }),
        _ => true,
    }
}

/// The full name of a named type, as `apache-avro` resolves it: a name
/// containing a dot is already full, and otherwise the type's own `namespace`
/// or the enclosing namespace qualifies it. A `namespace` that is not a string
/// counts as missing.
///
/// Returns `None` where a reference to the full name could name another type,
/// and for a type without a name. The first case covers names in
/// [`TYPE_KEYWORDS`], and a name with a leading dot or a name without a dot in
/// an empty `namespace`: `apache-avro` gives such a type no namespace when it
/// parses the schema, but the enclosing one when it resolves names and decodes
/// records.
fn full_name(object: &Map<String, JsonValue>, enclosing_namespace: Option<&str>) -> Option<String> {
    let name = object.get("name")?.as_str()?;
    let namespace = object.get("namespace").and_then(JsonValue::as_str);
    let full_name = if name.contains('.') {
        name.to_string()
    } else {
        match namespace.or(enclosing_namespace) {
            Some("") => return None,
            Some(namespace) => format!("{namespace}.{name}"),
            None => name.to_string(),
        }
    };
    let declined = name.starts_with('.') || TYPE_KEYWORDS.contains(&full_name.as_str());
    (!declined).then_some(full_name)
}

/// Names a repair must not write as a reference. `apache-avro` reads a
/// reference named after a primitive type as that type. A reference named
/// after a complex type, written where a definition was the `type` of an
/// object, can turn that object into a type of that kind:
/// `{"type": {"type": "fixed", "name": "fixed", "size": 4}, "name": "n", "size": 2}`
/// would become `{"type": "fixed", "name": "n", "size": 2}`, a fixed type of
/// size 2.
const TYPE_KEYWORDS: [&str; 13] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string", "record", "enum",
    "array", "map", "fixed",
];

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn decimal_10_2() -> JsonValue {
        json!({"type": "fixed", "name": "decimal_10_2", "size": 5,
               "logicalType": "decimal", "precision": 10, "scale": 2})
    }

    #[test]
    fn test_reference_repeated_definitions() {
        let mut schema = json!({"type": "record", "name": "r102", "fields": [
            {"name": "a", "type": ["null", decimal_10_2()]},
            {"name": "b", "type": ["null", decimal_10_2()]},
            {"name": "c", "type": {"type": "array", "items": decimal_10_2()}},
        ]});

        let repeated = reference_repeated_definitions(&mut schema);

        assert_eq!(
            repeated,
            Some(vec!["decimal_10_2".to_string(), "decimal_10_2".to_string()])
        );
        assert_eq!(
            schema,
            json!({"type": "record", "name": "r102", "fields": [
                {"name": "a", "type": ["null", decimal_10_2()]},
                {"name": "b", "type": ["null", "decimal_10_2"]},
                {"name": "c", "type": {"type": "array", "items": "decimal_10_2"}},
            ]})
        );
    }

    #[test]
    fn test_reference_repeated_definitions_leaves_unique_names() {
        let original = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": decimal_10_2()},
            {"name": "b", "type": "decimal_10_2"},
            {"name": "c", "type": {"type": "fixed", "name": "fixed_4", "size": 4}},
        ]});
        let mut schema = original.clone();

        assert_eq!(reference_repeated_definitions(&mut schema), Some(vec![]));
        assert_eq!(schema, original);
    }

    #[test]
    fn test_reference_repeated_definitions_uses_full_names() {
        // The same short name in two namespaces names two different types.
        let mut schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": {"type": "fixed", "name": "f", "namespace": "x", "size": 4}},
            {"name": "b", "type": {"type": "fixed", "name": "f", "namespace": "y", "size": 8}},
            {"name": "c", "type": {"type": "fixed", "name": "x.f", "size": 4}},
            {"name": "d", "type": {"type": "record", "name": "n", "namespace": "x", "fields": [
                {"name": "e", "type": {"type": "fixed", "name": "f", "size": 4}},
            ]}},
        ]});

        let repeated = reference_repeated_definitions(&mut schema);

        assert_eq!(repeated, Some(vec!["x.f".to_string(), "x.f".to_string()]));
        assert_eq!(schema["fields"][2]["type"], json!("x.f"));
        assert_eq!(
            schema["fields"][3]["type"]["fields"][0]["type"],
            json!("x.f")
        );
    }

    #[test]
    fn test_reference_repeated_definitions_rejects_different_definitions() {
        // `b` becomes a reference before `c` makes the repair decline.
        let original = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": {"type": "fixed", "name": "f", "size": 4}},
            {"name": "b", "type": {"type": "fixed", "name": "f", "size": 4}},
            {"name": "c", "type": {"type": "fixed", "name": "f", "size": 8}},
        ]});
        let mut schema = original.clone();

        assert_eq!(reference_repeated_definitions(&mut schema), None);
        assert_eq!(schema, original);
    }

    #[test]
    fn test_parse_writer_schema_repairs_both_problems() {
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "größe", "type": ["null", decimal_10_2()]},
            {"name": "b", "type": ["null", decimal_10_2()]},
        ]});

        let parsed = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap();

        let expected = AvroSchema::parse(json!({"type": "record", "name": "r", "fields": [
            {"name": "gr_xF6_xDFe", "type": ["null", decimal_10_2()], "iceberg-field-name": "größe"},
            {"name": "b", "type": ["null", "decimal_10_2"]},
        ]}))
        .unwrap();
        assert_eq!(
            serde_json::to_value(parsed).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
    }

    #[test]
    fn test_parse_writer_schema_repairs_field_names_when_a_named_type_has_no_full_name() {
        // `full_name` returns `None` for these types, so no repeated definition
        // in the schema becomes a reference. The field names are still sanitized.
        for named_type in [
            json!({"type": "fixed", "name": "f", "namespace": "", "size": 4}),
            json!({"type": "fixed", "name": ".f", "size": 4}),
            json!({"type": "fixed", "name": "int", "size": 4}),
        ] {
            let schema = json!({"type": "record", "name": "r", "fields": [
                {"name": "größe", "type": "int"},
                {"name": "b", "type": named_type},
            ]});

            let parsed = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap();

            let expected = AvroSchema::parse(json!({"type": "record", "name": "r", "fields": [
                {"name": "gr_xF6_xDFe", "type": "int", "iceberg-field-name": "größe"},
                {"name": "b", "type": named_type},
            ]}))
            .unwrap();
            assert_eq!(
                serde_json::to_value(parsed).unwrap(),
                serde_json::to_value(expected).unwrap(),
                "{named_type}"
            );
        }
    }

    #[test]
    fn test_parse_writer_schema_rejects_different_definitions() {
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": {"type": "fixed", "name": "f", "size": 4}},
            {"name": "b", "type": {"type": "fixed", "name": "f", "size": 8}},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Failure in conversion with avro, source: \
             Two named schema defined for same fullname: f."
        );
    }

    #[test]
    fn test_parse_writer_schema_reports_error_after_repair() {
        // Sanitizing `größe` gives the name of the second field.
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "größe", "type": "int"},
            {"name": "gr_xF6_xDFe", "type": "int"},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid, context: { error after repairing the Avro schema: \
             Duplicate field name gr_xF6_xDFe } => Failure in conversion with avro, \
             source: Invalid field name größe"
        );
    }

    #[test]
    fn test_parse_writer_schema_reports_different_definitions_after_field_name_repair() {
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "größe", "type": "int"},
            {"name": "a", "type": {"type": "fixed", "name": "f", "size": 4}},
            {"name": "b", "type": {"type": "fixed", "name": "f", "size": 8}},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid, context: { error after repairing the Avro schema: \
             Two named schema defined for same fullname: f. } => Failure in conversion \
             with avro, source: Invalid field name größe"
        );
    }

    #[test]
    fn test_parse_writer_schema_rejects_namespaces_apache_avro_resolves_differently() {
        // `apache-avro` resolves `q`'s type as `ns.f`, so `ns.f` is defined twice
        // with different sizes. `q` must not become a reference to `a`'s type.
        for (a_type, q_type) in [
            (
                json!({"type": "fixed", "name": "f", "size": 4}),
                json!({"type": "fixed", "name": "f", "namespace": null, "size": 4}),
            ),
            (
                json!({"type": "fixed", "name": "f", "size": 4}),
                json!({"type": "fixed", "name": "f", "namespace": "", "size": 4}),
            ),
            (
                json!({"type": "fixed", "name": ".f", "size": 4}),
                json!({"type": "fixed", "name": ".f", "size": 4}),
            ),
        ] {
            let schema = json!({"type": "record", "name": "r", "fields": [
                {"name": "a", "type": a_type},
                {"name": "s", "type": {"type": "record", "name": "s", "namespace": "ns", "fields": [
                    {"name": "p", "type": {"type": "fixed", "name": "f", "size": 2}},
                    {"name": "q", "type": q_type},
                ]}},
            ]});

            assert_eq!(
                reference_repeated_definitions(&mut schema.clone()),
                None,
                "{q_type}"
            );
            let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

            assert_eq!(
                error.to_string(),
                "DataInvalid => Failure in conversion with avro, source: \
                 Two named schema defined for same fullname: ns.f.",
                "{q_type}"
            );
        }
    }

    #[test]
    fn test_parse_writer_schema_rejects_repeated_primitive_names() {
        // A reference to `int` would decode `b` as an `int`.
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": {"type": "fixed", "name": "int", "size": 4}},
            {"name": "b", "type": {"type": "fixed", "name": "int", "size": 4}},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Failure in conversion with avro, source: \
             Two named schema defined for same fullname: int."
        );
    }

    #[test]
    fn test_parse_writer_schema_rejects_repeated_complex_type_names() {
        // A reference to `fixed` would make `b`'s type a new fixed type `other`
        // of size 2.
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": {"type": "fixed", "name": "fixed", "size": 4}},
            {"name": "b", "type": {"type": {"type": "fixed", "name": "fixed", "size": 4},
                                   "name": "other", "size": 2}},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Failure in conversion with avro, source: \
             Two named schema defined for same fullname: fixed."
        );
    }

    #[test]
    fn test_parse_writer_schema_parses_valid_schema_as_written() {
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": ["null", decimal_10_2()]},
            {"name": "b", "type": ["null", "decimal_10_2"]},
        ]});

        let parsed = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap();

        assert_eq!(
            serde_json::to_value(parsed).unwrap(),
            serde_json::to_value(AvroSchema::parse(schema).unwrap()).unwrap()
        );
    }

    #[test]
    fn test_parse_writer_schema_returns_other_errors_unchanged() {
        // `größe` would be repaired, but `apache-avro` fails on `a` first.
        let schema = json!({"type": "record", "name": "r", "fields": [
            {"name": "a", "type": "unknown_type"},
            {"name": "größe", "type": "int"},
        ]});

        let error = parse_writer_schema(&serde_json::to_vec(&schema).unwrap()).unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Failure in conversion with avro, source: \
             Unknown primitive type: unknown_type"
        );
    }

    #[test]
    fn test_parse_writer_schema_rejects_input_that_is_not_json() {
        let error = parse_writer_schema(b"{not json").unwrap_err();

        assert_eq!(
            error.to_string(),
            "DataInvalid => Failed to parse json string, source: \
             key must be a string at line 1 column 2"
        );
    }
}
