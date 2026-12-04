//! The value of a Blob cell in a write's rows.
//!
//! A write holds a Blob cell as Lance's minimal logical value, `data` or
//! `uri`, plus `stored_range`. `stored_range` is valid exactly when the cell
//! is a stored external reference the write carries without assigning it: the
//! write read its descriptor, never its object, and the cell keeps that
//! descriptor, the URI and the byte range it names (offset 0 and no length for
//! the whole object). Such a cell is not the write's input, so the external
//! Blob policy is not consulted for it, nothing probes or reads its object,
//! and the keyed writer stores the same descriptor back. A `uri` without
//! `stored_range` is a URI the write supplies: the policy admits it and the
//! keyed writer ingests its bytes.
//!
//! The mark is a child of the cell, so it survives every filter, take, concat,
//! interleave and dedupe the rows go through, and a pending scan reads it like
//! any other value. Only [`lance_blob_input`] turns these values into Lance
//! writer input; an unconverted batch has a Blob shape Lance refuses, so a
//! carried cell cannot reach Lance looking like a supplied URI.

use std::sync::{Arc, LazyLock};

use arrow_array::builder::{LargeBinaryBuilder, NullBufferBuilder, StringBuilder, UInt64Builder};
use arrow_array::{
    Array, ArrayRef, LargeBinaryArray, RecordBatch, StringArray, StructArray, UInt64Array,
};

use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use lance_core::datatypes::{BLOB_V2_LOGICAL_FIELDS, BLOB_V2_LOGICAL_MINIMAL_FIELDS};

use crate::error::{OmniError, Result};

/// The child of a Blob value that marks a carried stored external reference.
pub(crate) const STORED_RANGE: &str = "stored_range";

static STORED_RANGE_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    Fields::from(vec![
        Field::new("offset", DataType::UInt64, false),
        Field::new("length", DataType::UInt64, true),
    ])
});

static BLOB_VALUE_FIELDS: LazyLock<Fields> = LazyLock::new(|| {
    let mut fields = BLOB_V2_LOGICAL_MINIMAL_FIELDS
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    fields.push(Arc::new(Field::new(
        STORED_RANGE,
        DataType::Struct(STORED_RANGE_FIELDS.clone()),
        true,
    )));
    Fields::from(fields)
});

/// The type of a Blob column in a write's rows.
pub(crate) fn blob_value_type() -> DataType {
    DataType::Struct(BLOB_VALUE_FIELDS.clone())
}

/// Whether `field` is a Blob column (Lance's Blob extension metadata).
pub(crate) fn is_blob_field(field: &Field) -> bool {
    lance::datatypes::Field::try_from(field).is_ok_and(|field| field.is_blob())
}

/// `schema` with every Blob column typed as a write's Blob value.
pub(crate) fn blob_value_schema(schema: &Schema) -> SchemaRef {
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if is_blob_field(field) {
                Arc::new(Field::clone(field).with_data_type(blob_value_type()))
            } else {
                field.clone()
            }
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// `batch` with every Blob column a write's Blob value: a minimal logical
/// column gains an all-null `stored_range`, so none of its cells is carried.
pub(crate) fn blob_value_batch(batch: RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|field| is_blob_field(field)) {
        return Ok(batch);
    }
    let columns = schema
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            if is_blob_field(field) {
                blob_value_column(column, field.name())
            } else {
                Ok(column.clone())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(blob_value_schema(&schema), columns).map_err(OmniError::arrow_internal)
}

/// One Blob column as a write's Blob value; see [`blob_value_batch`].
pub(crate) fn blob_value_column(column: &ArrayRef, field_name: &str) -> Result<ArrayRef> {
    let values = column
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            OmniError::manifest(format!("logical Blob input '{field_name}' is not a struct"))
        })?;
    let parsed = BlobValues::try_new(values, field_name)?;
    if parsed.stored.is_some() {
        return Ok(column.clone());
    }
    let stored = StructArray::new_null(STORED_RANGE_FIELDS.clone(), values.len());
    Ok(Arc::new(StructArray::new(
        BLOB_VALUE_FIELDS.clone(),
        vec![
            Arc::new(parsed.data.clone()),
            Arc::new(parsed.uris.clone()),
            Arc::new(stored),
        ],
        values.nulls().cloned(),
    )))
}

/// One cell of a write's Blob column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlobValue<'a> {
    Null,
    /// Bytes the write stores as a managed value.
    Data(&'a [u8]),
    /// A URI the write supplies.
    Uri(&'a str),
    /// A stored external reference the write carries unread.
    Stored {
        uri: &'a str,
        offset: u64,
        length: Option<u64>,
    },
}

/// A validated view over one Blob column of a write: Lance's minimal logical
/// shape, or a write's Blob value with `stored_range`.
pub(crate) struct BlobValues<'a> {
    values: &'a StructArray,
    pub(crate) data: &'a LargeBinaryArray,
    pub(crate) uris: &'a StringArray,
    stored: Option<StoredRanges<'a>>,
}

struct StoredRanges<'a> {
    ranges: &'a StructArray,
    offsets: &'a UInt64Array,
    lengths: &'a UInt64Array,
}

impl<'a> BlobValues<'a> {
    pub(crate) fn try_new(values: &'a StructArray, field_name: &str) -> Result<Self> {
        let fields = values.fields();
        let minimal = fields.len() >= 2
            && fields[..2]
                .iter()
                .zip(BLOB_V2_LOGICAL_MINIMAL_FIELDS.iter())
                .all(|(actual, expected)| actual == expected);
        let carried = fields.len() == 3 && fields[2].as_ref() == BLOB_VALUE_FIELDS[2].as_ref();
        if !minimal || !(fields.len() == 2 || carried) {
            return Err(OmniError::manifest(format!(
                "logical Blob input '{field_name}' must have exact nullable children data:LargeBinary and uri:Utf8; prepared storage descriptors are not accepted"
            )));
        }
        let data = values
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "logical Blob input '{field_name}' has a non-LargeBinary data child"
                ))
            })?;
        let uris = values
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "logical Blob input '{field_name}' has a non-Utf8 uri child"
                ))
            })?;
        let stored = if carried {
            let ranges = values
                .column(2)
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "Blob value '{field_name}' has a non-struct {STORED_RANGE} child"
                    ))
                })?;
            let child = |index: usize| {
                ranges
                    .column(index)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "Blob value '{field_name}' has a non-UInt64 {STORED_RANGE} child"
                        ))
                    })
            };
            Some(StoredRanges {
                ranges,
                offsets: child(0)?,
                lengths: child(1)?,
            })
        } else {
            None
        };
        Ok(Self {
            values,
            data,
            uris,
            stored,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    /// Cell `row`, refusing a value with neither or both of `data` and `uri`
    /// and a carried cell that is not a whole or positive-length reference.
    pub(crate) fn value(&self, row: usize, field_name: &str) -> Result<BlobValue<'a>> {
        if self.values.is_null(row) {
            return Ok(BlobValue::Null);
        }
        let has_data = self.data.is_valid(row);
        let has_uri = self.uris.is_valid(row) && !self.uris.value(row).is_empty();
        let stored = self
            .stored
            .as_ref()
            .filter(|stored| stored.ranges.is_valid(row));
        match (has_data, has_uri, stored) {
            (true, false, None) => Ok(BlobValue::Data(self.data.value(row))),
            (false, true, None) => Ok(BlobValue::Uri(self.uris.value(row))),
            (false, true, Some(stored)) => {
                let offset = stored.offsets.value(row);
                let length = stored
                    .lengths
                    .is_valid(row)
                    .then(|| stored.lengths.value(row));
                if length == Some(0) || (length.is_none() && offset != 0) {
                    return Err(OmniError::blob_integrity(format!(
                        "carried Blob '{field_name}' row {row} has range offset {offset}, length {length:?}"
                    )));
                }
                Ok(BlobValue::Stored {
                    uri: self.uris.value(row),
                    offset,
                    length,
                })
            }
            (true, true, _) => Err(OmniError::manifest(format!(
                "Blob '{field_name}' row {row} cannot contain both inline data and a URI"
            ))),
            (true, false, Some(_)) | (false, false, Some(_)) => Err(OmniError::manifest_internal(
                format!("Blob '{field_name}' row {row} is marked carried without a URI"),
            )),
            (false, false, None) => Err(OmniError::manifest(format!(
                "non-null Blob '{field_name}' row {row} contains neither data nor a URI"
            ))),
        }
    }
}

/// Builds one Blob column of a write.
pub(crate) struct BlobValueBuilder {
    data: LargeBinaryBuilder,
    uris: StringBuilder,
    offsets: UInt64Builder,
    lengths: UInt64Builder,
    stored: NullBufferBuilder,
    validity: NullBufferBuilder,
}

impl BlobValueBuilder {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            data: LargeBinaryBuilder::with_capacity(capacity, 0),
            uris: StringBuilder::with_capacity(capacity, 0),
            offsets: UInt64Builder::with_capacity(capacity),
            lengths: UInt64Builder::with_capacity(capacity),
            stored: NullBufferBuilder::new(capacity),
            validity: NullBufferBuilder::new(capacity),
        }
    }

    pub(crate) fn push(&mut self, value: BlobValue<'_>) {
        match value {
            BlobValue::Null => {
                self.data.append_null();
                self.uris.append_null();
                self.validity.append_null();
            }
            BlobValue::Data(bytes) => {
                self.data.append_value(bytes);
                self.uris.append_null();
                self.validity.append_non_null();
            }
            BlobValue::Uri(uri) => {
                self.data.append_null();
                self.uris.append_value(uri);
                self.validity.append_non_null();
            }
            BlobValue::Stored {
                uri,
                offset,
                length,
            } => {
                self.data.append_null();
                self.uris.append_value(uri);
                self.offsets.append_value(offset);
                self.lengths.append_option(length);
                self.stored.append_non_null();
                self.validity.append_non_null();
                return;
            }
        }
        self.offsets.append_value(0);
        self.lengths.append_null();
        self.stored.append_null();
    }

    pub(crate) fn finish(mut self) -> ArrayRef {
        let ranges = StructArray::new(
            STORED_RANGE_FIELDS.clone(),
            vec![
                Arc::new(self.offsets.finish()),
                Arc::new(self.lengths.finish()),
            ],
            self.stored.finish(),
        );
        Arc::new(StructArray::new(
            BLOB_VALUE_FIELDS.clone(),
            vec![
                Arc::new(self.data.finish()),
                Arc::new(self.uris.finish()),
                Arc::new(ranges),
            ],
            self.validity.finish(),
        ))
    }
}

/// The Lance writer a batch is converted for: what it can store differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LanceBlobWriter<'a> {
    /// Lance's merge-insert, the keyed upsert and update writer. It stores a
    /// carried whole-object reference, but it cannot store a range in a
    /// graph's Blob column (it would store the whole object), so a carried
    /// ranged reference is refused, naming the entity by `id_column`.
    MergeInsert {
        table_key: &'a str,
        id_column: &'a str,
    },
    /// Lance's append: the proven insert and the branch-merge staging table.
    /// It stores a carried reference with its range.
    Append,
    /// Lance's overwrite, which also stores a reference the write supplies,
    /// after the preflight canonicalized it.
    Overwrite,
}

/// `batch` as Lance writer input for `writer`: every Blob column in Lance's
/// logical shape, a carried cell as its stored URI with its stored range. The
/// minimal shape cannot express a range, so a column holding a carried range
/// uses Lance's full logical shape (`data`, `uri`, `position`, `size`), which
/// an append into a table created with the minimal shape stores as it is. A
/// URI the write supplies reaches only the overwrite writer: the keyed writers
/// ingest every supplied URI first, so one here is an engine defect.
pub(crate) fn lance_blob_input(
    batch: RecordBatch,
    writer: LanceBlobWriter<'_>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    if !schema.fields().iter().any(|field| is_blob_field(field)) {
        return Ok(batch);
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if !is_blob_field(field) {
            fields.push(field.clone());
            columns.push(column.clone());
            continue;
        }
        let values = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "logical Blob input '{}' is not a struct",
                    field.name()
                ))
            })?;
        let parsed = BlobValues::try_new(values, field.name())?;
        let mut ranged = false;
        for row in 0..parsed.len() {
            match parsed.value(row, field.name())? {
                BlobValue::Uri(uri) if writer != LanceBlobWriter::Overwrite => {
                    return Err(OmniError::manifest_internal(format!(
                        "Blob '{}' row {row} reached the {writer:?} writer with the supplied URI '{uri}' not ingested",
                        field.name()
                    )));
                }
                BlobValue::Stored {
                    offset,
                    length: Some(length),
                    ..
                } => {
                    if let LanceBlobWriter::MergeInsert {
                        table_key,
                        id_column,
                    } = writer
                    {
                        let id = batch
                            .column_by_name(id_column)
                            .and_then(|ids| ids.as_any().downcast_ref::<StringArray>())
                            .filter(|ids| ids.is_valid(row))
                            .map(|ids| ids.value(row).to_string())
                            .unwrap_or_default();
                        return Err(OmniError::manifest(format!(
                            "cannot rewrite {} id '{id}': its property '{}' stores a ranged external Blob reference (offset {offset}, length {length}), which this write would carry by rewriting the row, and Lance's merge-insert would store the whole object instead; assign '{}' in the same write (a new value or null) to replace it, or change only properties other than Blobs in a mutation that writes nothing else to the type",
                            crate::error::graph_type_subject(table_key),
                            field.name(),
                            field.name()
                        )));
                    }
                    ranged = true;
                }
                _ => {}
            }
        }
        let uris = Arc::new(parsed.uris.clone()) as ArrayRef;
        let data = Arc::new(parsed.data.clone()) as ArrayRef;
        let (children, child_columns) = if ranged {
            let stored = parsed.stored.as_ref().expect("a ranged cell is carried");
            let mut positions = UInt64Builder::with_capacity(parsed.len());
            let mut sizes = UInt64Builder::with_capacity(parsed.len());
            for row in 0..parsed.len() {
                if parsed.values.is_valid(row)
                    && stored.ranges.is_valid(row)
                    && stored.lengths.is_valid(row)
                {
                    positions.append_value(stored.offsets.value(row));
                    sizes.append_value(stored.lengths.value(row));
                } else {
                    positions.append_null();
                    sizes.append_null();
                }
            }
            (
                BLOB_V2_LOGICAL_FIELDS.clone(),
                vec![
                    data,
                    uris,
                    Arc::new(positions.finish()) as ArrayRef,
                    Arc::new(sizes.finish()) as ArrayRef,
                ],
            )
        } else {
            (BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone(), vec![data, uris])
        };
        fields.push(Arc::new(
            Field::clone(field).with_data_type(DataType::Struct(children.clone())),
        ));
        columns.push(Arc::new(StructArray::new(
            children,
            child_columns,
            values.nulls().cloned(),
        )) as ArrayRef);
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )
    .map_err(OmniError::arrow_internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            lance::blob::blob_field("content", true),
        ])
    }

    #[test]
    fn a_carried_cell_keeps_its_mark_and_becomes_its_stored_reference() {
        let mut builder = BlobValueBuilder::new(5);
        builder.push(BlobValue::Null);
        builder.push(BlobValue::Data(b"bytes"));
        builder.push(BlobValue::Stored {
            uri: "s3://bucket/whole",
            offset: 0,
            length: None,
        });
        builder.push(BlobValue::Stored {
            uri: "s3://bucket/ranged",
            offset: 4,
            length: Some(8),
        });
        builder.push(BlobValue::Uri("s3://bucket/supplied"));
        let schema = blob_value_schema(&blob_schema());
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                builder.finish(),
            ],
        )
        .unwrap();
        // A carried cell survives a take, as every row operation of a write.
        let batch = arrow_select::take::take_record_batch(
            &batch,
            &arrow_array::UInt32Array::from(vec![4, 3, 2, 1, 0]),
        )
        .unwrap();
        let column = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let values = BlobValues::try_new(column, "content").unwrap();
        assert_eq!(
            (0..5)
                .map(|row| values.value(row, "content").unwrap())
                .collect::<Vec<_>>(),
            vec![
                BlobValue::Uri("s3://bucket/supplied"),
                BlobValue::Stored {
                    uri: "s3://bucket/ranged",
                    offset: 4,
                    length: Some(8)
                },
                BlobValue::Stored {
                    uri: "s3://bucket/whole",
                    offset: 0,
                    length: None
                },
                BlobValue::Data(b"bytes"),
                BlobValue::Null,
            ]
        );

        let refused = lance_blob_input(batch.clone(), LanceBlobWriter::Append).unwrap_err();
        assert!(refused.to_string().contains("not ingested"), "{refused}");
        let lance = lance_blob_input(batch.slice(1, 4), LanceBlobWriter::Append).unwrap();
        let column = lance
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(column.fields(), &*BLOB_V2_LOGICAL_FIELDS);
        let positions = column
            .column(2)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let sizes = column
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(
            (0..4)
                .map(|row| (
                    column.is_valid(row),
                    positions.is_valid(row).then(|| positions.value(row)),
                    sizes.is_valid(row).then(|| sizes.value(row)),
                ))
                .collect::<Vec<_>>(),
            vec![
                (true, Some(4), Some(8)),
                (true, None, None),
                (true, None, None),
                (false, None, None),
            ]
        );
        let whole = lance_blob_input(batch.slice(2, 3), LanceBlobWriter::Append).unwrap();
        let column = whole
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(column.fields(), &*BLOB_V2_LOGICAL_MINIMAL_FIELDS);
        assert_eq!(
            column
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "s3://bucket/whole"
        );
    }

    #[test]
    fn a_minimal_column_gains_an_empty_mark_and_keeps_its_supplied_uris() {
        let mut minimal = lance::blob::BlobArrayBuilder::new(2);
        minimal.push_uri("s3://bucket/supplied").unwrap();
        minimal.push_bytes(b"x").unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(blob_schema()),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                minimal.finish().unwrap(),
            ],
        )
        .unwrap();
        let widened = blob_value_batch(batch).unwrap();
        assert_eq!(widened.schema().field(1).data_type(), &blob_value_type());
        let column = widened
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let values = BlobValues::try_new(column, "content").unwrap();
        assert_eq!(
            values.value(0, "content").unwrap(),
            BlobValue::Uri("s3://bucket/supplied")
        );
        let kept = lance_blob_input(widened, LanceBlobWriter::Overwrite).unwrap();
        assert_eq!(
            kept.column(1).data_type(),
            &DataType::Struct(BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone())
        );
    }

    #[test]
    fn merge_insert_input_refuses_a_carried_range_and_keeps_a_whole_reference() {
        let writer = LanceBlobWriter::MergeInsert {
            table_key: "node:Document",
            id_column: "id",
        };
        let batch = |value: BlobValue<'_>| {
            let mut builder = BlobValueBuilder::new(1);
            builder.push(value);
            RecordBatch::try_new(
                blob_value_schema(&blob_schema()),
                vec![Arc::new(StringArray::from(vec!["doc"])), builder.finish()],
            )
            .unwrap()
        };
        let refused = lance_blob_input(
            batch(BlobValue::Stored {
                uri: "s3://bucket/object",
                offset: 4,
                length: Some(8),
            }),
            writer,
        )
        .unwrap_err()
        .to_string();
        assert!(
            refused.contains("node type 'Document' id 'doc'")
                && refused.contains("ranged external Blob reference (offset 4, length 8)")
                && refused.contains("assign 'content'"),
            "{refused}"
        );
        let whole = lance_blob_input(
            batch(BlobValue::Stored {
                uri: "s3://bucket/object",
                offset: 0,
                length: None,
            }),
            writer,
        )
        .unwrap();
        assert_eq!(
            whole.column(1).data_type(),
            &DataType::Struct(BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone())
        );
        let supplied = lance_blob_input(batch(BlobValue::Uri("s3://bucket/new")), writer)
            .unwrap_err()
            .to_string();
        assert!(supplied.contains("not ingested"), "{supplied}");
    }
}
