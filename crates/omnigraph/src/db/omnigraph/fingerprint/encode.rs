//! Canonical row encoding. Both scans pass through this exact encoder.
use super::super::export::{BlobCell, BlobRowReader, RangedExternalBlobs, named_string_column};
use super::*;
use crate::blob::BlobDescriptor;
use crate::storage_layer::BLOB_READ_IO_BUFFER_BYTES;
use arrow_array::{
    BooleanArray, Date32Array, Date64Array, FixedSizeListArray, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, UInt32Array,
};
use omnigraph_compiler::types::ScalarType;

const MAX_BATCH_BYTES: u64 = 256 << 20;

pub(super) struct Type<'a> {
    pub(super) kind: EntityKind,
    pub(super) name: &'a str,
    pub(super) roles: SystemColumns,
    blobs: &'a HashSet<String>,
    fields: Vec<(&'a str, &'a PropType, Vec<u8>)>,
}

impl<'a> Type<'a> {
    pub(super) fn new(catalog: &'a Catalog, key: &'a str) -> Result<Self> {
        let (kind, name, properties) = if let Some(name) = key.strip_prefix("node:") {
            (EntityKind::Node, name, &catalog.node_types[name].properties)
        } else if let Some(name) = key.strip_prefix("edge:") {
            (EntityKind::Edge, name, &catalog.edge_types[name].properties)
        } else {
            return Err(OmniError::manifest(
                "unexpected table in fingerprint inventory",
            ));
        };
        let mut fields = Vec::with_capacity(properties.len());
        for (field, ty) in properties {
            let encoded =
                serde_json::to_vec(ty).map_err(|e| OmniError::manifest_internal(e.to_string()))?;
            fields.push((field.as_str(), ty, encoded));
        }
        fields.sort_unstable_by_key(|field| field.0);
        Ok(Self {
            kind,
            name,
            roles: catalog.system_columns,
            blobs: blob_properties_for_table_key(catalog, key)?,
            fields,
        })
    }

    pub(super) async fn rows(
        &self,
        ds: &Dataset,
        batch: &RecordBatch,
        stats: &mut FingerprintStats,
        mut emit: impl FnMut(&str, Digest) -> Result<()>,
    ) -> Result<()> {
        let mut retained = batch.get_array_memory_size() as u64;
        limit("fingerprint_batch_bytes", MAX_BATCH_BYTES, retained)?;
        stats.payload_bytes +=
            crate::table_store::batch_slice_memory_size(batch, 0, batch.num_rows())?;
        let ids = named_string_column(batch, self.roles.id)?;
        let endpoints = if self.kind == EntityKind::Edge {
            Some((
                named_string_column(batch, self.roles.src)?,
                named_string_column(batch, self.roles.dst)?,
            ))
        } else {
            None
        };
        let row_ids = if self.blobs.is_empty() {
            &[][..]
        } else {
            let ids = column::<UInt64Array>(field(batch, "_rowid")?)?;
            if ids.null_count() != 0 {
                return Err(OmniError::blob_integrity("null physical row id"));
            }
            ids.values().as_ref()
        };
        let mut range_reserved = false;
        let mut blobs = BlobRowReader::open_with_buffers(
            ds,
            batch,
            row_ids,
            self.blobs,
            RangedExternalBlobs::Describe,
            |cells| blob_read_buffer(cells, &mut retained, &mut range_reserved),
        )
        .await?;
        let fields = self
            .fields
            .iter()
            .map(|(name, ty, tag)| Ok((*name, *ty, tag, field(batch, name)?)))
            .collect::<Result<Vec<_>>>()?;
        for row in 0..batch.num_rows() {
            if row % 4096 == 0 {
                tokio::task::yield_now().await;
            }
            let mut hash = Hash::new(b"row");
            hash.identity(self);
            hash.bytes(ids.value(row).as_bytes());
            if let Some((src, dst)) = endpoints {
                hash.bytes(src.value(row).as_bytes());
                hash.bytes(dst.value(row).as_bytes());
            }
            hash.number(fields.len() as u64);
            // BlobRowReader sorts its columns by name, just like fields.
            let mut columns = blobs.columns();
            for &(name, ty, tag, values) in &fields {
                hash.bytes(name.as_bytes());
                hash.bytes(tag);
                if ty.scalar == ScalarType::Blob {
                    let (_, col) = columns
                        .next()
                        .filter(|(column, _)| *column == name)
                        .ok_or_else(|| {
                            OmniError::blob_integrity("missing or misordered Blob column")
                        })?;
                    blob(&mut hash, ty, col.next_cell().await?, stats).await?;
                } else {
                    presence(&mut hash, values.is_valid(row), ty)?;
                    if values.is_null(row) {
                        continue;
                    }
                    if ty.list {
                        let list = column::<ListArray>(values)?.value(row);
                        hash.number(list.len() as u64);
                        for index in 0..list.len() {
                            hash.0.update([u8::from(list.is_valid(index))]);
                            if list.is_valid(index) {
                                scalar(&mut hash, ty.scalar, list.as_ref(), index)?;
                            }
                        }
                    } else {
                        scalar(&mut hash, ty.scalar, values, row)?;
                    }
                }
            }
            emit(ids.value(row), hash.finish())?;
        }
        blobs.finish().await
    }
}

/// Charge descriptors, row IDs and one physical batch per column. A small
/// selection needs less than the default ceiling. Apply that smaller budget
/// to Lance too, since coalescing nearby ranges can read the gaps between
/// values. Large files are consumed one at a time. Charge the shared
/// range window once and the handles against their own column.
fn blob_read_buffer(
    cells: &[BlobDescriptor],
    retained: &mut u64,
    range_reserved: &mut bool,
) -> Result<u64> {
    let mut bytes = cells.len() as u64 * (size_of::<BlobDescriptor>() as u64 + 8);
    let mut requested = 0u64;
    for cell in cells {
        match cell {
            BlobDescriptor::Managed { length } => {
                if super::super::export::needs_ranges(*length, BLOB_READ_IO_BUFFER_BYTES) {
                    bytes += size_of::<crate::blob::ManagedFile>() as u64;
                    if !*range_reserved {
                        bytes += crate::BLOB_READ_RANGE_MAX_BYTES;
                        *range_reserved = true;
                    }
                } else {
                    requested = requested.saturating_add(*length);
                }
            }
            BlobDescriptor::External { uri, .. } => bytes += uri.capacity() as u64,
            BlobDescriptor::Null => {}
        }
    }
    let buffer = requested.min(BLOB_READ_IO_BUFFER_BYTES);
    *retained = retained.saturating_add(bytes).saturating_add(buffer);
    limit("fingerprint_batch_bytes", MAX_BATCH_BYTES, *retained)?;
    // Lance requires a positive budget even for a valid empty value.
    Ok(buffer.max(1))
}

async fn blob(
    hash: &mut Hash,
    ty: &PropType,
    cell: BlobCell,
    stats: &mut FingerprintStats,
) -> Result<()> {
    let (length, digest) = match cell {
        BlobCell::Null => return presence(hash, false, ty),
        BlobCell::External(reference) => {
            hash.0.update([1, 1]);
            hash.bytes(reference.uri.as_bytes());
            hash.number(reference.offset);
            hash.0.update([u8::from(reference.length.is_some())]);
            if let Some(length) = reference.length {
                hash.number(length);
            }
            return Ok(());
        }
        BlobCell::Managed(bytes) => (bytes.len() as u64, Sha256::digest(&bytes)),
        BlobCell::Ranges(file) => {
            let mut digest = Sha256::new();
            let mut parts = std::pin::pin!(file.chunks(crate::BLOB_READ_RANGE_MAX_BYTES));
            while let Some(part) = parts.try_next().await? {
                digest.update(part);
            }
            crate::instrumentation::record_blob_payload_read();
            (file.len(), digest.finalize())
        }
    };
    hash.0.update([1, 0]);
    hash.number(length);
    hash.0.update(digest);
    stats.payload_bytes += length;
    Ok(())
}

fn field<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array> {
    batch
        .column_by_name(name)
        .map(AsRef::as_ref)
        .ok_or_else(|| OmniError::manifest(format!("missing fingerprint field '{name}'")))
}

fn column<T: 'static>(values: &dyn Array) -> Result<&T> {
    values
        .as_any()
        .downcast_ref()
        .ok_or_else(|| OmniError::manifest("fingerprint column disagrees with its declared type"))
}

fn presence(hash: &mut Hash, present: bool, ty: &PropType) -> Result<()> {
    if !present && !ty.nullable {
        return Err(OmniError::manifest("null in required fingerprint field"));
    }
    hash.0.update([u8::from(present)]);
    Ok(())
}

fn scalar(hash: &mut Hash, ty: ScalarType, values: &dyn Array, row: usize) -> Result<()> {
    macro_rules! value {
        ($array:ty) => {
            column::<$array>(values)?.value(row)
        };
    }
    match ty {
        ScalarType::String => hash.bytes(value!(StringArray).as_bytes()),
        ScalarType::Bool => hash.0.update([u8::from(value!(BooleanArray))]),
        ScalarType::I32 => hash.0.update(value!(Int32Array).to_be_bytes()),
        ScalarType::I64 => hash.0.update(value!(Int64Array).to_be_bytes()),
        ScalarType::U32 => hash.0.update(value!(UInt32Array).to_be_bytes()),
        ScalarType::U64 => hash.0.update(value!(UInt64Array).to_be_bytes()),
        ScalarType::Date => hash.0.update(value!(Date32Array).to_be_bytes()),
        ScalarType::DateTime => hash.0.update(value!(Date64Array).to_be_bytes()),
        ScalarType::F32 => hash.float(value!(Float32Array))?,
        ScalarType::F64 => {
            let value = value!(Float64Array);
            if !value.is_finite() {
                return Err(OmniError::manifest("nonfinite fingerprint value"));
            }
            hash.0.update(value.to_be_bytes());
        }
        ScalarType::Vector(dim) => {
            let list = value!(FixedSizeListArray);
            let vector = column::<Float32Array>(list.as_ref())?;
            if vector.len() != dim as usize || vector.null_count() != 0 {
                return Err(OmniError::manifest("invalid fingerprint vector"));
            }
            hash.number(dim.into());
            for value in vector.values() {
                hash.float(*value)?;
            }
        }
        ScalarType::Blob => return Err(OmniError::manifest("unexpected nested Blob")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_batch_admission_bounds_whole_reads_and_charges_one_shared_range_window() {
        let managed = |length| BlobDescriptor::Managed { length };
        let mut all_small = 0;
        let mut reserved = false;
        let buffer = blob_read_buffer(
            &[managed(BLOB_READ_IO_BUFFER_BYTES), managed(1)],
            &mut all_small,
            &mut reserved,
        )
        .unwrap();
        assert_eq!(buffer, BLOB_READ_IO_BUFFER_BYTES);
        assert!(!reserved);
        assert!(all_small > BLOB_READ_IO_BUFFER_BYTES);
        let large = 2 * BLOB_READ_IO_BUFFER_BYTES;
        let cells = [managed(large), managed(1)];
        let mut retained = 0;
        let buffer = blob_read_buffer(&cells, &mut retained, &mut reserved).unwrap();
        assert_eq!(buffer, 1);
        assert!(reserved);
        assert!(retained > crate::BLOB_READ_RANGE_MAX_BYTES && retained < large);
        let mut second = 0;
        blob_read_buffer(&[managed(10 << 30), managed(1)], &mut second, &mut reserved).unwrap();
        assert_eq!(second + crate::BLOB_READ_RANGE_MAX_BYTES, retained);
        let mut exact = MAX_BATCH_BYTES - retained;
        blob_read_buffer(&cells, &mut exact, &mut false).unwrap();
        assert_eq!(exact, MAX_BATCH_BYTES);
        let mut over = MAX_BATCH_BYTES - retained + 1;
        assert!(matches!(
            blob_read_buffer(&cells, &mut over, &mut false),
            Err(OmniError::ResourceLimitExceeded { limit: MAX_BATCH_BYTES, actual, .. }) if actual == MAX_BATCH_BYTES + 1
        ));
    }
}
