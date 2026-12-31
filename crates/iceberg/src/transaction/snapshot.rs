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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use typed_builder::TypedBuilder;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, ManifestContentType,
    ManifestEntry, ManifestFile, ManifestListWriter, ManifestWriter, ManifestWriterBuilder,
    Operation, PartitionSpecRef, SchemaRef, Snapshot, SnapshotReference, SnapshotRetention,
    SnapshotSummaryCollector, Struct, StructType, Summary, TableMetadata, TableProperties,
    update_snapshot_summaries,
};
use crate::table::Table;
use crate::transaction::ActionCommit;
use crate::{Error, ErrorKind, TableRequirement, TableUpdate};

/// The retention settings of the `main` branch. `SetSnapshotRef` replaces the
/// whole reference, so a commit to `main` passes them on, as Java does.
pub(crate) fn main_branch_retention(metadata: &TableMetadata) -> SnapshotRetention {
    match metadata.refs().get(MAIN_BRANCH) {
        Some(reference) if matches!(reference.retention, SnapshotRetention::Branch { .. }) => {
            reference.retention.clone()
        }
        _ => SnapshotRetention::branch(None, None, None),
    }
}

/// The timestamp of a new snapshot on `main`: the current time, but later than the parent and the
/// last snapshot log entry even when their writer had a clock running ahead. A table whose `main`
/// was removed has no parent snapshot but keeps its log.
pub(crate) fn new_snapshot_timestamp_ms(metadata: &TableMetadata) -> i64 {
    let parent_ms = metadata.current_snapshot().map(|s| s.timestamp_ms());
    let last_logged_ms = metadata.history().last().map(|entry| entry.timestamp_ms());
    let now_ms = chrono::Utc::now().timestamp_millis();
    parent_ms
        .max(last_logged_ms)
        .map_or(now_ms, |last_ms| now_ms.max(last_ms.saturating_add(1)))
}

pub(crate) fn generate_unique_snapshot_id(table: &Table) -> i64 {
    let generate_random_id = || -> i64 {
        let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
        let snapshot_id = (lhs ^ rhs) as i64;
        if snapshot_id < 0 {
            -snapshot_id
        } else {
            snapshot_id
        }
    };
    let mut snapshot_id = generate_random_id();

    while table
        .metadata()
        .snapshots()
        .any(|s| s.snapshot_id() == snapshot_id)
    {
        snapshot_id = generate_random_id();
    }
    snapshot_id
}

/// A trait that defines how different table operations produce new snapshots.
///
/// `SnapshotProduceOperation` is used by [`SnapshotProducer`] to customize snapshot creation
/// based on the type of operation being performed (e.g., `Append`, `Overwrite`, `Delete`, etc.).
/// Each operation type implements this trait to specify:
/// - Which operation type to record in the snapshot summary
/// - Which existing manifest files should be included in the new snapshot
/// - Which manifest entries should be marked as deleted
///
/// # When it accomplishes
///
/// This trait is used during the snapshot creation process in [`SnapshotProducer::commit()`]:
///
/// 1. **Operation Type Recording**: The `operation()` method determines which operation type
///    (e.g., `Operation::Append`, `Operation::Overwrite`) is recorded in the snapshot summary.
///    This metadata helps track what kind of change was made to the table.
///
/// 2. **Manifest File Selection**: The `existing_manifest()` method determines which existing
///    manifest files from the current snapshot should be carried forward to the new snapshot.
///    For example:
///    - An `Append` operation typically includes all existing manifests plus new ones
///    - An `Overwrite` operation might exclude manifests for partitions being overwritten
///
/// 3. **Delete Entry Processing**: The `delete_entries()` method is intended for future delete
///    operations to specify which manifest entries should be marked as deleted.
pub(crate) trait SnapshotProduceOperation: Send + Sync {
    fn operation(&self) -> Operation;

    /// Returns manifest entries that should be marked as deleted in the new snapshot.
    fn delete_entries(
        &self,
        snapshot_produce: &SnapshotProducer,
    ) -> impl Future<Output = Result<Vec<ManifestEntry>>> + Send;

    /// Returns existing manifest files to carry forward (or rewrite) into the new snapshot.
    ///
    /// Implementations that need to delete specific files within a manifest should rewrite that
    /// manifest (DELETED + EXISTING entries) with `snapshot_produce.new_manifest_writer()` and
    /// return the rewritten `ManifestFile` here. The data files they mark Deleted must also be
    /// given to the producer as `removed_data_files`, so the snapshot summary counts them.
    fn existing_manifest(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> impl Future<Output = Result<Vec<ManifestFile>>> + Send;

    /// Returns whether the snapshot summary resets the table totals. Defaults to every
    /// overwrite; an operation that overwrites only some files returns `false`.
    fn truncate_full_table(&self) -> bool {
        self.operation() == Operation::Overwrite
    }
}

pub(crate) struct DefaultManifestProcess;

impl ManifestProcess for DefaultManifestProcess {
    fn process_manifests(
        &self,
        _snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile> {
        manifests
    }
}

pub(crate) trait ManifestProcess: Send + Sync {
    fn process_manifests(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile>;
}

#[derive(TypedBuilder)]
#[builder(field_defaults(setter(prefix = "with_")))]
pub(crate) struct SnapshotProducer<'a> {
    pub(crate) table: &'a Table,
    #[builder(setter(skip), default_code = "generate_unique_snapshot_id(table)")]
    pub(crate) snapshot_id: i64,
    commit_uuid: Uuid,
    #[builder(default)]
    snapshot_properties: HashMap<String, String>,
    #[builder(default)]
    added_data_files: Vec<DataFile>,
    #[builder(default)]
    added_delete_files: Vec<DataFile>,
    /// Must match the data files marked Deleted by this commit, including their metrics.
    #[builder(default)]
    removed_data_files: Vec<DataFile>,
    #[builder(default)]
    removed_delete_files: Vec<DataFile>,
    // Numbers this commit's manifest files. Atomic so `new_manifest_writer` can take `&self`.
    #[builder(setter(skip), default_code = "AtomicU64::new(0)")]
    manifest_counter: AtomicU64,
}

impl<'a> SnapshotProducer<'a> {
    /// Collapses files sharing a path to their first occurrence, so a manifest never
    /// references the same file twice.
    fn dedupe_data_files(files: Vec<DataFile>) -> Vec<DataFile> {
        let mut seen = HashSet::with_capacity(files.len());
        let keep: Vec<bool> = files
            .iter()
            .map(|f| seen.insert(f.file_path.as_str()))
            .collect();
        files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect()
    }

    pub(crate) fn validate_added_data_files(&self) -> Result<()> {
        for data_file in &self.added_data_files {
            if data_file.content_type() != DataContentType::Data {
                return Err(invalid_data!(
                    "Only data content type is allowed in added data files, but {} is {:?}",
                    data_file.file_path,
                    data_file.content_type()
                ));
            }
            // Check if the data file partition spec id matches the table default partition spec id.
            if self.table.metadata().default_partition_spec_id() != data_file.partition_spec_id {
                return Err(invalid_data!(
                    "Data file partition spec id does not match table default partition spec id"
                ));
            }
            Self::validate_partition_value(
                data_file.partition(),
                self.table.metadata().default_partition_type(),
            )?;
        }

        Ok(())
    }

    pub(crate) async fn validate_duplicate_files(&self) -> Result<()> {
        // Nothing to look up, so no manifest is read.
        if self.added_data_files.is_empty() && self.added_delete_files.is_empty() {
            return Ok(());
        }
        let Some(current_snapshot) = self.table.metadata().current_snapshot() else {
            return Ok(());
        };

        let new_files: HashSet<&str> = self
            .added_data_files
            .iter()
            .chain(&self.added_delete_files)
            .map(|df| df.file_path.as_str())
            .collect();

        let runtime = self.table.runtime();
        let manifest_list = self
            .table
            .manifest_list_reader(current_snapshot)
            .load()
            .await?;

        let new_files_ref = &new_files;
        let referenced_files: Vec<String> = manifest_list
            .consume_entries()
            .into_iter()
            .map(|entry| {
                let reader = self.table.manifest_reader();
                runtime.io().spawn(async move { reader.read(&entry).await })
            })
            .collect::<FuturesUnordered<_>>()
            .try_fold(Vec::new(), |mut acc, manifest| async move {
                acc.extend(
                    manifest?
                        .entries()
                        .iter()
                        .filter(|e| new_files_ref.contains(e.file_path()) && e.is_alive())
                        .map(|e| e.file_path().to_string()),
                );
                Ok(acc)
            })
            .await?;

        if !referenced_files.is_empty() {
            return Err(invalid_data!(
                "Cannot add files that are already referenced by table, files: {}",
                referenced_files.join(", ")
            ));
        }

        Ok(())
    }

    /// Returns the table's partition spec with `spec_id`, for writing a manifest under it.
    fn partition_spec_by_id(&self, spec_id: i32) -> Result<PartitionSpecRef> {
        self.table
            .metadata()
            .partition_spec_by_id(spec_id)
            .cloned()
            .ok_or_else(|| invalid_data!("Partition spec with id: {spec_id} is not found!"))
    }

    /// Returns a writer for the next manifest file of this commit, written under the given
    /// schema and partition spec.
    pub(crate) fn new_manifest_writer(
        &self,
        content: ManifestContentType,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
    ) -> Result<ManifestWriter> {
        let new_manifest_path = format!(
            "{}/{}-m{}.{}",
            self.table.metadata().metadata_location()?,
            self.commit_uuid,
            self.manifest_counter.fetch_add(1, Ordering::Relaxed),
            DataFileFormat::Avro
        );
        let output_file = self.table.file_io().new_output(new_manifest_path)?;
        let partition_spec = partition_spec.as_ref().clone();

        let builder = if let Some(em) = self.table.encryption_manager() {
            ManifestWriterBuilder::new_from_encrypted(
                em.encrypt(output_file),
                Some(self.snapshot_id),
                schema,
                partition_spec,
            )?
        } else {
            ManifestWriterBuilder::new(output_file, Some(self.snapshot_id), schema, partition_spec)
        };

        match self.table.metadata().format_version() {
            FormatVersion::V1 => Ok(builder.build_v1()),
            FormatVersion::V2 => match content {
                ManifestContentType::Data => Ok(builder.build_v2_data()),
                ManifestContentType::Deletes => Ok(builder.build_v2_deletes()),
            },
            FormatVersion::V3 => match content {
                ManifestContentType::Data => Ok(builder.build_v3_data()),
                ManifestContentType::Deletes => Ok(builder.build_v3_deletes()),
            },
        }
    }

    // Check if the partition value is compatible with the partition type.
    pub(crate) fn validate_partition_value(
        partition_value: &Struct,
        partition_type: &StructType,
    ) -> Result<()> {
        if partition_value.fields().len() != partition_type.fields().len() {
            return Err(invalid_data!(
                "Partition value is not compatible with partition type"
            ));
        }

        for (value, field) in partition_value.fields().iter().zip(partition_type.fields()) {
            let field = field.field_type.as_primitive_type().ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Partition field should only be primitive type.",
                )
            })?;
            if let Some(value) = value
                && !field.compatible(&value.as_primitive_literal().unwrap())
            {
                return Err(invalid_data!(
                    "Partition value is not compatible partition type"
                ));
            }
        }
        Ok(())
    }

    // Write manifest file for added data files and return the ManifestFile for ManifestList.
    async fn write_added_manifest(
        &mut self,
        content_type: ManifestContentType,
    ) -> Result<ManifestFile> {
        let added_files = match content_type {
            ManifestContentType::Data => std::mem::take(&mut self.added_data_files),
            ManifestContentType::Deletes => std::mem::take(&mut self.added_delete_files),
        };

        if added_files.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added files found when write an added manifest file",
            ));
        }

        let snapshot_id = self.snapshot_id;
        let format_version = self.table.metadata().format_version();
        let manifest_entries = added_files.into_iter().map(|data_file| {
            let builder = ManifestEntry::builder()
                .status(crate::spec::ManifestStatus::Added)
                .data_file(data_file);
            if format_version == FormatVersion::V1 {
                builder.snapshot_id(snapshot_id).build()
            } else {
                // For format version > 1, we set the snapshot id at the inherited time to avoid rewrite the manifest file when
                // commit failed.
                builder.build()
            }
        });
        let mut writer = self.new_manifest_writer(
            content_type,
            self.table.metadata().current_schema().clone(),
            self.table.metadata().default_partition_spec().clone(),
        )?;
        for entry in manifest_entries {
            writer.add_entry(entry)?;
        }
        writer.write_manifest_file().await
    }

    // Write manifest files for deleted manifest entries
    async fn write_deleted_manifest(
        &mut self,
        deleted_entries: Vec<ManifestEntry>,
    ) -> Result<Vec<ManifestFile>> {
        if deleted_entries.is_empty() {
            return Ok(Vec::new());
        }

        // Initialize partition groups
        let mut partition_groups = HashMap::new();
        for entry in deleted_entries {
            partition_groups
                .entry(entry.data_file().partition_spec_id)
                .or_insert_with(Vec::new)
                .push(entry);
        }

        // Write manifest files for each spec-entries pair
        let mut deleted_manifests = Vec::new();
        for (spec_id, entries) in partition_groups {
            let mut data_manifest_writer: Option<ManifestWriter> = None;
            let mut delete_manifest_writer: Option<ManifestWriter> = None;
            for entry in entries {
                match entry.data_file().content_type() {
                    DataContentType::Data => data_manifest_writer
                        .get_or_insert(self.new_manifest_writer(
                            ManifestContentType::Data,
                            self.table.metadata().current_schema().clone(),
                            self.partition_spec_by_id(spec_id)?,
                        )?)
                        .add_delete_entry(entry)?,
                    DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                        delete_manifest_writer
                            .get_or_insert(self.new_manifest_writer(
                                ManifestContentType::Deletes,
                                self.table.metadata().current_schema().clone(),
                                self.partition_spec_by_id(spec_id)?,
                            )?)
                            .add_delete_entry(entry)?
                    }
                }
            }

            if let Some(writer) = data_manifest_writer {
                deleted_manifests.push(writer.write_manifest_file().await?);
            };
            if let Some(writer) = delete_manifest_writer {
                deleted_manifests.push(writer.write_manifest_file().await?);
            };
        }

        Ok(deleted_manifests)
    }

    /// Creates new manifests for data files added or removed,
    /// and collects all of the manifests to be included in the new snapshot as [ManifestFile] entries.
    async fn produce_manifests<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        &mut self,
        snapshot_produce_operation: &OP,
        manifest_process: &MP,
    ) -> Result<(Vec<ManifestFile>, Summary)> {
        // Check if there's any content to add to the new snapshot
        let delete_entries = snapshot_produce_operation.delete_entries(self).await?;
        let has_delete_entries = !delete_entries.is_empty();

        // Assert current snapshot producer contains new content to add to new snapshot.
        //
        // TODO: Allowing snapshot property setup with no added data files is a workaround.
        // We should clean it up after all necessary actions are supported.
        // For details, please refer to https://github.com/apache/iceberg-rust/issues/1548
        if self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.removed_delete_files.is_empty()
            && self.snapshot_properties.is_empty()
            && !has_delete_entries
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added data files, delete files, delete entries, or snapshot properties found when writing a manifest file",
            ));
        }

        let existing_manifests = snapshot_produce_operation.existing_manifest(self).await?;
        let summary = self.summary(snapshot_produce_operation).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "Failed to create snapshot summary.").with_source(err)
        })?;
        let mut manifest_files = existing_manifests;

        // Process added entries.
        if !self.added_data_files.is_empty() {
            let added_manifest = self.write_added_manifest(ManifestContentType::Data).await?;
            manifest_files.push(added_manifest);
        }
        if !self.added_delete_files.is_empty() {
            let added_manifest = self
                .write_added_manifest(ManifestContentType::Deletes)
                .await?;
            manifest_files.push(added_manifest);
        }

        // Process delete entries.
        let deleted_data_entries = delete_entries
            .iter()
            .filter(|entry| entry.data_file().content_type() == DataContentType::Data)
            .count();
        let delete_manifests = self.write_deleted_manifest(delete_entries).await?;
        manifest_files.extend(delete_manifests);

        debug_assert_eq!(
            manifest_files
                .iter()
                .filter(|m| m.added_snapshot_id == self.snapshot_id
                    && m.content == ManifestContentType::Data)
                .filter_map(|m| m.deleted_files_count)
                .map(u64::from)
                .sum::<u64>(),
            (self.removed_data_files.len() + deleted_data_entries) as u64,
            "deleted files must match this commit's manifest entries"
        );

        let manifest_files = manifest_process.process_manifests(self, manifest_files);
        Ok((manifest_files, summary))
    }

    // Returns a `Summary` of the current snapshot
    fn summary<OP: SnapshotProduceOperation>(
        &self,
        snapshot_produce_operation: &OP,
    ) -> Result<Summary> {
        let mut summary_collector = SnapshotSummaryCollector::default();
        let table_metadata = self.table.metadata_ref();

        let partition_summary_limit = if let Some(limit) = table_metadata
            .properties()
            .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
        {
            if let Ok(limit) = limit.parse::<u64>() {
                limit
            } else {
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
            }
        } else {
            TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
        };

        summary_collector.set_partition_summary_limit(partition_summary_limit);

        // Helper: look up the partition spec for a file. Returns DataInvalid
        // if the file references a spec that doesn't exist in the table.
        let spec_for = |data_file: &DataFile| {
            table_metadata
                .partition_spec_by_id(data_file.partition_spec_id)
                .cloned()
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::DataInvalid,
                        format!(
                            "Cannot find partition spec {} for file: {}",
                            data_file.partition_spec_id,
                            data_file.file_path()
                        ),
                    )
                })
        };

        for data_file in &self.added_data_files {
            summary_collector.add_file(
                data_file,
                table_metadata.current_schema().clone(),
                spec_for(data_file)?,
            );
        }
        for delete_file in &self.added_delete_files {
            summary_collector.add_file(
                delete_file,
                table_metadata.current_schema().clone(),
                spec_for(delete_file)?,
            );
        }
        for data_file in &self.removed_data_files {
            summary_collector.remove_file(
                data_file,
                table_metadata.current_schema().clone(),
                spec_for(data_file)?,
            );
        }
        for delete_file in &self.removed_delete_files {
            summary_collector.remove_file(
                delete_file,
                table_metadata.current_schema().clone(),
                spec_for(delete_file)?,
            );
        }

        let previous_snapshot = table_metadata.current_snapshot();

        // User-supplied snapshot properties are applied first, then the computed
        // metrics overwrite any colliding keys. This matches iceberg-java
        // (`SnapshotProducer.summary`), where computed `added-*`/`total-*` values
        // are written after user properties so a user cannot shadow them with a
        // bad (or merely wrong) value that would corrupt the snapshot summary.
        let mut additional_properties = self.snapshot_properties.clone();
        additional_properties.extend(summary_collector.build());

        let summary = Summary {
            operation: snapshot_produce_operation.operation(),
            additional_properties,
        };

        update_snapshot_summaries(
            summary,
            previous_snapshot.map(|s| s.summary()),
            snapshot_produce_operation.truncate_full_table(),
        )
    }

    fn generate_manifest_list_file_path(&self, attempt: i64) -> Result<String> {
        Ok(format!(
            "{}/snap-{}-{}-{}.{}",
            self.table.metadata().metadata_location()?,
            self.snapshot_id,
            attempt,
            self.commit_uuid,
            DataFileFormat::Avro
        ))
    }

    /// Finished building the action and return the [`ActionCommit`] to the transaction.
    pub(crate) async fn commit<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        mut self,
        snapshot_produce_operation: OP,
        process: MP,
    ) -> Result<ActionCommit> {
        self.added_data_files = Self::dedupe_data_files(std::mem::take(&mut self.added_data_files));
        self.removed_data_files =
            Self::dedupe_data_files(std::mem::take(&mut self.removed_data_files));

        // The manifests are produced first so the summary can count the entries the operation
        // actually marked Deleted.
        let (new_manifests, summary) = self
            .produce_manifests(&snapshot_produce_operation, &process)
            .await?;

        self.write_snapshot(new_manifests, summary).await
    }

    /// Commit a snapshot from externally produced manifests and summary.
    ///
    /// This is used by [`MergingSnapshotProducer`] which manages manifest
    /// creation (including filtering deleted files) on its own and only needs
    /// `SnapshotProducer` to write the manifest list, build the snapshot object,
    /// and return the [`ActionCommit`].
    pub(crate) async fn commit_with_manifests(
        self,
        manifests: Vec<ManifestFile>,
        summary: Summary,
    ) -> Result<ActionCommit> {
        self.write_snapshot(manifests, summary).await
    }

    /// Writes the manifest list, builds the snapshot, and returns the [`ActionCommit`].
    ///
    /// This is the shared implementation used by both [`commit`] and
    /// [`commit_with_manifests`].
    async fn write_snapshot(
        self,
        manifests: Vec<ManifestFile>,
        summary: Summary,
    ) -> Result<ActionCommit> {
        let manifest_list_path = self.generate_manifest_list_file_path(0)?;
        let next_seq_num = self.table.metadata().next_sequence_number();
        let first_row_id = self.table.metadata().next_row_id();

        let raw_output = self
            .table
            .file_io()
            .new_output(manifest_list_path.clone())?;

        let (writer, encrypted_output) = match self.table.encryption_manager() {
            Some(em) => {
                let encrypted_output = em.encrypt(raw_output);
                (
                    encrypted_output.writer().await?,
                    Some((em.clone(), encrypted_output)),
                )
            }
            None => (raw_output.writer().await?, None),
        };

        let parent_snapshot_id = self.table.metadata().current_snapshot_id();
        let mut manifest_list_writer = match self.table.metadata().format_version() {
            FormatVersion::V1 => {
                ManifestListWriter::v1(writer, self.snapshot_id, parent_snapshot_id)
            }
            FormatVersion::V2 => {
                ManifestListWriter::v2(writer, self.snapshot_id, parent_snapshot_id, next_seq_num)
            }
            FormatVersion::V3 => ManifestListWriter::v3(
                writer,
                self.snapshot_id,
                parent_snapshot_id,
                next_seq_num,
                Some(first_row_id),
            ),
        };

        manifest_list_writer.add_manifests(manifests.into_iter())?;
        let writer_next_row_id = manifest_list_writer.next_row_id();
        let file_metadata = manifest_list_writer.close().await?;
        let encryption_key_id = match encrypted_output {
            Some((em, encrypted_output)) => Some(
                em.encrypt_manifest_list_key_metadata(
                    &encrypted_output.key_metadata_with_saved_file_metadata(&file_metadata),
                )
                .await?,
            ),
            None => None,
        };

        let commit_ts = new_snapshot_timestamp_ms(self.table.metadata());
        let new_snapshot = Snapshot::builder()
            .with_manifest_list(manifest_list_path)
            .with_snapshot_id(self.snapshot_id)
            .with_parent_snapshot_id(self.table.metadata().current_snapshot_id())
            .with_sequence_number(next_seq_num)
            .with_summary(summary)
            .with_schema_id(self.table.metadata().current_schema_id())
            .with_encryption_key_id(encryption_key_id)
            .with_timestamp_ms(commit_ts);

        let new_snapshot = if let Some(writer_next_row_id) = writer_next_row_id {
            let assigned_rows = writer_next_row_id - self.table.metadata().next_row_id();
            new_snapshot
                .with_row_range(first_row_id, assigned_rows)
                .build()
        } else {
            new_snapshot.build()
        };

        let encryption_key_updates: Vec<TableUpdate> = self
            .table
            .encryption_manager()
            .map(|em| {
                em.with_encryption_keys(|keys| {
                    keys.values()
                        .filter(|k| self.table.metadata().encryption_key(k.key_id()).is_none())
                        .map(|k| TableUpdate::AddEncryptionKey {
                            encryption_key: k.clone(),
                        })
                        .collect()
                })
            })
            .unwrap_or_default();

        let updates = [encryption_key_updates, vec![
            TableUpdate::AddSnapshot {
                snapshot: new_snapshot,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(
                    self.snapshot_id,
                    main_branch_retention(self.table.metadata()),
                ),
            },
        ]]
        .concat();

        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: self.table.metadata().uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: self.table.metadata().current_snapshot_id(),
            },
        ];

        Ok(ActionCommit::new(updates, requirements))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, Manifest, ManifestContentType,
        ManifestEntry, ManifestStatus, NestedField, PartitionSpec, PrimitiveType, Schema, Struct,
        Transform, Type,
    };
    use crate::transaction::tests::{
        added_snapshot_timestamp_ms, make_table_with_main_at, make_v2_minimal_table,
        make_v2_minimal_table_in_catalog, make_v2_table, set_main_retention,
    };
    use crate::transaction::{ApplyTransactionAction, Transaction, TransactionAction};

    fn make_entry(
        path: &str,
        content: DataContentType,
        spec_id: i32,
        partition: Struct,
        seq: i64,
    ) -> ManifestEntry {
        let data_file = DataFileBuilder::default()
            .content(content)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(spec_id)
            .partition(partition)
            .build()
            .unwrap();

        ManifestEntry::builder()
            .status(ManifestStatus::Existing)
            .snapshot_id(1)
            .sequence_number(seq)
            .file_sequence_number(seq)
            .data_file(data_file)
            .build()
    }

    fn make_producer(table: &Table) -> SnapshotProducer<'_> {
        SnapshotProducer::builder()
            .with_table(table)
            .with_commit_uuid(Uuid::now_v7())
            .build()
    }

    #[tokio::test]
    async fn test_commit_keeps_main_branch_retention() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .build()
                .unwrap()
        };
        let tx = Transaction::new(&table);
        let table = tx
            .fast_append()
            .add_data_files(vec![file("test/1.parquet")])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let retention =
            SnapshotRetention::branch(Some(9), Some(3_456_000_000), Some(2_592_000_000));
        let table = set_main_retention(&catalog, &table, retention.clone()).await;

        let tx = Transaction::new(&table);
        let table = tx
            .fast_append()
            .add_data_files(vec![file("test/2.parquet")])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        assert_eq!(table.metadata().refs()[MAIN_BRANCH].retention, retention);

        let tx = Transaction::new(&table);
        let table = tx
            .rewrite_files()
            .delete_file(file("test/1.parquet"))
            .add_file(file("test/3.parquet"))
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        assert_eq!(table.metadata().refs()[MAIN_BRANCH].retention, retention);
        assert_eq!(
            table.metadata().refs()[MAIN_BRANCH].snapshot_id,
            table.metadata().current_snapshot_id().unwrap()
        );
    }

    #[tokio::test]
    async fn test_write_deleted_manifest_empty_returns_empty() {
        let table = make_v2_minimal_table();
        let mut producer = make_producer(&table);

        let result = producer.write_deleted_manifest(vec![]).await.unwrap();

        assert!(
            result.is_empty(),
            "empty input should produce no manifest files"
        );
    }

    #[tokio::test]
    async fn test_write_deleted_manifest_splits_data_and_deletes() {
        let table = make_v2_minimal_table();
        let mut producer = make_producer(&table);

        let spec_id = table.metadata().default_partition_spec_id();
        let partition = Struct::from_iter([Some(Literal::long(1))]);

        let data_entry = make_entry(
            "test/data-0.parquet",
            DataContentType::Data,
            spec_id,
            partition.clone(),
            5,
        );
        let pos_delete_entry = make_entry(
            "test/pos-delete-0.parquet",
            DataContentType::PositionDeletes,
            spec_id,
            partition.clone(),
            6,
        );
        let eq_delete_entry = make_entry(
            "test/eq-delete-0.parquet",
            DataContentType::EqualityDeletes,
            spec_id,
            partition,
            7,
        );

        let manifests = producer
            .write_deleted_manifest(vec![data_entry, pos_delete_entry, eq_delete_entry])
            .await
            .unwrap();

        // Expect one data manifest + one delete manifest for the single partition group.
        assert_eq!(
            manifests.len(),
            2,
            "expected one data and one delete manifest"
        );

        let mut data_manifests = 0;
        let mut delete_manifests = 0;
        for mf in &manifests {
            let manifest = table.manifest_reader().read(mf).await.unwrap();
            // Every entry in a deleted manifest must have Deleted status.
            for entry in manifest.entries() {
                assert_eq!(
                    entry.status(),
                    ManifestStatus::Deleted,
                    "entry in deleted manifest must have Deleted status",
                );
            }
            match mf.content {
                ManifestContentType::Data => {
                    data_manifests += 1;
                    assert_eq!(manifest.entries().len(), 1);
                    assert_eq!(
                        manifest.entries()[0].data_file().content_type(),
                        DataContentType::Data,
                    );
                }
                ManifestContentType::Deletes => {
                    delete_manifests += 1;
                    assert_eq!(manifest.entries().len(), 2);
                    for entry in manifest.entries() {
                        assert!(matches!(
                            entry.data_file().content_type(),
                            DataContentType::PositionDeletes | DataContentType::EqualityDeletes
                        ));
                    }
                }
            }
        }
        assert_eq!(data_manifests, 1);
        assert_eq!(delete_manifests, 1);
    }

    #[tokio::test]
    async fn test_write_added_manifest_for_delete_files() {
        let table = make_v2_minimal_table();
        let spec_id = table.metadata().default_partition_spec_id();
        let partition = Struct::from_iter([Some(Literal::long(2))]);

        let delete_file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("test/pos-delete-added.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(1)
            .partition_spec_id(spec_id)
            .partition(partition)
            .build()
            .unwrap();

        let mut producer = SnapshotProducer::builder()
            .with_table(&table)
            .with_commit_uuid(Uuid::now_v7())
            .with_added_delete_files(vec![delete_file])
            .build();

        let manifest_file = producer
            .write_added_manifest(ManifestContentType::Deletes)
            .await
            .unwrap();

        assert_eq!(manifest_file.content, ManifestContentType::Deletes);

        let manifest = table.manifest_reader().read(&manifest_file).await.unwrap();
        assert_eq!(manifest.entries().len(), 1);
        let entry = &manifest.entries()[0];
        assert_eq!(entry.status(), ManifestStatus::Added);
        assert_eq!(
            entry.data_file().content_type(),
            DataContentType::PositionDeletes,
        );

        // Producer should have drained its added_delete_files.
        assert!(producer.added_delete_files.is_empty());
    }

    /// Without added files the check reads nothing: this table's manifest
    /// list does not exist, so any read would fail.
    #[tokio::test]
    async fn test_validate_duplicate_files_without_added_files_reads_no_manifest() {
        let table = make_v2_table();
        let producer = SnapshotProducer::builder()
            .with_table(&table)
            .with_commit_uuid(Uuid::now_v7())
            .build();

        producer.validate_duplicate_files().await.unwrap();
    }

    struct DeleteOperation;

    impl SnapshotProduceOperation for DeleteOperation {
        fn operation(&self) -> Operation {
            Operation::Delete
        }

        async fn delete_entries(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestEntry>> {
            Ok(vec![])
        }

        async fn existing_manifest(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestFile>> {
            Ok(vec![])
        }
    }

    fn deleted_data_file(table: &Table) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/deleted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(2)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap()
    }

    #[test]
    fn test_summary_counts_deleted_data_files() {
        let table = make_v2_minimal_table();
        let producer = SnapshotProducer::builder()
            .with_table(&table)
            .with_commit_uuid(Uuid::now_v7())
            .with_removed_data_files(vec![deleted_data_file(&table)])
            .build();
        let summary = producer.summary(&DeleteOperation).unwrap();
        let properties = &summary.additional_properties;

        assert_eq!(properties.get("deleted-data-files").unwrap(), "1");
        assert_eq!(properties.get("deleted-records").unwrap(), "2");
        assert_eq!(properties.get("removed-files-size").unwrap(), "100");
    }

    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "deleted files must match this commit's manifest entries")]
    async fn test_commit_rejects_unrecorded_deletions() {
        let table = make_v2_minimal_table();
        SnapshotProducer::builder()
            .with_table(&table)
            .with_commit_uuid(Uuid::now_v7())
            .with_removed_data_files(vec![deleted_data_file(&table)])
            .build()
            .commit(DeleteOperation, DefaultManifestProcess)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_new_manifest_writer_uses_the_given_schema_and_spec() {
        let table = make_v2_minimal_table();
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(7)
                .with_fields(vec![
                    NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(3)
                .add_partition_field("a", "a", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );

        let producer = make_producer(&table);
        let first = producer
            .new_manifest_writer(
                ManifestContentType::Data,
                schema.clone(),
                partition_spec.clone(),
            )
            .unwrap()
            .write_manifest_file()
            .await
            .unwrap();
        let second = producer
            .new_manifest_writer(ManifestContentType::Data, schema.clone(), partition_spec)
            .unwrap()
            .write_manifest_file()
            .await
            .unwrap();

        assert_ne!(first.manifest_path, second.manifest_path);

        let bytes = table
            .file_io()
            .new_input(&first.manifest_path)
            .unwrap()
            .read()
            .await
            .unwrap();
        let metadata = Manifest::parse_avro(&bytes).unwrap().into_parts().1;

        // Not the table's defaults, which are schema 0 and spec 0.
        assert_eq!(metadata.schema_id(), 7);
        assert_eq!(metadata.schema().as_ref(), schema.as_ref());
        assert_eq!(metadata.partition_spec().spec_id(), 3);
        assert_eq!(first.partition_spec_id, 3);
    }

    #[tokio::test]
    async fn test_append_after_a_parent_ahead_of_the_clock_gets_the_parent_timestamp_plus_one() {
        let catalog = new_memory_catalog().await;
        let table = make_v2_minimal_table_in_catalog(&catalog).await;
        let file = |path: &str| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(100)
                .record_count(1)
                .partition_spec_id(table.metadata().default_partition_spec_id())
                .partition(Struct::from_iter([Some(Literal::long(1))]))
                .build()
                .unwrap()
        };
        let tx = Transaction::new(&table);
        let action = tx.fast_append().add_data_files(vec![file("1.parquet")]);
        let appended = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let parent_ms = chrono::Utc::now().timestamp_millis() + 2 * 60 * 60_000;
        let parent = appended.metadata().current_snapshot().unwrap().as_ref();
        let metadata = table
            .metadata()
            .clone()
            .into_builder(None)
            .set_branch_snapshot(parent.clone().with_timestamp_ms(parent_ms), MAIN_BRANCH)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = table.clone().with_metadata(Arc::new(metadata));

        let action = Transaction::new(&table)
            .fast_append()
            .add_data_files(vec![file("2.parquet")]);
        let mut commit = Arc::new(action).commit(&table).await.unwrap();

        assert_eq!(
            added_snapshot_timestamp_ms(&commit.take_updates()),
            parent_ms + 1
        );
    }

    #[test]
    fn test_snapshot_after_main_was_removed_gets_the_last_logged_timestamp_plus_one() {
        let logged_ms = chrono::Utc::now().timestamp_millis() + 2 * 60 * 60_000;
        let metadata = make_table_with_main_at(logged_ms)
            .metadata()
            .clone()
            .into_builder(None)
            .remove_ref(MAIN_BRANCH)
            .build()
            .unwrap()
            .metadata;
        assert!(metadata.current_snapshot().is_none());

        assert_eq!(new_snapshot_timestamp_ms(&metadata), logged_ms + 1);
    }

    #[test]
    fn test_snapshot_after_an_older_parent_gets_the_current_time() {
        let table = make_table_with_main_at(chrono::Utc::now().timestamp_millis() - 60 * 60_000);

        let before_ms = chrono::Utc::now().timestamp_millis();
        let timestamp_ms = new_snapshot_timestamp_ms(table.metadata());
        let after_ms = chrono::Utc::now().timestamp_millis();

        assert!(
            (before_ms..=after_ms).contains(&timestamp_ms),
            "{timestamp_ms} not in {before_ms}..={after_ms}"
        );
    }
}
