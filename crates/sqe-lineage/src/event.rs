#![allow(non_snake_case)]
//! OpenLineage 2-0-2 RunEvent types.
//!
//! Field names are camelCase to match the OL wire format exactly.
//! See `docs/superpowers/specs/2026-05-08-openlineage-emitter-design.md` §4.1.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

pub const SCHEMA_URL: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventType {
    Start,
    Complete,
    Fail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunEvent {
    pub eventType: EventType,
    pub eventTime: String,
    pub producer: String,
    pub schemaURL: String,
    pub run: Run,
    pub job: Job,
    pub inputs: Vec<InputDataset>,
    pub outputs: Vec<OutputDataset>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub runId: Uuid,
    #[serde(default)]
    pub facets: RunFacets,
}

impl Run {
    pub fn new(id: Uuid) -> Self {
        Self {
            runId: id,
            facets: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Job {
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub facets: JobFacets,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunFacets {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nominalTime: Option<NominalTimeFacet>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<Box<ParentRunFacet>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errorMessage: Option<ErrorMessageFacet>,
    /// SQE-specific: present only when the column-lineage extractor could not
    /// trace part of the plan, so a consumer can tell "this column has no
    /// source" from "the extractor gave up" (architecture review 610).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqe_lineageQuality: Option<LineageQualityFacet>,
    /// SQE-specific: the query id the client was given over its protocol
    /// (Trino `id`, Flight SQL ticket), so a consumer can join a run to the
    /// statement a user saw. Set on every event SQE emits.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqe_query: Option<SqeQueryFacet>,
}

/// Custom run facet `sqe_query`: `{"queryId": "<protocol query id>"}`. When
/// the protocol id is a UUID the `runId` is the same value; the facet is
/// there so a consumer never has to rely on that.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SqeQueryFacet {
    pub queryId: String,
}

/// Custom run facet `sqe_lineageQuality`. `complete` is false when at least
/// one `LogicalPlan` node kind had no column-trace rule; `untraced` lists
/// those kinds (deduplicated, in plan order), e.g. `["Values"]`. Output
/// columns that depend on such a node are absent from `columnLineage`, not
/// wrong, and this facet is how a consumer learns that.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LineageQualityFacet {
    pub complete: bool,
    pub untraced: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct JobFacets {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<SqlFacet>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InputDataset {
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub facets: DatasetFacets,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputDataset {
    pub namespace: String,
    pub name: String,
    #[serde(default)]
    pub facets: DatasetFacets,
    #[serde(default)]
    pub outputFacets: OutputDatasetFacets,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DatasetFacets {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<SchemaFacet>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataSource: Option<DataSourceFacet>,
    // OL 2.0 places ColumnLineageDatasetFacet in DatasetFacets, not
    // OutputDatasetFacets. Marquez-style ingesters (including the
    // data-platform backend) only walk ``facets`` when applying
    // dataset-scoped facets, so emitting columnLineage from
    // outputFacets caused it to be silently dropped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub columnLineage: Option<ColumnLineageFacet>,
    /// OL `SymlinksDatasetFacet`: the same table under the Iceberg catalog's
    /// own identity (the catalog REST URI as namespace,
    /// `<catalog>.<schema>.<table>` as name).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symlinks: Option<SymlinksFacet>,
    /// OL `LifecycleStateChangeDatasetFacet`: set when the statement created,
    /// dropped, overwrote or truncated the dataset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lifecycleStateChange: Option<LifecycleStateChangeFacet>,
    /// OL `DatasetVersionDatasetFacet`: the Iceberg snapshot id a write
    /// committed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<DatasetVersionFacet>,
    /// SQE-specific: the statement left this dataset as it was (a
    /// `CREATE TABLE IF NOT EXISTS ... AS` on a table that exists). Such an
    /// output never carries `lifecycleStateChange`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sqe_skipped: Option<SkippedFacet>,
    /// OL `DatasetTypeDatasetFacet`: `VIEW` on the view a CREATE VIEW or
    /// DROP VIEW names; absent on tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datasetType: Option<DatasetTypeFacet>,
}

/// Custom dataset facet `sqe_skipped`: `{"reason": "table_exists"}`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SkippedFacet {
    pub reason: String,
}

impl SkippedFacet {
    /// The target of `CREATE TABLE IF NOT EXISTS ... AS` already existed.
    pub const TABLE_EXISTS: &'static str = "table_exists";
}

/// OL `DatasetTypeDatasetFacet`, set only on views.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DatasetTypeFacet {
    pub datasetType: String,
}

impl DatasetTypeFacet {
    pub fn view() -> Self {
        Self {
            datasetType: "VIEW".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SymlinksFacet {
    pub identifiers: Vec<SymlinkIdentifier>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SymlinkIdentifier {
    pub namespace: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
}

/// OL lifecycle state values used by SQE.
pub mod lifecycle {
    pub const CREATE: &str = "CREATE";
    pub const DROP: &str = "DROP";
    pub const OVERWRITE: &str = "OVERWRITE";
    pub const TRUNCATE: &str = "TRUNCATE";
    pub const RENAME: &str = "RENAME";
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LifecycleStateChangeFacet {
    pub lifecycleStateChange: String,
    /// The dataset's identity before a `RENAME`; absent for every other
    /// change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previousIdentifier: Option<PreviousIdentifier>,
}

/// OL `previousIdentifier` of a renamed dataset.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreviousIdentifier {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DatasetVersionFacet {
    pub datasetVersion: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OutputDatasetFacets {
    // Reserved for facets that are genuinely write-only per the OL
    // spec (outputStatistics, etc.). columnLineage moved to
    // ``DatasetFacets`` above to match the spec and the consumer.
}

// Facet types. Full versions stay here; no partial fills.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NominalTimeFacet {
    pub nominalStartTime: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParentRunFacet {
    pub run: Run,
    pub job: Job,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorMessageFacet {
    pub message: String,
    pub programmingLanguage: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlFacet {
    pub query: String,
    pub dialect: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaFacet {
    pub fields: Vec<SchemaField>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaField {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataSourceFacet {
    pub name: String,
    pub uri: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ColumnLineageFacet {
    pub fields: BTreeMap<String, ColumnLineageEntry>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnLineageEntry {
    pub inputFields: Vec<ColumnLineageInput>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnLineageInput {
    pub namespace: String,
    pub name: String,
    pub field: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transformations: Vec<Transformation>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transformation {
    #[serde(rename = "type")]
    pub kind: String,
    pub subtype: String,
    pub description: String,
    pub masking: bool,
}
