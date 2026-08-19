//! Point-in-time market data contracts, snapshots, and local materialization.

mod catalog;
mod fixture;
mod information;
mod pit;
mod quality;
mod scan;
mod schema;
mod snapshot;

pub use catalog::{CatalogError, DatasetCatalog};
pub use fixture::{GoldenMaterialization, materialize_golden_fixtures};
pub use information::{
    EventAggregation, EventDecisionPoint, EventEntityLink, EventFeaturePlan, EventQuery,
    EventSignal, EventSummary, InformationDomain, InformationError, InformationEvent,
    InformationEventStatus, InformationEventStore, MaterializedEventFeature, PolicyEventTiming,
    VisibleInformationEvent,
};
pub use pit::{
    AsOfJoinedRow, DecisionRow, FundamentalObservation, FundamentalStore, InstrumentMasterIndex,
    InstrumentRecord, PitError, UniverseIndex, UniverseMembershipRecord, VersionedRow,
    point_in_time_asof_join,
};
pub use quality::{QualityCode, QualityReport, QualitySeverity, QualityViolation};
pub use scan::{ScanError, ScanOutput, ScanRequest, scan_snapshot};
pub use schema::{
    ArrowSchemaDescriptor, BuiltinDataset, DataSchemaError, builtin_descriptors,
    descriptor_for_ref, fingerprint_arrow_schema,
};
pub use snapshot::{
    DataSnapshotManifest, DatasetPartition, SnapshotError, SnapshotState, load_manifest,
    validate_manifest,
};
