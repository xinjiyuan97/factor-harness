use std::collections::BTreeMap;

use fh_types::ObjectId;
use thiserror::Error;

use crate::{
    ArrowSchemaDescriptor, DataSchemaError, DataSnapshotManifest, SnapshotError, SnapshotState,
    builtin_descriptors,
};

/// Local deterministic catalog for registered datasets and sealed snapshots.
#[derive(Debug)]
pub struct DatasetCatalog {
    descriptors: BTreeMap<String, ArrowSchemaDescriptor>,
    snapshots: BTreeMap<ObjectId, DataSnapshotManifest>,
}

impl DatasetCatalog {
    /// Creates a catalog containing all built-in dataset descriptors.
    ///
    /// # Errors
    ///
    /// Returns an error when a built-in Arrow schema cannot be fingerprinted.
    pub fn with_builtins() -> Result<Self, CatalogError> {
        let descriptors = builtin_descriptors()?
            .into_iter()
            .map(|descriptor| (descriptor.dataset.resource_ref().to_owned(), descriptor))
            .collect();
        Ok(Self {
            descriptors,
            snapshots: BTreeMap::new(),
        })
    }

    /// Resolves an exact built-in dataset descriptor.
    #[must_use]
    pub fn describe(&self, resource_ref: &str) -> Option<&ArrowSchemaDescriptor> {
        self.descriptors.get(resource_ref)
    }

    /// Registers an immutable sealed manifest after checking its contract identity.
    ///
    /// # Errors
    ///
    /// Returns an error for unknown datasets, non-sealed state, fingerprint mismatch,
    /// invalid manifest hashes, or conflicting snapshot IDs.
    pub fn register_snapshot(
        &mut self,
        manifest: DataSnapshotManifest,
    ) -> Result<(), CatalogError> {
        let descriptor = self
            .descriptors
            .get(&manifest.dataset_ref)
            .ok_or_else(|| CatalogError::UnknownDataset(manifest.dataset_ref.clone()))?;
        if manifest.state != SnapshotState::Sealed {
            return Err(CatalogError::SnapshotNotSealed(manifest.snapshot_id));
        }
        if descriptor.fingerprint != manifest.dataset_schema_fingerprint {
            return Err(CatalogError::SchemaFingerprintMismatch);
        }
        manifest.verify_hash()?;
        if let Some(existing) = self.snapshots.get(&manifest.snapshot_id) {
            if existing != &manifest {
                return Err(CatalogError::SnapshotIdConflict(manifest.snapshot_id));
            }
            return Ok(());
        }
        self.snapshots.insert(manifest.snapshot_id, manifest);
        Ok(())
    }

    /// Resolves a registered snapshot.
    #[must_use]
    pub fn snapshot(&self, id: ObjectId) -> Option<&DataSnapshotManifest> {
        self.snapshots.get(&id)
    }
}

/// Catalog registration or lookup failure.
#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("data schema error: {0}")]
    Schema(#[from] DataSchemaError),
    #[error("snapshot error: {0}")]
    Snapshot(#[from] SnapshotError),
    #[error("unknown dataset '{0}'")]
    UnknownDataset(String),
    #[error("snapshot {0} is not sealed")]
    SnapshotNotSealed(ObjectId),
    #[error("snapshot dataset schema fingerprint does not match the catalog")]
    SchemaFingerprintMismatch,
    #[error("snapshot ID {0} already refers to different content")]
    SnapshotIdConflict(ObjectId),
}
