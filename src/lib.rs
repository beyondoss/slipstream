//! Shared KV store abstraction for Beyond services.
//!
//! This crate provides a backend-agnostic interface for key-value storage,
//! with NATS JetStream as the primary implementation.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │              KvReader │ KvWatcher │ KvWriter                │
//! │                 (core KV operations)                        │
//! ├─────────────────────────────────────────────────────────────┤
//! │                        KvStore                              │
//! │            (named bucket with reader/watcher/writer)        │
//! ├─────────────────────────────────────────────────────────────┤
//! │                       Connection                            │
//! │              (lifecycle, store factory, capabilities)       │
//! ├─────────────────────────────────────────────────────────────┤
//! │                    NatsConnection                           │
//! │               (concrete implementation)                     │
//! └─────────────────────────────────────────────────────────────┘
//! ```

#![deny(unsafe_code)]
#![deny(unused_must_use)]

mod applied;
mod artifact;
mod export_lease;
mod health;
mod kernels;
mod kv;
mod nats;
mod preset;
mod repair;
pub mod snapshot;
#[cfg(feature = "fjall")]
mod snapshot_fjall;
#[cfg(any(feature = "fjall", feature = "rocksdb"))]
mod snapshot_record;
#[cfg(feature = "rocksdb")]
mod snapshot_rocksdb;
mod stores;
#[cfg(feature = "transport")]
mod transport;

pub use applied::{
    BatchConfig, ExportRequest, WatchEnd, WatchScope, watch_applied, watch_applied_owned,
};
pub use artifact::{ARTIFACT_SCHEMA_VERSION, ArtifactFile, ExportManifest, MANIFEST_FILE};
pub use export_lease::{ExportLease, LeaseGuard, LeaseRecord};
pub use health::{
    ArtifactHealth, DEFAULT_HEAD_SAMPLE_INTERVAL, HealthSnapshot, LastError, LogRange, RepairState,
    WatchHealth,
};
pub use kernels::applied as cursor_kernel;
pub use kernels::protocol;
pub use kernels::protocol::ForeignPolicy;
pub use kv::{
    KvEntry, KvError, KvPurge, KvReader, KvTtl, KvUpdate, KvWatcher, KvWriter, Retention,
    VersionToken, WatchCursor,
};
pub use nats::{NatsConnection, NatsConnectionConfig, nats_connect};
pub use preset::Preset;
pub use repair::{ExpiryRepair, RestoreSource, RestoredFold};
pub use snapshot::{AppendLogSnapshot, SnapshotStore};
#[cfg(feature = "fjall")]
pub use snapshot_fjall::{FjallConfig, FjallReader, FjallSnapshot};
#[cfg(feature = "rocksdb")]
pub use snapshot_rocksdb::{RocksDbConfig, RocksDbReader, RocksDbSnapshot};
pub use stores::{
    Connection, ConnectionCapabilities, DiscardPolicy, KvStore, StorageType, StoreConfig,
};
#[cfg(feature = "transport")]
pub use transport::{
    ArtifactRestore, ArtifactTransport, ObjectStoreTransport, PublishOutcome, run_export_round,
};
