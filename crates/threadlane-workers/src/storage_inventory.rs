//! Size-only observation of local plan and approval stores.

use std::path::Path;

use serde::Serialize;
#[cfg(unix)]
use serde_json::Value;
#[cfg(unix)]
use std::collections::{BTreeMap, BTreeSet};
#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::io::{ErrorKind, Read};

#[cfg(unix)]
use crate::{open_existing_private_lock_file, validate_existing_canonical_dir, WorkerError};

// On-disk compatibility bounds for schema 1. Schema 2 names its SQLite companion
// and has no store-wide plan or approval count or byte threshold.
#[cfg(unix)]
const LEGACY_JSON_BYTES: u64 = 1_048_576;
#[cfg(unix)]
const LEGACY_RECORDS: usize = 256;
#[cfg(unix)]
const SQLITE_MARKER: &[u8] = b"{\"schema_version\":2,\"format\":\"sqlite\"}\n";

/// Selects the marker filenames and record counting rules for one store.
#[derive(Clone, Copy)]
pub enum Store {
    /// Count distinct plan IDs independently of their revisions.
    Plans,
    /// Count individual approval records.
    Approvals,
}

/// Size-only projection for operators. This does not validate ledger records.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "format", rename_all = "snake_case")]
pub enum StoreCapacity {
    /// An existing store directory contains no ledger marker or companions.
    Empty,
    /// A legacy JSON ledger has bounded, observable usage.
    LegacyJson {
        /// Observed JSON byte length.
        logical_bytes: u64,
        /// Observed number of plans or approvals.
        record_count: usize,
        /// First write exceeding this size converts to indexed storage.
        conversion_bytes: u64,
        /// First write exceeding this count converts to indexed storage.
        conversion_records: usize,
        /// Either count or bytes is at least 80% of its conversion threshold.
        nearing_conversion: bool,
    },
    /// The indexed marker and its companion filename are present.
    IndexedSqlite,
    /// The store layout or file read could not be verified.
    Unknown,
}

/// Inspects a configured directory without opening the store as a writer.
pub fn inspect_capacity(directory: &Path, store: Store) -> StoreCapacity {
    #[cfg(unix)]
    {
        match inspect(directory, store) {
            Ok(StorageInventory::Empty) => StoreCapacity::Empty,
            Ok(StorageInventory::IndexedSqlite { .. }) => StoreCapacity::IndexedSqlite,
            Ok(StorageInventory::LegacyJson {
                logical_bytes,
                record_count,
                conversion_bytes,
                conversion_records,
                ..
            }) => StoreCapacity::LegacyJson {
                logical_bytes,
                record_count,
                conversion_bytes,
                conversion_records,
                nearing_conversion: logical_bytes * 5 >= conversion_bytes * 4
                    || record_count * 5 >= conversion_records * 4,
            },
            Ok(StorageInventory::Uncertain { .. }) | Err(_) => StoreCapacity::Unknown,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (directory, store);
        StoreCapacity::Unknown
    }
}

#[cfg(unix)]
#[derive(Debug, Serialize)]
#[serde(tag = "format", rename_all = "snake_case")]
pub(crate) enum StorageInventory {
    Empty,
    LegacyJson {
        logical_bytes: u64,
        record_count: usize,
        conversion_bytes: u64,
        conversion_records: usize,
        conversion_threshold_reached: bool,
        unpublished_companion_bytes: BTreeMap<String, u64>,
    },
    IndexedSqlite {
        marker_bytes: u64,
        companion_bytes: BTreeMap<String, u64>,
    },
    Uncertain {
        marker_bytes: Option<u64>,
        companion_bytes: BTreeMap<String, u64>,
    },
}

#[cfg(unix)]
pub(crate) fn inspect(directory: &Path, store: Store) -> Result<StorageInventory, WorkerError> {
    let dir = validate_existing_canonical_dir(directory, "store directory")?;
    let prefix = match store {
        Store::Plans => "plans",
        Store::Approvals => "approvals",
    };
    let mut companion_bytes = BTreeMap::new();
    for suffix in ["", "-journal", "-wal", "-shm"] {
        let name = format!("{prefix}.sqlite3{suffix}");
        let path = dir.join(&name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => {
                companion_bytes.insert(name, metadata.len());
            }
            Ok(_) => {
                return Err(WorkerError::SecurityViolation(
                    "ledger companion must be a regular non-symlink file".into(),
                ))
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    let Some(marker) =
        open_existing_private_lock_file(&dir.join(format!("{prefix}.json")), "ledger marker")?
    else {
        return if companion_bytes.is_empty() {
            Ok(StorageInventory::Empty)
        } else {
            Ok(StorageInventory::Uncertain {
                marker_bytes: None,
                companion_bytes,
            })
        };
    };
    let size = marker.metadata()?.len();
    let mut bytes = Vec::new();
    marker.take(LEGACY_JSON_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes == SQLITE_MARKER
        && companion_bytes.contains_key(&format!("{prefix}.sqlite3"))
        && !companion_bytes
            .keys()
            .any(|name| name.ends_with("-wal") || name.ends_with("-shm"))
    {
        return Ok(StorageInventory::IndexedSqlite {
            marker_bytes: bytes.len() as u64,
            companion_bytes,
        });
    }
    let count = if bytes.len() as u64 <= LEGACY_JSON_BYTES {
        let ledger: Option<Value> = serde_json::from_slice(&bytes).ok();
        ledger.as_ref().and_then(|value| legacy_count(value, store))
    } else {
        None
    };
    if let Some(record_count) = count {
        Ok(StorageInventory::LegacyJson {
            logical_bytes: bytes.len() as u64,
            record_count,
            conversion_bytes: LEGACY_JSON_BYTES,
            conversion_records: LEGACY_RECORDS,
            conversion_threshold_reached: bytes.len() as u64 >= LEGACY_JSON_BYTES
                || record_count >= LEGACY_RECORDS,
            unpublished_companion_bytes: companion_bytes,
        })
    } else {
        Ok(StorageInventory::Uncertain {
            marker_bytes: Some(size),
            companion_bytes,
        })
    }
}

#[cfg(unix)]
fn legacy_count(value: &Value, store: Store) -> Option<usize> {
    if value.get("schema_version")?.as_u64()? != 1 {
        return None;
    }
    match store {
        Store::Approvals => Some(value.get("approvals")?.as_array()?.len()),
        Store::Plans => {
            let mut ids = BTreeSet::new();
            for revision in value.get("revisions")?.as_array()? {
                ids.insert(revision.get("plan_id")?.as_str()?);
            }
            Some(ids.len())
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn write_marker(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn capacity_checks_both_thresholds_independently_in_the_selected_stores() {
        let plans = tempfile::tempdir().unwrap();
        let approvals = tempfile::tempdir().unwrap();
        let plans_marker = plans.path().join("plans.json");
        let approvals_marker = approvals.path().join("approvals.json");
        for (count, bytes, plans_near, approvals_near) in [
            (204, 838_860, false, false),
            (205, 838_860, true, false),
            (204, 838_861, false, true),
            (256, 1_048_576, true, true),
        ] {
            let revisions: Vec<_> = (0..count)
                .flat_map(|n| {
                    (1..=2).map(move |revision| serde_json::json!({"plan_id": format!("p-{n}"), "revision": revision}))
                })
                .collect();
            let plan_json = serde_json::to_vec(&serde_json::json!({
                "schema_version": 1,
                "revisions": revisions,
            }))
            .unwrap();
            let mut approval_json = br#"{"schema_version":1,"approvals":[{}]}"#.to_vec();
            approval_json.resize(bytes, b' ');
            write_marker(&plans_marker, &plan_json);
            write_marker(&approvals_marker, &approval_json);

            for (directory, store, record_count, logical_bytes, nearing_conversion) in [
                (
                    plans.path(),
                    Store::Plans,
                    count,
                    plan_json.len(),
                    plans_near,
                ),
                (approvals.path(), Store::Approvals, 1, bytes, approvals_near),
            ] {
                assert_eq!(
                    inspect_capacity(directory, store),
                    StoreCapacity::LegacyJson {
                        logical_bytes: logical_bytes as u64,
                        record_count,
                        conversion_bytes: LEGACY_JSON_BYTES,
                        conversion_records: LEGACY_RECORDS,
                        nearing_conversion,
                    }
                );
                assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
            }
            assert_eq!(fs::read(&plans_marker).unwrap(), plan_json);
            assert_eq!(fs::read(&approvals_marker).unwrap(), approval_json);
        }
    }

    #[test]
    fn capacity_distinguishes_verified_empty_unknown_and_indexed_layouts() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("approvals.json");
        let db = directory.path().join("approvals.sqlite3");
        let inspect = || inspect_capacity(directory.path(), Store::Approvals);
        assert_eq!(inspect(), StoreCapacity::Empty);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
        assert_eq!(
            inspect_capacity(&directory.path().join("missing"), Store::Approvals),
            StoreCapacity::Unknown
        );
        assert!(!directory.path().join("missing").exists());

        fs::create_dir(&marker).unwrap();
        assert_eq!(inspect(), StoreCapacity::Unknown);
        fs::remove_dir(&marker).unwrap();
        write_marker(&marker, br#"{"schema_version":3,"approvals":[]}"#);
        assert_eq!(inspect(), StoreCapacity::Unknown);
        write_marker(&marker, br#"{"schema_version":1,"approvals":[]}"#);
        fs::set_permissions(&marker, fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(inspect(), StoreCapacity::Unknown);
        fs::remove_file(&marker).unwrap();
        write_marker(&marker, SQLITE_MARKER);
        assert_eq!(inspect(), StoreCapacity::Unknown);
        fs::write(&db, [0; 4096]).unwrap();
        assert_eq!(inspect(), StoreCapacity::IndexedSqlite);
        assert_eq!(fs::read(&marker).unwrap(), SQLITE_MARKER);
        assert_eq!(fs::read(&db).unwrap(), [0; 4096]);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
    }

    #[test]
    fn legacy_threshold_and_indexed_companions_are_observed_without_changes() {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("plans.json");
        let plans: Vec<_> = (0..LEGACY_RECORDS).flat_map(|n| {
            (1..=2).map(move |revision| serde_json::json!({"plan_id": format!("plan-{n}"), "revision": revision}))
        }).collect();
        let original =
            serde_json::to_vec(&serde_json::json!({"schema_version": 1, "revisions": plans}))
                .unwrap();
        fs::write(&marker, &original).unwrap();
        fs::set_permissions(&marker, fs::Permissions::from_mode(0o600)).unwrap();
        let legacy =
            serde_json::to_value(inspect(directory.path(), Store::Plans).unwrap()).unwrap();
        assert_eq!(legacy["format"], "legacy_json");
        assert_eq!(legacy["record_count"], LEGACY_RECORDS);
        assert_eq!(legacy["conversion_threshold_reached"], true);
        assert_eq!(fs::read(&marker).unwrap(), original);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);

        fs::write(&marker, SQLITE_MARKER).unwrap();
        assert!(matches!(
            inspect(directory.path(), Store::Plans).unwrap(),
            StorageInventory::Uncertain { .. }
        ));
        let db = directory.path().join("plans.sqlite3");
        fs::write(&db, [0; 4096]).unwrap();
        let indexed =
            serde_json::to_value(inspect(directory.path(), Store::Plans).unwrap()).unwrap();
        assert_eq!(indexed["format"], "indexed_sqlite");
        assert_eq!(indexed["companion_bytes"]["plans.sqlite3"], 4096);
        assert!(indexed.get("conversion_records").is_none());
        assert_eq!(fs::read(&marker).unwrap(), SQLITE_MARKER);
        assert_eq!(fs::read(&db).unwrap(), [0; 4096]);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 2);
    }
}
