//! Size-only observation of local plan and approval stores.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{ErrorKind, Read};
use std::path::Path;

use serde::Serialize;
use serde_json::Value;

use crate::{open_existing_private_lock_file, validate_existing_canonical_dir, WorkerError};

// On-disk compatibility bounds for schema 1. Schema 2 names its SQLite companion
// and has no store-wide plan or approval count or byte threshold.
const LEGACY_JSON_BYTES: u64 = 1_048_576;
const LEGACY_RECORDS: usize = 256;
const SQLITE_MARKER: &[u8] = b"{\"schema_version\":2,\"format\":\"sqlite\"}\n";

#[derive(Clone, Copy)]
pub(crate) enum Store {
    Plans,
    Approvals,
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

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
