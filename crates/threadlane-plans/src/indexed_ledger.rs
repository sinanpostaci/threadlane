//! Shared on-disk format and SQLite commit protocol for plan and authority ledgers.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Transaction};
use tempfile::NamedTempFile;

// Keeping a small marker at the old path lets old binaries fail closed and
// avoids opening or closing raw descriptors to SQLite's lock-bearing inode.
const INDEX_MARKER: &[u8] = b"{\"schema_version\":2,\"format\":\"sqlite\"}\n";

/// The indexed layout has its own version, independent of the legacy JSON formats.
const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
#[doc(hidden)]
pub enum LedgerError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("{0}")]
    Security(String),
    #[error("{0}")]
    Format(String),
}

/// The format observed on a single open file descriptor.
#[doc(hidden)]
pub enum LedgerFile {
    Missing,
    Legacy(File),
    Indexed,
}

impl LedgerFile {
    pub fn open(path: &Path) -> Result<Self, LedgerError> {
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        if private_metadata(path)?.is_none() {
            let db_path = database_path(path);
            let companion_exists = private_metadata(&db_path)?.is_some()
                || private_metadata(&sidecar_path(&db_path, "-journal"))?.is_some()
                || private_metadata(&sidecar_path(&db_path, "-wal"))?.is_some()
                || private_metadata(&sidecar_path(&db_path, "-shm"))?.is_some();
            if !companion_exists {
                return Ok(Self::Missing);
            }
            // A concurrent first mutation installs its empty legacy baseline before
            // publishing the companion. Recheck before treating a missing marker as damage.
            if private_metadata(path)?.is_none() {
                return Err(LedgerError::Format(
                    "indexed ledger companion exists without a ledger marker".into(),
                ));
            }
        }
        let mut file = options.open(path)?;
        // A concurrent rename may already have unlinked this open legacy snapshot.
        check_private_file(path, &file.metadata()?, true)?;
        let mut prefix = Vec::with_capacity(INDEX_MARKER.len() + 1);
        (&mut file)
            .take(INDEX_MARKER.len() as u64 + 1)
            .read_to_end(&mut prefix)?;
        if prefix == INDEX_MARKER {
            return Ok(Self::Indexed);
        }
        file.rewind()?;
        Ok(Self::Legacy(file))
    }
}

fn private_metadata(path: &Path) -> Result<Option<Metadata>, LedgerError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            check_private_file(path, &meta, false)?;
            Ok(Some(meta))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn check_private_file(
    path: &Path,
    meta: &Metadata,
    allow_unlinked: bool,
) -> Result<(), LedgerError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        // This also covers rollback journals SQLite creates beside the ledger.
        let owner = fs::metadata(path.parent().expect("ledger path has parent"))?.uid();
        if meta.permissions().mode() & 0o077 != 0
            || meta.uid() != owner
            || !(meta.nlink() == 1 || (allow_unlinked && meta.nlink() == 0))
        {
            return Err(LedgerError::Security(format!(
                "ledger file `{}` must be private, singly linked and owned by the store directory owner",
                path.display()
            )));
        }
    }
    #[cfg(not(unix))]
    let _ = allow_unlinked;
    if !meta.file_type().is_file() {
        return Err(LedgerError::Security(format!(
            "ledger file `{}` must be a regular non-symlink file",
            path.display()
        )));
    }
    Ok(())
}

/// Opens the indexed format without creating files. Read-only observers take SQLite read locks
/// and never recover a hot rollback journal. A normal writer can recover it under the store lock.
#[doc(hidden)]
pub fn open_index(
    path: &Path,
    application_id: u32,
    writable: bool,
) -> Result<Connection, LedgerError> {
    let db_path = database_path(path);
    let path = db_path.as_path();
    let meta = private_metadata(path)?
        .ok_or_else(|| LedgerError::Format("indexed ledger database is missing".into()))?;
    for suffix in ["-wal", "-shm"] {
        if private_metadata(&sidecar_path(path, suffix))?.is_some() {
            return Err(LedgerError::Format(
                "unexpected indexed ledger WAL sidecar".into(),
            ));
        }
    }
    private_metadata(&sidecar_path(path, "-journal"))?;

    let conn = connect(path, writable)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let current = private_metadata(path)?
            .ok_or_else(|| LedgerError::Format("indexed ledger disappeared".into()))?;
        if (meta.dev(), meta.ino()) != (current.dev(), current.ino()) {
            return Err(LedgerError::Security(
                "indexed ledger changed during open".into(),
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = meta;

    if !writable {
        // In WAL mode SQLite can create -wal and -shm even on a read-only connection.
        // Exclusive locking disables shared memory for this journal-mode probe. DELETE
        // databases remain readable under concurrent readers and RESERVED writers.
        conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    }
    let journal_mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if journal_mode != "delete" {
        return Err(LedgerError::Format(
            "indexed ledger must use DELETE journaling".into(),
        ));
    }
    if !writable {
        conn.pragma_update(None, "locking_mode", "NORMAL")?;
    }
    let actual_id: u32 = conn.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: u32 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if actual_id != application_id || version != SCHEMA_VERSION {
        return Err(LedgerError::Format(
            "unsupported indexed ledger format".into(),
        ));
    }
    Ok(conn)
}

fn connect(path: &Path, writable: bool) -> Result<Connection, LedgerError> {
    let access = if writable {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let conn = Connection::open_with_flags(
        path,
        access | OpenFlags::SQLITE_OPEN_NO_MUTEX | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "trusted_schema", "OFF")?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    if writable {
        conn.pragma_update(None, "synchronous", "EXTRA")?;
    }
    Ok(conn)
}

fn database_path(marker_path: &Path) -> PathBuf {
    marker_path.with_extension("sqlite3")
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut path = db_path.as_os_str().to_os_string();
    path.push(suffix);
    path.into()
}

/// Commits the database before atomically replacing the legacy file with the marker.
/// Callers hold the original writer lock. Readers ignore unpublished databases, and
/// an older binary which subsequently opens the original path cannot parse the marker
/// as a legacy ledger.
#[doc(hidden)]
pub fn migrate<E>(
    path: &Path,
    application_id: u32,
    schema: &str,
    empty_legacy: &[u8],
    populate: impl FnOnce(&Transaction<'_>) -> Result<(), E>,
) -> Result<(), E>
where
    E: From<LedgerError>,
{
    let first_write = match LedgerFile::open(path)? {
        LedgerFile::Missing => true,
        LedgerFile::Legacy(_) => false,
        LedgerFile::Indexed => {
            return Err(LedgerError::Format("ledger is already indexed".into()).into());
        }
    };
    let db_path = database_path(path);
    for suffix in ["-wal", "-shm", "-journal"] {
        if private_metadata(&sidecar_path(&db_path, suffix))?.is_some() {
            return Err(LedgerError::Format("unexpected unpublished ledger sidecar".into()).into());
        }
    }
    if private_metadata(&db_path)?.is_some() {
        // A previous conversion can have stopped before publishing the marker.
        // Verify the file is ours, then rebuild from the authoritative legacy state.
        open_index(path, application_id, false)?;
    }
    let stage = stage_database(&db_path, application_id, schema, populate)?;
    if first_write {
        // Even an oversized first mutation has a complete old snapshot until
        // the marker commits. Never leave an ambiguous DB without a ledger file.
        write_legacy(path, empty_legacy)?;
    }
    publish_staged(stage, &db_path)?;
    write_legacy(path, INDEX_MARKER)?;
    Ok(())
}

fn stage_database<E>(
    path: &Path,
    application_id: u32,
    schema: &str,
    populate: impl FnOnce(&Transaction<'_>) -> Result<(), E>,
) -> Result<NamedTempFile, E>
where
    E: From<LedgerError>,
{
    let stage = staged_file(path)?;
    {
        let mut conn = connect(stage.path(), true)?;
        let tx = conn.transaction().map_err(LedgerError::from)?;
        tx.pragma_update(None, "application_id", application_id)
            .map_err(LedgerError::from)?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .map_err(LedgerError::from)?;
        tx.execute_batch(schema).map_err(LedgerError::from)?;
        populate(&tx)?;
        tx.commit().map_err(LedgerError::from)?;
        conn.close().map_err(|(_, err)| LedgerError::from(err))?;
    }
    Ok(stage)
}

/// Atomically writes a JSON ledger or publishes its indexed format marker.
#[doc(hidden)]
pub fn write_legacy(path: &Path, bytes: &[u8]) -> Result<(), LedgerError> {
    let mut stage = staged_file(path)?;
    stage.write_all(bytes)?;
    publish_staged(stage, path)
}

fn staged_file(path: &Path) -> Result<NamedTempFile, LedgerError> {
    let dir = path.parent().expect("ledger path has parent");
    let stage = tempfile::Builder::new()
        .prefix(".threadlane-ledger-")
        .tempfile_in(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        stage
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(stage)
}

fn publish_staged(stage: NamedTempFile, path: &Path) -> Result<(), LedgerError> {
    stage.as_file().sync_all()?;
    // Keep corruption and unexpected file types intact even on a mutation path.
    private_metadata(path)?;
    stage.persist(path).map_err(|err| err.error)?;
    File::open(path.parent().expect("ledger path has parent"))?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const APP: u32 = u32::from_be_bytes(*b"TEST");
    const SCHEMA: &str = "CREATE TABLE items (name TEXT NOT NULL) STRICT;";
    const EMPTY: &[u8] = br#"{"schema_version":1,"revisions":[]}"#;

    #[test]
    fn unpublished_database_is_ignored_and_rebuilt_after_interrupted_conversion() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plans.json");
        let db_path = database_path(&path);
        write_legacy(&path, EMPTY).unwrap();

        let failed = migrate(&path, APP, SCHEMA, EMPTY, |tx| {
            tx.execute("INSERT INTO items VALUES ('rolled-back')", [])?;
            Err::<(), LedgerError>(LedgerError::Format("injected error before commit".into()))
        });
        assert!(failed.is_err());
        assert_eq!(fs::read(&path).unwrap(), EMPTY);
        assert!(!db_path.exists());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

        // Simulate interruption after the durable database rename but before publishing the marker.
        let stage = stage_database(&db_path, APP, SCHEMA, |tx| {
            tx.execute("INSERT INTO items VALUES ('unpublished')", [])?;
            Ok::<_, LedgerError>(())
        })
        .unwrap();
        publish_staged(stage, &db_path).unwrap();
        let LedgerFile::Legacy(mut reader) = LedgerFile::open(&path).unwrap() else {
            panic!("an unpublished database must leave the old format readable");
        };
        let old_write = br#"{"schema_version":1,"revisions":[{"plan_id":"new-from-old-binary"}]}"#;
        write_legacy(&path, old_write).unwrap();
        assert!(matches!(
            LedgerFile::open(&path).unwrap(),
            LedgerFile::Legacy(_)
        ));

        migrate(&path, APP, SCHEMA, EMPTY, |tx| {
            assert_eq!(fs::read(&path).unwrap(), old_write);
            tx.execute("INSERT INTO items VALUES ('reconciled')", [])?;
            Ok::<_, LedgerError>(())
        })
        .unwrap();
        let mut original_snapshot = Vec::new();
        reader.read_to_end(&mut original_snapshot).unwrap();
        assert_eq!(original_snapshot, EMPTY);
        assert_eq!(fs::read(&path).unwrap(), INDEX_MARKER);
        assert!(matches!(
            LedgerFile::open(&path).unwrap(),
            LedgerFile::Indexed
        ));
        let conn = open_index(&path, APP, false).unwrap();
        let rows: Vec<String> = conn
            .prepare("SELECT name FROM items")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows, vec!["reconciled"]);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn missing_marker_with_companion_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plans.json");
        let db_path = database_path(&path);
        migrate(&path, APP, SCHEMA, EMPTY, |_| Ok::<_, LedgerError>(())).unwrap();
        let before = fs::read(&db_path).unwrap();
        fs::remove_file(&path).unwrap();
        assert!(matches!(
            LedgerFile::open(&path),
            Err(LedgerError::Format(_))
        ));
        let result = migrate(&path, APP, SCHEMA, EMPTY, |_| -> Result<(), LedgerError> {
            panic!("must not stage a replacement for a missing marker");
        });
        assert!(matches!(result, Err(LedgerError::Format(_))));
        assert!(!path.exists());
        assert_eq!(fs::read(&db_path).unwrap(), before);

        fs::rename(&db_path, sidecar_path(&db_path, "-journal")).unwrap();
        assert!(matches!(
            LedgerFile::open(&path),
            Err(LedgerError::Format(_))
        ));
    }

    #[test]
    fn readonly_probe_refuses_wal_without_creating_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plans.json");
        let db_path = database_path(&path);
        migrate(&path, APP, SCHEMA, EMPTY, |_| Ok::<_, LedgerError>(())).unwrap();
        {
            let conn = connect(&db_path, true).unwrap();
            let mode: String = conn
                .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
                .unwrap();
            assert_eq!(mode, "wal");
        }
        let before = fs::read(&db_path).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        assert!(open_index(&path, APP, false).is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        assert_eq!(fs::read(&db_path).unwrap(), before);
    }

    #[cfg(unix)]
    #[test]
    fn indexed_reader_only_observes_committed_rows_during_a_private_write() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plans.json");
        let db_path = database_path(&path);
        migrate(&path, APP, SCHEMA, EMPTY, |tx| {
            tx.execute("INSERT INTO items VALUES ('committed')", [])?;
            Ok::<_, LedgerError>(())
        })
        .unwrap();
        let mut writer = open_index(&path, APP, true).unwrap();
        let tx = writer.transaction().unwrap();
        tx.execute("UPDATE items SET name = 'pending'", []).unwrap();
        let journal = sidecar_path(&db_path, "-journal");
        assert_eq!(
            fs::metadata(&journal).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let reader = open_index(&path, APP, false).unwrap();
        let before: String = reader
            .query_row("SELECT name FROM items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(before, "committed");
        tx.commit().unwrap();
        let after: String = reader
            .query_row("SELECT name FROM items", [], |row| row.get(0))
            .unwrap();
        assert_eq!(after, "pending");
        assert!(!journal.exists());
    }

    #[cfg(unix)]
    #[test]
    fn indexed_read_and_write_refuse_untrusted_sidecars() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("approvals.json");
        let db_path = database_path(&path);
        migrate(&path, APP, SCHEMA, EMPTY, |_| Ok::<_, LedgerError>(())).unwrap();
        let bad = dir.path().join("approval-journal-target");
        fs::write(&bad, b"must stay untouched").unwrap();
        let journal = sidecar_path(&db_path, "-journal");
        symlink(&bad, &journal).unwrap();
        assert!(matches!(
            open_index(&path, APP, false),
            Err(LedgerError::Security(_))
        ));
        assert!(matches!(
            open_index(&path, APP, true),
            Err(LedgerError::Security(_))
        ));
        assert_eq!(fs::read(&bad).unwrap(), b"must stay untouched");
        fs::remove_file(journal).unwrap();

        let original_db = dir.path().join("private-original-db");
        fs::rename(&db_path, &original_db).unwrap();
        symlink(&original_db, &db_path).unwrap();
        assert!(matches!(
            open_index(&path, APP, false),
            Err(LedgerError::Security(_))
        ));
        assert!(matches!(
            open_index(&path, APP, true),
            Err(LedgerError::Security(_))
        ));
    }
}
