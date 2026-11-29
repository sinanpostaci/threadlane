//! Private, explicitly selected copies of receipt and delivery bytes.

#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::fs_safety::{validate_absolute_no_symlink_components, validate_existing_canonical_dir};
use crate::git::{current_euid, open_existing_private_lock_file, validate_sha256_hex_digest};
use crate::spec::validate_repo_relative_path;
use crate::WorkerError;

const MAGIC: &[u8] = b"ThreadlaneEvidence\x01";
const MAX_HEADER: usize = 256 * 1024;
const MAX_ENTRIES: usize = 256;
const MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// A path and a SHA-256 obtained from the original verified receipt or file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidencePin {
    /// Path relative to the explicit source root, for archive entries.
    pub path: String,
    /// SHA-256 of the original bytes.
    pub sha256: String,
}

impl FromStr for EvidencePin {
    type Err = WorkerError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (path, sha256) = value
            .rsplit_once('=')
            .ok_or_else(|| invalid("expected PATH=SHA256"))?;
        Ok(Self {
            path: path.into(),
            sha256: validate_sha256_hex_digest(sha256, "evidence pin")?,
        })
    }
}

/// SHA-256 and entry metadata for an archive verified against a known digest.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct EvidenceArchiveReport {
    /// Actual SHA-256 of the complete archive.
    pub archive_sha256: String,
    /// Original receipt and selected file identities contained in the archive.
    pub evidence: ArchivedEvidence,
    /// Fresh private directory containing restored files, if requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restored_to: Option<PathBuf>,
}

/// Exact pathname, byte count and digest recorded for each selected entry.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedEvidence {
    /// Original receipt.
    pub receipt: ArchivedFile,
    /// Selected delivery, manifest or supporting files.
    pub files: Vec<ArchivedFile>,
}

/// Byte identity of one archived entry.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedFile {
    /// Relative path inside the restore directory.
    pub path: String,
    /// Exact byte length.
    pub bytes: u64,
    /// SHA-256 of the original file contents.
    pub sha256: String,
    /// Whether any execute bit was set on the original file.
    pub executable: bool,
}

impl ArchivedEvidence {
    fn entries(&self) -> impl Iterator<Item = &ArchivedFile> {
        std::iter::once(&self.receipt).chain(&self.files)
    }

    fn validate(&self) -> Result<(), WorkerError> {
        if self.files.is_empty() || self.files.len() >= MAX_ENTRIES {
            return Err(invalid(
                "archive must include a receipt and 1 to 255 evidence files",
            ));
        }
        let mut names = BTreeSet::new();
        let mut bytes = 0u64;
        for entry in self.entries() {
            validate_repo_relative_path(&entry.path, "archived file path")?;
            // Comparing raw names is safe only with a canonical slash-delimited representation.
            if entry
                .path
                .split('/')
                .any(|part| part.is_empty() || matches!(part, "." | ".."))
            {
                return Err(invalid(
                    "archive entries must have canonical relative paths",
                ));
            }
            if validate_sha256_hex_digest(&entry.sha256, "file digest")? != entry.sha256
                || !names.insert(Path::new(&entry.path))
            {
                return Err(invalid(
                    "archive has a noncanonical digest or duplicate entry",
                ));
            }
            bytes = bytes.saturating_add(entry.bytes);
        }
        if bytes > MAX_BYTES
            || names
                .iter()
                .any(|name| name.ancestors().skip(1).any(|p| names.contains(p)))
        {
            return Err(invalid(
                "archive exceeds its byte limit or uses a file as a directory",
            ));
        }
        Ok(())
    }
}

fn invalid(detail: &str) -> WorkerError {
    WorkerError::InvalidSpec(detail.into())
}

fn existing_private_directory(path: &Path) -> Result<PathBuf, WorkerError> {
    let canonical = validate_existing_canonical_dir(path, "private archive parent")?;
    let metadata = fs::symlink_metadata(&canonical)?;
    if !metadata.is_dir() || metadata.mode() & 0o7777 != 0o700 || metadata.uid() != current_euid() {
        return Err(invalid(
            "archive parent must be an existing 0700 directory owned by the caller",
        ));
    }
    Ok(canonical)
}

fn pin_metadata(root: &Path, pin: &EvidencePin) -> Result<ArchivedFile, WorkerError> {
    validate_repo_relative_path(&pin.path, "archive source path")?;
    let path =
        validate_absolute_no_symlink_components(&root.join(&pin.path), "archive source file")?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(invalid("archive source must be an ordinary file"));
    }
    Ok(ArchivedFile {
        path: pin.path.clone(),
        bytes: metadata.len(),
        sha256: validate_sha256_hex_digest(&pin.sha256, "file digest")?,
        executable: metadata.permissions().mode() & 0o111 != 0,
    })
}

/// Creates a private immutable-by-convention archive containing just the pinned input files.
/// Publication is atomic and replay accepts only an identical existing archive.
pub fn create_evidence_archive(
    source_root: &Path,
    archive: &Path,
    receipt: &EvidencePin,
    files: &[EvidencePin],
) -> Result<EvidenceArchiveReport, WorkerError> {
    let root = validate_existing_canonical_dir(source_root, "archive source root")?;
    let checked_archive = validate_absolute_no_symlink_components(archive, "archive destination")?;
    let parent = existing_private_directory(
        checked_archive
            .parent()
            .ok_or_else(|| invalid("archive path must have a parent"))?,
    )?;
    if parent.starts_with(&root) {
        return Err(invalid(
            "archive destination must be outside the source root",
        ));
    }
    if files.is_empty() || files.len() >= MAX_ENTRIES {
        return Err(invalid(
            "archive must include a receipt and 1 to 255 evidence files",
        ));
    }
    let mut files = files
        .iter()
        .map(|pin| pin_metadata(&root, pin))
        .collect::<Result<Vec<_>, _>>()?;
    files.sort_unstable_by(|left, right| left.path.cmp(&right.path));
    let evidence = ArchivedEvidence {
        receipt: pin_metadata(&root, receipt)?,
        files,
    };
    evidence.validate()?;
    let header = serde_json::to_vec(&evidence)?;
    if header.len() > MAX_HEADER {
        return Err(invalid("archive manifest exceeds its byte limit"));
    }
    let mut temp = tempfile::Builder::new()
        .prefix(".threadlane-evidence-")
        .permissions(fs::Permissions::from_mode(0o600))
        .tempfile_in(&parent)?;
    temp.write_all(MAGIC)?;
    temp.write_all(&(header.len() as u32).to_be_bytes())?;
    temp.write_all(&header)?;
    for entry in evidence.entries() {
        let path = validate_absolute_no_symlink_components(
            &root.join(&entry.path),
            "archive source file",
        )?;
        let mut source = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = source.metadata()?;
        if !metadata.is_file()
            || metadata.len() != entry.bytes
            || (metadata.permissions().mode() & 0o111 != 0) != entry.executable
        {
            return Err(invalid(
                "archive source type, size or executable mode changed",
            ));
        }
        transfer_entry(&mut source, &mut temp, entry)?;
        if source.read(&mut [0])? != 0 {
            return Err(invalid("archive source grew during the read"));
        }
    }
    temp.as_file().sync_all()?;
    temp.rewind()?;
    let report = read_archive(temp.as_file_mut(), None, None)?;
    match temp.persist_noclobber(&checked_archive) {
        Ok(_) => File::open(&parent)?.sync_all()?,
        Err(err) if err.error.kind() == io::ErrorKind::AlreadyExists => {
            verify_evidence_archive(&checked_archive, &report.archive_sha256)?;
            File::open(&parent)?.sync_all()?;
        }
        Err(err) => return Err(err.error.into()),
    }
    Ok(report)
}

/// Verifies every selected file and the complete archive digest without writing any files.
pub fn verify_evidence_archive(
    archive: &Path,
    expected_sha256: &str,
) -> Result<EvidenceArchiveReport, WorkerError> {
    let mut file = open_archive(archive)?;
    read_archive(&mut file, Some(expected_sha256), None)
}

/// Restores to a new private directory below restore_root. The original source root is never opened.
pub fn restore_evidence_archive(
    archive: &Path,
    expected_sha256: &str,
    restore_root: &Path,
) -> Result<EvidenceArchiveReport, WorkerError> {
    let root = existing_private_directory(restore_root)?;
    let mut file = open_archive(archive)?;
    let temp = tempfile::Builder::new()
        .prefix("threadlane-restored-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(&root)?;
    let mut report = read_archive(&mut file, Some(expected_sha256), Some(temp.path()))?;
    File::open(&root)?.sync_all()?;
    report.restored_to = Some(temp.keep());
    Ok(report)
}

fn open_archive(path: &Path) -> Result<File, WorkerError> {
    existing_private_directory(
        path.parent()
            .ok_or_else(|| invalid("archive path must have a parent"))?,
    )?;
    open_existing_private_lock_file(path, "evidence archive")?
        .ok_or_else(|| invalid("evidence archive is missing"))
}

fn read_archive(
    file: &mut File,
    expected: Option<&str>,
    destination: Option<&Path>,
) -> Result<EvidenceArchiveReport, WorkerError> {
    let expected = expected
        .map(|sha| validate_sha256_hex_digest(sha, "archive digest"))
        .transpose()?;
    let mut source = HashReader {
        reader: BufReader::new(file),
        digest: Sha256::new(),
    };
    let mut magic = [0; MAGIC.len()];
    source.read_exact(&mut magic)?;
    if magic != MAGIC {
        return Err(invalid("invalid evidence archive header"));
    }
    let mut len = [0; 4];
    source.read_exact(&mut len)?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_HEADER {
        return Err(invalid("archive manifest exceeds its byte limit"));
    }
    let mut header = vec![0; len];
    source.read_exact(&mut header)?;
    let evidence: ArchivedEvidence = serde_json::from_slice(&header)?;
    evidence.validate()?;
    for entry in evidence.entries() {
        if let Some(root) = destination {
            let path = root.join(&entry.path);
            let parent = path.parent().expect("validated relative archive entry");
            let parent = crate::ensure_private_dir(parent, "restored evidence directory")?;
            let mode = if entry.executable { 0o700 } else { 0o600 };
            let mut output = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(mode)
                .open(path)?;
            transfer_entry(&mut source, &mut output, entry)?;
            output.sync_all()?;
            for ancestor in parent.ancestors().take_while(|path| path.starts_with(root)) {
                File::open(ancestor)?.sync_all()?;
            }
        } else {
            transfer_entry(&mut source, &mut io::sink(), entry)?;
        }
    }
    if source.read(&mut [0])? != 0 {
        return Err(invalid("archive has trailing bytes"));
    }
    let archive_sha256 = format!("{:x}", source.digest.finalize());
    if expected.as_ref().is_some_and(|sha| sha != &archive_sha256) {
        return Err(invalid("archive digest does not match the pinned digest"));
    }
    Ok(EvidenceArchiveReport {
        archive_sha256,
        evidence,
        restored_to: None,
    })
}

fn transfer_entry(
    reader: &mut impl Read,
    writer: &mut impl Write,
    entry: &ArchivedFile,
) -> Result<(), WorkerError> {
    let mut source = HashReader {
        reader: reader.take(entry.bytes),
        digest: Sha256::new(),
    };
    if io::copy(&mut source, writer)? != entry.bytes
        || format!("{:x}", source.digest.finalize()) != entry.sha256
    {
        return Err(invalid(
            "archive entry does not match its pinned size and digest",
        ));
    }
    Ok(())
}

struct HashReader<R> {
    reader: R,
    digest: Sha256,
}

impl<R: Read> Read for HashReader<R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let size = self.reader.read(bytes)?;
        self.digest.update(&bytes[..size]);
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    #[test]
    fn archive_replay_is_bound_to_exact_bytes_and_restore_failure_leaves_no_output() {
        let source = tempfile::tempdir().unwrap();
        let private = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let restore = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let archive = private.path().join("archive.tla");
        let receipt = EvidencePin {
            path: "receipt.json".into(),
            sha256: digest(b"{\"receipt\":1}"),
        };
        let output = EvidencePin {
            path: "file.bin".into(),
            sha256: digest(&[0, 255, 128]),
        };
        fs::write(source.path().join(&receipt.path), b"{\"receipt\":1}").unwrap();
        fs::write(source.path().join(&output.path), [0, 255, 128]).unwrap();
        let create = || {
            create_evidence_archive(
                source.path(),
                &archive,
                &receipt,
                std::slice::from_ref(&output),
            )
        };
        let original = create().expect("publish archive");
        assert_eq!(create().unwrap(), original);

        fs::write(source.path().join(&output.path), [0, 255, 129]).unwrap();
        assert!(
            create().is_err(),
            "equal-size edits must fail their evidence pin"
        );
        assert_eq!(
            verify_evidence_archive(&archive, &original.archive_sha256).unwrap(),
            original
        );
        assert!(restore_evidence_archive(&archive, &"0".repeat(64), restore.path()).is_err());
        assert_eq!(fs::read_dir(restore.path()).unwrap().count(), 0);

        let mut corrupted = fs::read(&archive).unwrap();
        *corrupted.last_mut().unwrap() ^= 1;
        fs::write(&archive, corrupted).unwrap();
        assert!(
            restore_evidence_archive(&archive, &original.archive_sha256, restore.path()).is_err()
        );
        assert_eq!(fs::read_dir(restore.path()).unwrap().count(), 0);
    }
}
