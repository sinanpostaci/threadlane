use std::fs::{self, File, Metadata, OpenOptions};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use threadlane_core::client_conversations::{
    valid_antigravity_conversation, AntigravityConversationKey,
};

use super::antigravity_identity::{unverified, AppHostProcessProof, ProjectPin};
use crate::descriptor::{validate_lazy_state_dir, DATABASE_FILENAME};
use crate::error::Error;

const MAX_REVOCATION_DRAIN: Duration = Duration::from_millis(400);

/// Keeps an admitted Antigravity effect ordered before competing scope revocation.
///
/// Hold it only across the immediate external operation. A supervisor RPC can
/// acquire its own short-lived fence during its serialized Core turn.
pub struct AntigravityScopeFence {
    _file: File,
}

pub(crate) struct ScopeFencePath {
    directory: PathBuf,
    file: PathBuf,
}

impl ScopeFencePath {
    pub(crate) fn new(state_dir: &Path, key: &AntigravityConversationKey) -> Result<Self, Error> {
        if key.instance.len() != 64
            || !key
                .instance
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !valid_antigravity_conversation(&key.conversation_id)
        {
            return Err(unverified());
        }
        let directory = validate_lazy_state_dir(state_dir)?;
        verify_private_directory(&directory)?;
        let mut digest = Sha256::new();
        digest.update(b"threadlane:antigravity-scope-fence:v1\0");
        digest.update(key.instance.as_bytes());
        digest.update(key.conversation_id.as_bytes());
        let file = directory.join(format!(".antigravity-scope-{:x}.lock", digest.finalize()));
        Ok(Self { directory, file })
    }

    pub(crate) fn check_unrevoked(&self) -> Result<(), Error> {
        match fs::symlink_metadata(&self.file) {
            Ok(metadata) => check_unrevoked(&metadata),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(unverified()),
        }
    }

    pub(crate) fn lock_live(&self) -> Result<AntigravityScopeFence, Error> {
        let file = self.open()?;
        FileExt::try_lock_shared(&file).map_err(|_| scope_unavailable())?;
        check_unrevoked(&file.metadata().map_err(|_| unverified())?)?;
        Ok(AntigravityScopeFence { _file: file })
    }

    /// Announces revocation before draining already admitted shared effects.
    pub(crate) fn announce_revocation(&self) -> Result<File, Error> {
        let file = self.open()?;
        // A nonempty lock file is a permanent fail-closed revocation flag.
        file.set_len(1).map_err(|_| unverified())?;
        file.sync_all().map_err(|_| unverified())?;
        File::open(&self.directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| unverified())?;
        Ok(file)
    }

    fn open(&self) -> Result<File, Error> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(&self.file)
            .map_err(|_| unverified())?;
        verify_private_file(&file.metadata().map_err(|_| unverified())?)?;
        Ok(file)
    }
}

pub(crate) async fn drain_scope_for_revocation(file: File) -> Result<AntigravityScopeFence, Error> {
    tokio::time::timeout(MAX_REVOCATION_DRAIN, async move {
        loop {
            match FileExt::try_lock_exclusive(&file) {
                Ok(()) => return Ok(AntigravityScopeFence { _file: file }),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(_) => return Err(unverified()),
            }
        }
    })
    .await
    .map_err(|_| scope_unavailable())?
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StateGeneration {
    directory: PathBuf,
    directory_id: (u64, u64),
    database_id: (u64, u64),
}

impl StateGeneration {
    pub(super) fn capture(state_dir: &Path) -> Result<Self, Error> {
        let directory = validate_lazy_state_dir(state_dir)?;
        let (directory_id, database_id) = state_generation_ids(&directory)?;
        Ok(Self {
            directory,
            directory_id,
            database_id,
        })
    }

    pub(super) fn recheck(&self) -> Result<(), Error> {
        let directory = validate_lazy_state_dir(&self.directory)?;
        if state_generation_ids(&directory)? != (self.directory_id, self.database_id) {
            return Err(unverified());
        }
        Ok(())
    }
}

/// Origin of a verified Antigravity request submitted to the separate approved host.
///
/// The host treats the wire value as a claim and independently rechecks the exact
/// frozen owner, backing store, enrollment and revocation in its mutation turn.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AntigravityHostEffectScope(Box<AntigravityHostEffectOrigin>);

// The proof is Linux-only, but the many async host reads use types that carry
// an optional proof. Keep that state pointer-sized for those existing paths.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AntigravityHostEffectOrigin {
    app: AppHostProcessProof,
    generation: StateGeneration,
    key: AntigravityConversationKey,
    binding_id: String,
}

impl std::fmt::Debug for AntigravityHostEffectScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AntigravityHostEffectScope")
    }
}

impl AntigravityHostEffectScope {
    pub(super) fn new(
        app: &AppHostProcessProof,
        generation: &StateGeneration,
        key: &AntigravityConversationKey,
        binding_id: &str,
    ) -> Self {
        Self(Box::new(AntigravityHostEffectOrigin {
            app: app.clone(),
            generation: generation.clone(),
            key: key.clone(),
            binding_id: binding_id.to_owned(),
        }))
    }

    #[cfg(test)]
    pub(crate) fn fixture_key(
        project: &Path,
        backend_pid: u32,
        conversation_id: &str,
    ) -> AntigravityConversationKey {
        let backend = super::linux::process(backend_pid).unwrap();
        let app = AppHostProcessProof::fixture_for_backend(backend).unwrap();
        let project = ProjectPin::new(project).unwrap();
        AntigravityConversationKey {
            instance: app.instance().to_owned(),
            conversation_id: conversation_id.to_owned(),
            project: project.canonical().to_owned(),
            project_fingerprint: project.fingerprint(),
        }
    }

    #[cfg(test)]
    pub(crate) fn fixture(
        state_dir: &Path,
        backend_pid: u32,
        key: &AntigravityConversationKey,
        binding_id: &str,
    ) -> Self {
        let backend = super::linux::process(backend_pid).unwrap();
        let app = AppHostProcessProof::fixture_for_backend(backend).unwrap();
        Self::new(
            &app,
            &StateGeneration::capture(state_dir).unwrap(),
            key,
            binding_id,
        )
    }

    /// Validates the launch-frozen App origin against the exact persisted approval.
    pub fn verify_approved_origin(
        &self,
        binding_id: &str,
        owner: &str,
        project: &Path,
    ) -> Result<(), Error> {
        if project != Path::new(&self.0.key.project) {
            return Err(unverified());
        }
        self.acquire_for(binding_id, owner).map(drop)
    }

    pub(crate) fn acquire(
        &self,
        owner: &crate::protocol::HostControlConfig,
    ) -> Result<AntigravityScopeFence, Error> {
        self.acquire_for(&owner.control_binding_id, &owner.thread_uuid)
    }

    fn acquire_for(&self, binding_id: &str, owner: &str) -> Result<AntigravityScopeFence, Error> {
        use threadlane_core::client_conversations::{
            antigravity_execution_owner, verify_antigravity_binding_readonly,
        };

        if binding_id != self.0.binding_id
            || antigravity_execution_owner(&self.0.binding_id).map_err(|_| unverified())? != owner
        {
            return Err(unverified());
        }
        self.0.generation.recheck()?;
        let fence = ScopeFencePath::new(&self.0.generation.directory, &self.0.key)?.lock_live()?;
        self.0.app.recheck(&self.0.key.instance)?;
        let project = ProjectPin::new(Path::new(&self.0.key.project))?;
        if project.canonical() != self.0.key.project
            || project.fingerprint() != self.0.key.project_fingerprint
        {
            return Err(unverified());
        }
        let database = self.0.generation.directory.join(DATABASE_FILENAME);
        if !verify_antigravity_binding_readonly(&database, &self.0.key, &self.0.binding_id)
            .map_err(|_| unverified())?
        {
            return Err(unverified());
        }
        self.0.generation.recheck()?;
        project.recheck()?;
        self.0.app.recheck(&self.0.key.instance)?;
        Ok(fence)
    }
}

type StateGenerationIds = ((u64, u64), (u64, u64));

fn state_generation_ids(directory: &Path) -> Result<StateGenerationIds, Error> {
    let directory_metadata = verify_private_directory(directory)?;
    let database =
        fs::symlink_metadata(directory.join(DATABASE_FILENAME)).map_err(|_| unverified())?;
    verify_private_file(&database)?;
    Ok((
        (directory_metadata.dev(), directory_metadata.ino()),
        (database.dev(), database.ino()),
    ))
}

fn verify_private_directory(path: &Path) -> Result<Metadata, Error> {
    let metadata = fs::symlink_metadata(path).map_err(|_| unverified())?;
    if !metadata.is_dir()
        || metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.mode() & 0o077 != 0
    {
        return Err(unverified());
    }
    Ok(metadata)
}

fn verify_private_file(metadata: &Metadata) -> Result<(), Error> {
    if !metadata.is_file()
        || metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.mode() & 0o077 != 0
        || metadata.nlink() != 1
    {
        return Err(unverified());
    }
    Ok(())
}

fn check_unrevoked(metadata: &Metadata) -> Result<(), Error> {
    verify_private_file(metadata)?;
    if metadata.len() != 0 {
        return Err(scope_unavailable());
    }
    Ok(())
}

fn scope_unavailable() -> Error {
    Error::Transport("Antigravity Desktop conversation scope is revoked or busy".into())
}
