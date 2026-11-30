use std::collections::BTreeSet;
use std::fs::{self, File, Metadata};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::linux::{self, Process};
use super::{canonical_absolute, canonical_project};
use crate::error::Error;

pub(super) const APP_VERSION: &str = "2.35.2";
const APP_EXECUTABLE_HASH: &str =
    "3694f46afe9552003a355c1f01a94af57249930c4a0812afb555b650ea9c9954";
const APP_ASAR_HASH: &str = "e057115571cf5085406d20f2427a5afac272b712ec84332c7157da0113d4b2d0";
const APP_BACKEND_HASH: &str = "3fb3d3082b6fa42cbdd13d055bfc73d099426bd523395cb38cbba4ed21089902";
const MAX_APP_THREADS: usize = 512;
const MAX_THREAD_CHILDREN_BYTES: usize = 4096;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileIdentity {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl From<Metadata> for FileIdentity {
    fn from(metadata: Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FilePin {
    path: PathBuf,
    identity: FileIdentity,
}

impl FilePin {
    fn prove_file(path: PathBuf, size: u64, hash: &str) -> Result<Self, Error> {
        let mut file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(&path)
            .map_err(unverified_io)?;
        let before = file.metadata().map_err(unverified_io)?;
        if !before.is_file() || before.len() != size {
            return Err(unverified());
        }
        let identity = FileIdentity::from(before);
        let mut digest = Sha256::new();
        let mut bounded_file = (&mut file).take(size + 1);
        if io::copy(&mut bounded_file, &mut digest).map_err(unverified_io)? != size
            || format!("{:x}", digest.finalize()) != hash
            || FileIdentity::from(file.metadata().map_err(unverified_io)?) != identity
        {
            return Err(unverified());
        }
        let pin = Self { path, identity };
        pin.recheck_path()?;
        Ok(pin)
    }

    fn recheck_path(&self) -> Result<(), Error> {
        if FileIdentity::from(fs::metadata(&self.path).map_err(unverified_io)?) != self.identity {
            return Err(unverified());
        }
        Ok(())
    }

    fn recheck_process(&self, process: Process) -> Result<(), Error> {
        if linux::process(process.pid)? != process || linux::executable(process.pid)? != self.path {
            return Err(unverified());
        }
        let executable = format!("/proc/{}/exe", process.pid);
        if FileIdentity::from(fs::metadata(executable).map_err(unverified_io)?) != self.identity {
            return Err(unverified());
        }
        self.recheck_path()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AppBuild {
    desktop: FilePin,
    backend: FilePin,
    resources: FilePin,
}

impl AppBuild {
    fn load(executable: &Path, app: Process, backend: Option<Process>) -> Result<Self, Error> {
        let desktop = canonical_absolute(executable)?;
        if desktop.file_name().and_then(|name| name.to_str()) != Some("antigravity")
            || linux::executable(app.pid)? != desktop
        {
            return Err(unverified());
        }
        let resources = desktop.parent().ok_or_else(unverified)?.join("resources");
        let backend_path = resources.join("bin/language_server");
        if let Some(backend) = backend {
            if linux::executable(backend.pid)? != backend_path {
                return Err(unverified());
            }
        }
        Ok(Self {
            resources: FilePin::prove_file(resources.join("app.asar"), 6_729_546, APP_ASAR_HASH)?,
            desktop: FilePin::prove_file(desktop, 230_010_200, APP_EXECUTABLE_HASH)?,
            backend: FilePin::prove_file(backend_path, 230_024_976, APP_BACKEND_HASH)?,
        })
    }

    fn only_backend_child(&self, app: Process) -> Result<Process, Error> {
        let tasks = fs::read_dir(format!("/proc/{}/task", app.pid)).map_err(unverified_io)?;
        let mut children = BTreeSet::new();
        for (index, task) in tasks.enumerate() {
            if index >= MAX_APP_THREADS {
                return Err(unverified());
            }
            let path = task.map_err(unverified_io)?.path().join("children");
            let file = match File::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(unverified_io(error)),
            };
            let mut list = String::new();
            file.take(MAX_THREAD_CHILDREN_BYTES as u64 + 1)
                .read_to_string(&mut list)
                .map_err(unverified_io)?;
            if list.len() > MAX_THREAD_CHILDREN_BYTES {
                return Err(unverified());
            }
            for child in list.split_ascii_whitespace() {
                children.insert(child.parse::<u32>().map_err(|_| unverified())?);
            }
        }
        let mut matches = children.into_iter().filter_map(|pid| {
            if linux::executable(pid).ok()? != self.backend.path {
                return None;
            }
            linux::process(pid)
                .ok()
                .filter(|child| child.parent == app.pid)
        });
        match (matches.next(), matches.next()) {
            (Some(child), None) => Ok(child),
            _ => Err(unverified()),
        }
    }
}

/// Kernel identities of the exact running App, backend and caller in this boot.
#[derive(Clone)]
pub(super) struct AppProof {
    host: AppHostProcessProof,
    origin: Option<Process>,
}

/// Kernel evidence frozen into the approved host origin.
///
/// The App and backend must be live when the host admits the effect. An MCP bridge child can be
/// rediscovered within that same App instance without changing the frozen origin.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AppHostProcessProof {
    build: AppBuild,
    app: Process,
    backend: Process,
    boot: String,
    pid_namespace: PathBuf,
    instance: String,
}

impl std::fmt::Debug for AppHostProcessProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AppHostProcessProof")
    }
}

impl AppHostProcessProof {
    fn new(build: AppBuild, app: Process, backend: Process) -> Result<Self, Error> {
        let boot = linux::boot_id()?;
        let instance = instance_digest(&build.desktop.path, app, backend, &boot);
        Ok(Self {
            build,
            app,
            backend,
            boot,
            pid_namespace: pid_namespace()?,
            instance,
        })
    }

    pub(super) fn instance(&self) -> &str {
        &self.instance
    }

    pub(super) fn recheck(&self, expected_instance: &str) -> Result<(), Error> {
        if self.instance != expected_instance
            || instance_digest(&self.build.desktop.path, self.app, self.backend, &self.boot)
                != expected_instance
            || linux::boot_id()? != self.boot
            || pid_namespace()? != self.pid_namespace
            || self.backend.parent != self.app.pid
        {
            return Err(unverified());
        }
        self.build.desktop.recheck_process(self.app)?;
        self.build.backend.recheck_process(self.backend)?;
        self.build.resources.recheck_path()
    }

    #[cfg(test)]
    pub(super) fn fixture_for_backend(backend: Process) -> Result<Self, Error> {
        let app = linux::process(backend.parent)?;
        let build = fixture_build(app, backend)?;
        Self::new(build, app, backend)
    }
}

fn instance_digest(executable: &Path, app: Process, backend: Process, boot: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"threadlane:antigravity-desktop:2.35.2\0");
    hash.update(boot.as_bytes());
    for process in [app, backend] {
        hash.update(process.pid.to_be_bytes());
        hash.update(process.start_ticks.to_be_bytes());
    }
    hash.update(executable.as_os_str().as_encoded_bytes());
    format!("{:x}", hash.finalize())
}

fn pid_namespace() -> Result<PathBuf, Error> {
    fs::read_link("/proc/self/ns/pid").map_err(unverified_io)
}

impl AppProof {
    pub(super) fn from_operator(executable: &Path, app_pid: u32) -> Result<Self, Error> {
        let app = linux::process(app_pid)?;
        let build = AppBuild::load(executable, app, None)?;
        build.desktop.recheck_process(app)?;
        let backend = build.only_backend_child(app)?;
        Self::new(build, app, backend, None)
    }

    pub(super) fn from_backend_child(executable: &Path, child: Process) -> Result<Self, Error> {
        let backend = linux::process(child.parent)?;
        let app = linux::process(backend.parent)?;
        let build = AppBuild::load(executable, app, Some(backend))?;
        Self::new(build, app, backend, Some(child))
    }

    fn new(
        build: AppBuild,
        app: Process,
        backend: Process,
        origin: Option<Process>,
    ) -> Result<Self, Error> {
        let proof = Self {
            host: AppHostProcessProof::new(build, app, backend)?,
            origin,
        };
        proof.recheck()?;
        Ok(proof)
    }

    pub(super) fn instance(&self) -> &str {
        self.host_process_proof().instance()
    }

    pub(super) fn host_process_proof(&self) -> &AppHostProcessProof {
        &self.host
    }

    pub(super) fn recheck(&self) -> Result<(), Error> {
        self.host.recheck(self.instance())?;
        if let Some(origin) = self.origin {
            if origin.parent != self.host.backend.pid || linux::process(origin.pid)? != origin {
                return Err(unverified());
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn fixture_for_mcp_child(child: Process) -> Result<Self, Error> {
        let backend = linux::process(child.parent)?;
        let app = linux::process(backend.parent)?;
        let build = fixture_build(app, backend)?;
        Self::new(build, app, backend, Some(child))
    }
}

#[cfg(test)]
fn fixture_build(app: Process, backend: Process) -> Result<AppBuild, Error> {
    fn process_file(process: Process) -> Result<FilePin, Error> {
        let path = linux::executable(process.pid)?;
        let identity = fs::metadata(&path).map_err(unverified_io)?.into();
        Ok(FilePin { path, identity })
    }

    let desktop = process_file(app)?;
    Ok(AppBuild {
        resources: desktop.clone(),
        desktop,
        backend: process_file(backend)?,
    })
}

#[derive(Clone)]
pub(super) struct ProjectPin {
    canonical: String,
    device: u64,
    inode: u64,
}

impl ProjectPin {
    pub(super) fn new(project: &Path) -> Result<Self, Error> {
        let canonical = canonical_project(project)?;
        let metadata = fs::metadata(&canonical).map_err(unverified_io)?;
        Ok(Self {
            canonical,
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    pub(super) fn canonical(&self) -> &str {
        &self.canonical
    }

    pub(super) fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"threadlane:antigravity-project:v1\0");
        hash.update(self.device.to_be_bytes());
        hash.update(self.inode.to_be_bytes());
        format!("{:x}", hash.finalize())
    }

    pub(super) fn recheck(&self) -> Result<(), Error> {
        let project = Path::new(&self.canonical);
        let current = fs::metadata(project).map_err(unverified_io)?;
        if !current.is_dir()
            || (current.dev(), current.ino()) != (self.device, self.inode)
            || canonical_project(project)? != self.canonical
        {
            return Err(unverified());
        }
        Ok(())
    }
}

pub(super) fn unverified() -> Error {
    Error::Transport("pinned Antigravity Desktop conversation source could not be verified".into())
}

fn unverified_io(_: io::Error) -> Error {
    unverified()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_host_process_proof_refuses_a_dead_or_different_backend() {
        let mut backend = std::process::Command::new("sleep")
            .arg("10")
            .spawn()
            .unwrap();
        let proof = AppHostProcessProof::fixture_for_backend(linux::process(backend.id()).unwrap())
            .unwrap();
        let trusted: AppHostProcessProof =
            serde_json::from_slice(&serde_json::to_vec(&proof).unwrap()).unwrap();
        assert_eq!(trusted, proof);
        trusted.recheck(proof.instance()).unwrap();
        assert!(trusted.recheck(&"a".repeat(64)).is_err());

        let mut stale = trusted.clone();
        stale.backend.start_ticks += 1;
        assert!(stale.recheck(proof.instance()).is_err());
        let mut foreign = trusted.clone();
        foreign.pid_namespace = PathBuf::from("pid:[0]");
        assert!(foreign.recheck(proof.instance()).is_err());

        backend.kill().unwrap();
        backend.wait().unwrap();
        assert!(trusted.recheck(proof.instance()).is_err());
    }
}
