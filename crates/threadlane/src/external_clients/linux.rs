//! Linux-only proof shared by the opt-in local adapters. No process environment or
//! command lines are inspected.

use std::fs;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Process {
    pub(crate) pid: u32,
    pub(crate) parent: u32,
    pub(crate) start_ticks: u64,
}

pub(crate) fn process(pid: u32) -> Result<Process, Error> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).map_err(unverified_io)?;
    // The process name (field 2) may include spaces and closing parentheses.
    let fields = stat
        .rsplit_once(") ")
        .ok_or_else(unverified)?
        .1
        .split_ascii_whitespace()
        .collect::<Vec<_>>();
    let parent = fields
        .get(1)
        .and_then(|value| value.parse().ok())
        .ok_or_else(unverified)?;
    let start_ticks = fields
        .get(19)
        .and_then(|value| value.parse().ok())
        .ok_or_else(unverified)?;
    Ok(Process {
        pid,
        parent,
        start_ticks,
    })
}

pub(crate) fn executable(pid: u32) -> Result<PathBuf, Error> {
    fs::read_link(format!("/proc/{pid}/exe")).map_err(unverified_io)
}

pub(crate) fn prove_server(
    expected: Process,
    executable_path: &Path,
    database: &Path,
    address: SocketAddrV4,
) -> Result<(), Error> {
    if process(expected.pid)? != expected || executable(expected.pid)? != executable_path {
        return Err(unverified());
    }
    let listener = listener_inode(expected.pid, address)?;
    let handles = fs::read_dir(format!("/proc/{}/fd", expected.pid)).map_err(unverified_io)?;
    let mut owns_socket = false;
    let mut owns_database = false;
    for handle in handles {
        let Ok(target) = handle.and_then(|entry| fs::read_link(entry.path())) else {
            continue;
        };
        owns_socket |= target == Path::new(&listener);
        owns_database |= target == database;
    }
    if !owns_socket || !owns_database || process(expected.pid)? != expected {
        return Err(unverified());
    }
    Ok(())
}

fn listener_inode(pid: u32, address: SocketAddrV4) -> Result<String, Error> {
    let tcp = fs::read_to_string(format!("/proc/{pid}/net/tcp")).map_err(unverified_io)?;
    let hex_endpoint = format!(
        "{:08X}:{:04X}",
        u32::from_ne_bytes(address.ip().octets()),
        address.port()
    );
    let wildcard = format!("00000000:{:04X}", address.port());
    let mut matches = tcp.lines().skip(1).filter_map(|line| {
        let fields = line.split_ascii_whitespace().take(10).collect::<Vec<_>>();
        if fields.len() == 10
            && fields[3] == "0A"
            && (fields[1] == hex_endpoint || fields[1] == wildcard)
        {
            Some((fields[1], fields[9]))
        } else {
            None
        }
    });
    match (matches.next(), matches.next()) {
        (Some((address, inode)), None) if address == hex_endpoint => {
            Ok(format!("socket:[{inode}]"))
        }
        _ => Err(unverified()),
    }
}

pub(crate) fn boot_id() -> Result<String, Error> {
    let value = fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(unverified_io)?;
    value
        .trim()
        .parse::<uuid::Uuid>()
        .map(|id| id.to_string())
        .map_err(|_| unverified())
}

pub(crate) fn unverified() -> Error {
    Error::Transport(
        "local client process, listener, or database identity could not be verified".into(),
    )
}

fn unverified_io(_: std::io::Error) -> Error {
    unverified()
}
