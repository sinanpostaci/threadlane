use std::path::Path;

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use crate::engine::generate_id;
use crate::limits::validate_bounded_text;
use crate::{Core, CoreError};

/// Stable conversation identity supplied by a verified, explicitly selected local adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenCodeConversationKey {
    /// Digest of the local server's stable private data directory and configured endpoint.
    pub instance: String,
    /// OpenCode's session ID. It is never interpreted as a native Codex thread ID.
    pub session_id: String,
    /// Canonical absolute project directory confirmed against the OpenCode session.
    pub project: String,
}

/// Exact conversation and workspace in one verified Antigravity Desktop process instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AntigravityConversationKey {
    /// Digest of the live App and its native backend processes in the current boot.
    pub instance: String,
    /// Canonical Antigravity root conversation UUID from the App.
    pub conversation_id: String,
    /// Canonical absolute project directory witnessed by an authenticated App hook.
    pub project: String,
    /// Digest of the observed directory's kernel filesystem identity.
    pub project_fingerprint: String,
}

/// Identity for a bounded Antigravity App hook observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AntigravityObservation {
    /// Digest identifying the current observed App process and its boot.
    pub instance: String,
    /// Conversation UUID reported by the hook.
    pub conversation_id: String,
    /// Canonical absolute project directory.
    pub project: String,
    /// Monotonic start time of the local hook process, in Linux clock ticks.
    pub process_ticks: u64,
    /// Wall-clock capture time in milliseconds since the Unix epoch. An ambiguity reports
    /// the earliest capture time of the first conflicting pair.
    pub observed_at_ms: u64,
    /// Bounded historical observation.
    pub event: AntigravityHookEvent,
}

/// Lifecycle events that the passive hook understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AntigravityHookEvent {
    /// Session initialization hook.
    SessionStart,
    /// Model invocation is about to run.
    PreInvocation,
    /// Stop hook reports that all activity is idle.
    StopIdle,
    /// Stop hook reports that background activity remains.
    StopBackground,
    /// Distinct hook events share the same process start tick and their order is unknown.
    AmbiguousSameTick,
}

pub(crate) const EXTERNAL_THREAD_PREFIX: &str = "external:";

pub(crate) fn init_client_conversation_schema(tx: &Transaction<'_>) -> Result<(), CoreError> {
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS client_conversation_bindings_v1 (
            client_kind TEXT NOT NULL CHECK (client_kind = 'opencode'),
            instance TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            project TEXT NOT NULL,
            binding_id TEXT NOT NULL UNIQUE REFERENCES bindings(binding_id),
            PRIMARY KEY (client_kind, instance, conversation_id)
         );
         CREATE TABLE IF NOT EXISTS antigravity_hook_observation_v1 (
            instance TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            project TEXT NOT NULL,
            process_ticks INTEGER NOT NULL,
            observed_at_ms INTEGER NOT NULL,
            event TEXT NOT NULL,
            PRIMARY KEY (instance, conversation_id)
         );
         CREATE INDEX IF NOT EXISTS idx_antigravity_hook_observation_project_v1
            ON antigravity_hook_observation_v1 (project, observed_at_ms DESC);
         CREATE TABLE IF NOT EXISTS antigravity_app_conversation_v1 (
            instance TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            project TEXT NOT NULL,
            project_fingerprint TEXT NOT NULL,
            invalidated INTEGER NOT NULL CHECK (invalidated IN (0, 1)),
            session_started INTEGER NOT NULL DEFAULT 0 CHECK (session_started IN (0, 1)),
            resume_observed INTEGER NOT NULL DEFAULT 0 CHECK (resume_observed IN (0, 1)),
            binding_id TEXT UNIQUE REFERENCES bindings(binding_id),
            PRIMARY KEY (instance, conversation_id)
         );",
    )?;
    let (has_session_started, has_resume_observed) = {
        let mut columns = tx.prepare("PRAGMA table_info(antigravity_app_conversation_v1)")?;
        let mut rows = columns.query([])?;
        let mut found = (false, false);
        while let Some(row) = rows.next()? {
            match row.get::<_, String>(1)?.as_str() {
                "session_started" => found.0 = true,
                "resume_observed" => found.1 = true,
                _ => {}
            }
        }
        found
    };
    if !has_session_started {
        // Earlier candidate rows retained only the latest lifecycle event. None of them
        // prove that the selected App instance emitted SessionStart for the original chat.
        tx.execute_batch(
            "ALTER TABLE antigravity_app_conversation_v1
             ADD COLUMN session_started INTEGER NOT NULL DEFAULT 0
             CHECK (session_started IN (0, 1));",
        )?;
    }
    if !has_resume_observed {
        tx.execute_batch(
            "ALTER TABLE antigravity_app_conversation_v1
             ADD COLUMN resume_observed INTEGER NOT NULL DEFAULT 0
             CHECK (resume_observed IN (0, 1));",
        )?;
    }
    Ok(())
}

impl Core {
    /// Looks up an external OpenCode binding after the trusted adapter verifies per-call identity.
    /// A session moved to another project cannot read the original binding or enroll again.
    pub fn resolve_opencode_conversation(
        &self,
        key: &OpenCodeConversationKey,
    ) -> Result<Option<String>, CoreError> {
        validate_opencode_key(key)?;
        find_opencode_binding(&self.conn, key)
    }

    /// Explicit trusted-local enrollment. Atomically creates a new logical binding and mapping.
    /// The native thread column carries a non-Codex sentinel and never receives the external ID.
    pub fn enroll_opencode_conversation(
        &mut self,
        key: &OpenCodeConversationKey,
    ) -> Result<String, CoreError> {
        validate_opencode_key(key)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(binding_id) = find_opencode_binding(&tx, key)? {
            return Ok(binding_id);
        }
        let binding_id = create_external_binding(&tx, "OpenCode")?;
        tx.execute(
            "INSERT INTO client_conversation_bindings_v1 (
                client_kind, instance, conversation_id, project, binding_id
             ) VALUES ('opencode', ?1, ?2, ?3, ?4)",
            params![key.instance, key.session_id, key.project, binding_id],
        )?;
        tx.commit()?;
        Ok(binding_id)
    }

    /// Enrolls one exact workspace witnessed through the verified App hook route.
    pub fn enroll_antigravity_conversation(
        &mut self,
        key: &AntigravityConversationKey,
    ) -> Result<String, CoreError> {
        validate_antigravity_key(key)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(binding_id) = verified_antigravity_binding(&tx, key)? {
            return Ok(binding_id);
        }
        let binding_id = create_external_binding(&tx, "Antigravity Desktop")?;
        tx.execute(
            "UPDATE antigravity_app_conversation_v1 SET binding_id = ?3
             WHERE instance = ?1 AND conversation_id = ?2",
            params![key.instance, key.conversation_id, binding_id],
        )?;
        tx.commit()?;
        Ok(binding_id)
    }

    /// Resolves an exact enrolled scope after the adapter rechecks the live App instance.
    pub fn resolve_antigravity_conversation(
        &self,
        key: &AntigravityConversationKey,
    ) -> Result<Option<String>, CoreError> {
        validate_antigravity_key(key)?;
        verified_antigravity_binding(&self.conn, key)
    }

    /// Stores one verified hook observation. Only SessionStart permits normal enrollment.
    pub fn record_verified_antigravity_observation(
        &mut self,
        observation: &AntigravityObservation,
        project_fingerprint: &str,
    ) -> Result<(), CoreError> {
        validate_antigravity_observation(observation)?;
        validate_digest("project_fingerprint", project_fingerprint)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let key_params = params![
            observation.instance,
            observation.conversation_id,
            observation.project,
            project_fingerprint
        ];
        if observation.event == AntigravityHookEvent::SessionStart {
            tx.execute(
                "INSERT INTO antigravity_app_conversation_v1
                    (instance, conversation_id, project, project_fingerprint, invalidated, session_started)
                 VALUES (?1, ?2, ?3, ?4, 0, 1)
                 ON CONFLICT (instance, conversation_id) DO UPDATE SET session_started = 1
                 WHERE project = excluded.project AND project_fingerprint = excluded.project_fingerprint",
                key_params,
            )?;
        }
        if observation.event == AntigravityHookEvent::PreInvocation {
            tx.execute(
                "INSERT INTO antigravity_app_conversation_v1
                    (instance, conversation_id, project, project_fingerprint, invalidated, resume_observed)
                 VALUES (?1, ?2, ?3, ?4, 0, 1)
                 ON CONFLICT (instance, conversation_id) DO UPDATE SET resume_observed = 1
                 WHERE project = excluded.project AND project_fingerprint = excluded.project_fingerprint",
                key_params,
            )?;
        }
        tx.execute(
            "UPDATE antigravity_app_conversation_v1 SET invalidated = 1
             WHERE instance = ?1 AND conversation_id = ?2
               AND (project != ?3 OR project_fingerprint != ?4)",
            key_params,
        )?;
        record_antigravity_observation_tx(&tx, observation)?;
        tx.commit()?;
        Ok(())
    }

    /// Reads one reconciled or pending Worker receipt from an explicitly pinned
    /// original enrollment after a verified hook from the same conversation and
    /// workspace in a different live instance. This grants no enrollment.
    pub fn read_antigravity_worker_history(
        &self,
        current: &AntigravityConversationKey,
        original: &AntigravityConversationKey,
        approval_id: &str,
    ) -> Result<Option<crate::backlog_worker::WorkerBacklogNoticeSnapshot>, CoreError> {
        validate_antigravity_key(current)?;
        validate_antigravity_key(original)?;
        if current.instance == original.instance
            || current.conversation_id != original.conversation_id
            || current.project != original.project
            || current.project_fingerprint != original.project_fingerprint
        {
            return Err(invalid(
                "conversation_id",
                "recovery requires the original conversation and workspace in a different App instance",
            ));
        }
        let witnessed: bool = self.conn.query_row(
            "SELECT EXISTS (
                SELECT 1 FROM antigravity_app_conversation_v1
                WHERE instance = ?1 AND conversation_id = ?2 AND project = ?3
                  AND project_fingerprint = ?4 AND invalidated = 0
                  AND (session_started = 1 OR resume_observed = 1)
             )",
            params![
                current.instance,
                current.conversation_id,
                current.project,
                current.project_fingerprint
            ],
            |row| row.get(0),
        )?;
        if !witnessed {
            return Err(invalid(
                "conversation_id",
                "recovery requires a verified hook in a different App instance",
            ));
        }
        let binding_id = verified_antigravity_binding(&self.conn, original)?.ok_or_else(|| {
            invalid(
                "conversation_id",
                "original Antigravity history is not enrolled",
            )
        })?;
        self.get_worker_backlog_notice_operator_attested(&binding_id, approval_id)
    }

    /// Invalidates the instance's conversation when an authenticated hook witnesses a
    /// different or ambiguous workspace. Further hooks cannot revive the scope.
    pub fn invalidate_antigravity_conversation(
        &mut self,
        key: &AntigravityConversationKey,
    ) -> Result<(), CoreError> {
        validate_antigravity_key(key)?;
        self.conn.execute(
            "INSERT INTO antigravity_app_conversation_v1
                (instance, conversation_id, project, project_fingerprint, invalidated)
             VALUES (?1, ?2, ?3, ?4, 1)
             ON CONFLICT (instance, conversation_id) DO UPDATE SET invalidated = 1",
            params![
                key.instance,
                key.conversation_id,
                key.project,
                key.project_fingerprint
            ],
        )?;
        Ok(())
    }

    /// Returns the stored Antigravity key for a binding, including revoked history.
    pub fn bound_antigravity_conversation(
        &self,
        binding_id: &str,
    ) -> Result<Option<AntigravityConversationKey>, CoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT instance, conversation_id, project, project_fingerprint
             FROM antigravity_app_conversation_v1 WHERE binding_id = ?1",
                [binding_id],
                |row| {
                    Ok(AntigravityConversationKey {
                        instance: row.get(0)?,
                        conversation_id: row.get(1)?,
                        project: row.get(2)?,
                        project_fingerprint: row.get(3)?,
                    })
                },
            )
            .optional()?)
    }

    /// Whether a verified App observation witnesses a conflicting project for this instance.
    pub fn antigravity_observation_conflicts(
        &self,
        key: &AntigravityConversationKey,
    ) -> Result<bool, CoreError> {
        validate_antigravity_key(key)?;
        Ok(self.conn.query_row(
            "SELECT EXISTS (
                SELECT 1 FROM antigravity_app_conversation_v1
                WHERE instance = ?1 AND conversation_id = ?2
                  AND (project != ?3 OR project_fingerprint != ?4)
             )",
            params![
                key.instance,
                key.conversation_id,
                key.project,
                key.project_fingerprint
            ],
            |row| row.get(0),
        )?)
    }

    /// Resolves the existing canonical identity used by the trusted Worker receipt protocol.
    ///
    /// External conversations have a separate internal UUID while the binding's native
    /// thread column retains its sentinel. This lookup grants no authority to the caller.
    pub fn worker_receipt_owner(&self, binding_id: &str) -> Result<String, CoreError> {
        let binding = self.get_binding(binding_id)?;
        if binding.thread_uuid == format!("{EXTERNAL_THREAD_PREFIX}{binding_id}") {
            if let Some(key) = self.bound_antigravity_conversation(binding_id)? {
                if self.resolve_antigravity_conversation(&key)?.as_deref() == Some(binding_id) {
                    return antigravity_execution_owner(binding_id);
                }
                return Err(invalid("binding_id", "Antigravity binding is unavailable"));
            }
            let mapped: bool = self.conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM client_conversation_bindings_v1 WHERE binding_id = ?1)",
                [binding_id],
                |row| row.get(0),
            )?;
            if !mapped {
                return Err(invalid(
                    "binding_id",
                    "external binding has no client mapping",
                ));
            }
            return external_execution_owner(binding_id);
        }
        Ok(binding.thread_uuid)
    }

    /// Retrieves a bounded page of recent passive observations for the selected project.
    pub fn antigravity_observations(
        &self,
        project: &str,
    ) -> Result<Vec<AntigravityObservation>, CoreError> {
        validate_project(project)?;
        let mut stmt = self.conn.prepare(
            "SELECT instance, conversation_id, process_ticks, observed_at_ms, event
             FROM antigravity_hook_observation_v1 WHERE project = ?1
             ORDER BY observed_at_ms DESC, rowid DESC LIMIT 50",
        )?;
        let mut rows = stmt.query([project])?;
        let mut observations = Vec::new();
        while let Some(row) = rows.next()? {
            let event: String = row.get(4)?;
            observations.push(AntigravityObservation {
                instance: row.get(0)?,
                conversation_id: row.get(1)?,
                project: project.to_owned(),
                process_ticks: row.get(2)?,
                observed_at_ms: row.get(3)?,
                event: serde_json::from_str(&event)?,
            });
        }
        Ok(observations)
    }

    /// Stores the historical App hook snapshot for one exact instance, conversation and project.
    /// Duplicate and older process ticks are ignored. Distinct events at the same highest tick
    /// produce an explicit ambiguity that persists until a higher process tick arrives.
    pub fn record_antigravity_observation(
        &mut self,
        observation: &AntigravityObservation,
    ) -> Result<bool, CoreError> {
        validate_antigravity_observation(observation)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let recorded = record_antigravity_observation_tx(&tx, observation)?;
        tx.commit()?;
        Ok(recorded)
    }
}

fn create_external_binding(tx: &Transaction<'_>, label: &str) -> Result<String, CoreError> {
    let binding_id = generate_id("bnd");
    let sentinel = format!("{EXTERNAL_THREAD_PREFIX}{binding_id}");
    tx.execute(
        "INSERT INTO bindings (binding_id, thread_uuid, label) VALUES (?1, ?2, ?3)",
        params![binding_id, sentinel, label],
    )?;
    tx.execute(
        "INSERT INTO wakeups (
            binding_id, thread_uuid, status, latest_important_seq, covered_up_to_seq,
            coalesced_count, attempt_count
         ) VALUES (?1, ?2, 'idle', 0, 0, 0, 0)",
        params![binding_id, sentinel],
    )?;
    Ok(binding_id)
}

/// Rechecks exact enrollment for an approved-host effect using a bounded read-only query.
pub fn verify_antigravity_binding_readonly(
    database: &std::path::Path,
    key: &AntigravityConversationKey,
    binding_id: &str,
) -> Result<bool, CoreError> {
    validate_antigravity_key(key)?;
    let conn = rusqlite::Connection::open_with_flags(
        database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    conn.busy_timeout(std::time::Duration::ZERO)?;
    Ok(verified_antigravity_binding(&conn, key)?.as_deref() == Some(binding_id))
}

fn verified_antigravity_binding(
    conn: &rusqlite::Connection,
    key: &AntigravityConversationKey,
) -> Result<Option<String>, CoreError> {
    let row = conn
        .query_row(
            "SELECT project, project_fingerprint, invalidated, binding_id
             FROM antigravity_app_conversation_v1
             WHERE instance = ?1 AND conversation_id = ?2 AND session_started = 1",
            params![key.instance, key.conversation_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                    row.get(3)?,
                ))
            },
        )
        .optional()?;
    match row {
        Some((project, fingerprint, false, binding_id))
            if project == key.project && fingerprint == key.project_fingerprint =>
        {
            Ok(binding_id)
        }
        _ => Err(invalid(
            "conversation_id",
            "no verified Antigravity App hook observation for this instance and project",
        )),
    }
}

fn record_antigravity_observation_tx(
    tx: &Transaction<'_>,
    observation: &AntigravityObservation,
) -> Result<bool, CoreError> {
    let previous = tx
        .query_row(
            "SELECT project, process_ticks, observed_at_ms, event
                 FROM antigravity_hook_observation_v1
                 WHERE instance = ?1 AND conversation_id = ?2",
            params![observation.instance, observation.conversation_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, u64>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    let mut event = observation.event;
    let mut observed_at_ms = observation.observed_at_ms;
    if let Some((project, ticks, previous_capture, previous_event)) = previous {
        if project != observation.project || ticks > observation.process_ticks {
            return Ok(false);
        }
        if ticks == observation.process_ticks {
            let previous: AntigravityHookEvent = serde_json::from_str(&previous_event)?;
            if previous == event || previous == AntigravityHookEvent::AmbiguousSameTick {
                return Ok(false);
            }
            observed_at_ms = observed_at_ms.min(previous_capture);
            event = AntigravityHookEvent::AmbiguousSameTick;
        }
    }

    let json_event = serde_json::to_string(&event)?;
    tx.execute(
        "INSERT INTO antigravity_hook_observation_v1 (
                instance, conversation_id, project, process_ticks, observed_at_ms, event
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (instance, conversation_id) DO UPDATE SET
                process_ticks = excluded.process_ticks,
                observed_at_ms = excluded.observed_at_ms,
                event = excluded.event",
        params![
            observation.instance,
            observation.conversation_id,
            observation.project,
            observation.process_ticks,
            observed_at_ms,
            json_event
        ],
    )?;
    Ok(true)
}

fn find_opencode_binding(
    conn: &rusqlite::Connection,
    key: &OpenCodeConversationKey,
) -> Result<Option<String>, CoreError> {
    let stored = conn
        .query_row(
            "SELECT binding_id, project FROM client_conversation_bindings_v1
             WHERE client_kind = 'opencode' AND instance = ?1 AND conversation_id = ?2",
            params![key.instance, key.session_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    match stored {
        Some((binding_id, project)) if project == key.project => Ok(Some(binding_id)),
        Some(_) => Err(invalid(
            "project",
            "conversation is enrolled in another project",
        )),
        None => Ok(None),
    }
}

fn validate_opencode_key(key: &OpenCodeConversationKey) -> Result<(), CoreError> {
    validate_instance(&key.instance)?;
    validate_project(&key.project)?;
    if !valid_opencode_session(&key.session_id) {
        return Err(invalid("session_id", "expected an OpenCode session ID"));
    }
    Ok(())
}

/// Derives the internal execution owner of an external binding.
pub fn external_execution_owner(binding_id: &str) -> Result<String, CoreError> {
    execution_owner(binding_id, b"tlex")
}

/// Derives the reserved Worker owner of an Antigravity Desktop binding.
pub fn antigravity_execution_owner(binding_id: &str) -> Result<String, CoreError> {
    execution_owner(binding_id, b"tlag")
}

fn execution_owner(binding_id: &str, tag: &[u8; 4]) -> Result<String, CoreError> {
    let id = binding_id
        .strip_prefix("bnd_")
        .and_then(|suffix| uuid::Uuid::parse_str(suffix).ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(|| invalid("binding_id", "external binding has no valid internal owner"))?;
    let mut bytes = *id.as_bytes();
    // Reserved version-8 UUID namespace for external Worker receipt owners.
    // The tag is explicitly rejected by native navigation and observer surfaces.
    bytes[..4].copy_from_slice(tag);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    Ok(uuid::Uuid::from_bytes(bytes).to_string())
}

/// Whether a scope is reserved for external execution and must not be exposed as a Codex thread.
pub fn is_external_execution_owner(value: &str) -> bool {
    is_antigravity_execution_owner(value)
        || uuid::Uuid::parse_str(value)
            .is_ok_and(|id| id.as_bytes().starts_with(b"tlex") && id.get_version_num() == 8)
}

/// Whether an approval belongs to the Antigravity Desktop Worker route.
pub fn is_antigravity_execution_owner(value: &str) -> bool {
    uuid::Uuid::parse_str(value)
        .is_ok_and(|id| id.as_bytes().starts_with(b"tlag") && id.get_version_num() == 8)
}

pub(crate) fn is_external_thread_ref(value: &str) -> bool {
    value.starts_with(EXTERNAL_THREAD_PREFIX) || is_external_execution_owner(value)
}

/// Whether a bounded string has the OpenCode session ID shape.
pub fn valid_opencode_session(value: &str) -> bool {
    value.strip_prefix("ses_").is_some_and(|suffix| {
        (1..=100).contains(&suffix.len()) && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

/// Whether a value is an exact canonical, non-nil Antigravity root conversation UUID.
pub fn valid_antigravity_conversation(value: &str) -> bool {
    value.len() == 36
        && uuid::Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value)
}

fn validate_antigravity_conversation(value: &str) -> Result<(), CoreError> {
    if !valid_antigravity_conversation(value) {
        return Err(invalid(
            "conversation_id",
            "expected a canonical non-nil UUID",
        ));
    }
    Ok(())
}

fn validate_antigravity_key(key: &AntigravityConversationKey) -> Result<(), CoreError> {
    validate_instance(&key.instance)?;
    validate_project(&key.project)?;
    validate_digest("project_fingerprint", &key.project_fingerprint)?;
    validate_antigravity_conversation(&key.conversation_id)
}

fn validate_antigravity_observation(observation: &AntigravityObservation) -> Result<(), CoreError> {
    validate_instance(&observation.instance)?;
    validate_project(&observation.project)?;
    validate_antigravity_conversation(&observation.conversation_id)?;
    if observation.event == AntigravityHookEvent::AmbiguousSameTick {
        return Err(invalid("event", "expected an App hook event"));
    }
    Ok(())
}

fn validate_instance(value: &str) -> Result<(), CoreError> {
    validate_digest("instance", value)
}

fn validate_digest(field: &'static str, value: &str) -> Result<(), CoreError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid(field, "expected a lowercase SHA-256 digest"));
    }
    Ok(())
}

fn validate_project(value: &str) -> Result<(), CoreError> {
    validate_bounded_text("project", value, 4096)?;
    if !Path::new(value).is_absolute() {
        return Err(invalid("project", "expected an absolute project directory"));
    }
    Ok(())
}

fn invalid(field: &'static str, reason: &str) -> CoreError {
    CoreError::Validation {
        field,
        reason: reason.to_string(),
    }
}
