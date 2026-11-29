//! Optional observation of the native review. These markers never authorize a transition.

use super::{digest, ReviewScope, ReviewStore};
use crate::decision_badge::{
    read_private_file_optional, validate_existing_private_dir_meta,
    validate_optional_private_child_dir,
};
use crate::fs_safety::{read_private_file_bounded, write_private_file_atomic};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Exact fields used by both the paired writer and the selected desktop attempt.
/// Paths are hashed as data and are never used as input filesystem destinations.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReviewTimingKey {
    /// Owning control binding.
    pub binding_id: String,
    /// Original native conversation.
    pub thread_id: String,
    /// Canonical paired project.
    pub project_root: String,
    /// Original backlog item.
    pub item_id: String,
    /// Exact attempt identity.
    pub execution_ref: String,
    /// Frozen scope approval.
    pub approval_id: String,
    /// Approved task.
    pub task_id: String,
}

impl ReviewTimingKey {
    fn filename(&self, stage: Stage) -> Option<String> {
        let bytes = serde_json::to_vec(self).ok()?;
        if bytes.len() > 8192 {
            return None;
        }
        Some(format!("timing_{}_{}.json", digest(&bytes), stage.name()))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Stage {
    AckVerified,
    EvidenceReady,
    DecisionRequested,
}

impl Stage {
    fn name(self) -> &'static str {
        match self {
            Self::AckVerified => "ack",
            Self::EvidenceReady => "evidence",
            Self::DecisionRequested => "decision",
        }
    }
}

/// Independently recorded milestones. Old attempts can have no timing markers.
#[derive(Debug, PartialEq, Eq, Default, Serialize)]
pub struct ReviewTiming {
    /// First verified observation of the terminal acknowledgement.
    pub ack_verified_at_ms: Option<i64>,
    /// First ready receipt after native physical verification.
    pub evidence_ready_at_ms: Option<i64>,
    /// Server arrival of the first validated semantic acceptance request.
    pub decision_requested_at_ms: Option<i64>,
}

impl ReviewStore {
    /// The caller holds the original scope or read-specific decision lock. A
    /// telemetry write failure must not invalidate an already committed effect.
    pub(crate) fn observe_timing(
        &self,
        scope: &ReviewScope,
        execution_ref: &str,
        stage: Stage,
        at_ms: i64,
    ) {
        let Some(project) = scope.origin.project_root.to_str() else {
            return;
        };
        let key = ReviewTimingKey {
            binding_id: scope.binding_id.clone(),
            thread_id: scope.thread_id.clone(),
            project_root: project.to_owned(),
            item_id: scope.item_id.clone(),
            execution_ref: execution_ref.to_owned(),
            approval_id: scope.approval_id.clone(),
            task_id: scope.task_id.clone(),
        };
        let Some(name) = key.filename(stage) else {
            return;
        };
        if at_ms > 0
            && matches!(
                read_private_file_bounded(&self.dir.join(&name), 32, "review timing"),
                Ok(None)
            )
        {
            let _ = write_private_file_atomic(
                &self.dir,
                &name,
                at_ms.to_string().as_bytes(),
                "review timing",
            );
        }
    }
}

/// Reads only small private marker files for the selected attempt, without
/// creating a directory or reading source, delivery, or conversation text.
pub fn read_review_timing(state_dir: &Path, key: &ReviewTimingKey) -> Option<ReviewTiming> {
    let parent = validate_existing_private_dir_meta(state_dir).ok()?;
    let dir = state_dir.join("ordinary-reviews");
    let meta = validate_optional_private_child_dir(&dir, &parent).ok()??;
    let read = |stage| -> Option<i64> {
        let value =
            read_private_file_optional(&dir.join(key.filename(stage)?), &meta, 32).ok()??;
        serde_json::from_slice::<i64>(&value)
            .ok()
            .filter(|v| *v > 0 && *v <= 9_007_199_254_740_991)
    };
    let timing = ReviewTiming {
        ack_verified_at_ms: read(Stage::AckVerified),
        evidence_ready_at_ms: read(Stage::EvidenceReady),
        decision_requested_at_ms: read(Stage::DecisionRequested),
    };
    (timing != ReviewTiming::default()).then_some(timing)
}
