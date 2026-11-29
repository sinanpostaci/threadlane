import type {
  ObservationExecutor,
  ObservationJob,
  ObservationRequest,
  ObservationSnapshot,
} from './observation/types.ts';
import type { ActivityFeedScope } from './pages/activity-feed-model.ts';
import {
  formatDurationMs,
  formatExecutionEffort,
  formatFriendlyModel,
  projectDuration,
} from './pages/activity-feed-model.ts';
import {
  BACKLOG_STATUS_ORDER,
  MAX_WORKSPACE_BACKLOG_PRESENCE_SAMPLE_AGE_MS,
  MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_PER_CHAT,
  MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL,
  WORKSPACE_SAMPLE_STALE_THRESHOLD_MS,
  evaluateWorkspaceNativeSampleAt,
  normalizeDecisionBadgeList,
  formatWorkspaceChatIdentityKey,
  isValidCanonicalProjectScope,
  isValidWorkspaceChatIdentity,
  normalizeWorkspaceBacklogStatusCounts,
  reconcileWorkspaceBacklogStatusCounts,
  retainWorkspaceBacklogItems,
  sanitizeWorkspaceSelectionToken,
  workspaceChatIdentitiesEqual,
} from './workspace-contract.ts';
import type {
  WorkspaceBacklogStatusCounts,
  WorkspaceChatIdentity,
  WorkspaceChatSummary,
  WorkspaceChatWork,
  WorkspaceDecisionBadge,
  WorkspaceJobHistory,
  WorkspaceMessageItem,
  WorkspaceNativeSample,
  WorkspaceSnapshot,
  WorkspaceWorkerExecution,
} from './workspace-contract.ts';

/**
 * Pixel distance from the scrollport bottom within which the viewport is
 * considered pinned to the end (`follow` mode). Shared by the chat-work stream.
 */
export const DEFAULT_BOTTOM_FOLLOW_THRESHOLD_PX = 32 as const;

/**
 * Upper bound on remembered historical message IDs per chat so long-lived
 * sessions remain bounded even as the 1,000-item window trims older entries.
 */
export const MAX_TRACKED_SEEN_MESSAGE_IDS = 4_096 as const;

const UTF8_ENCODER = new TextEncoder();
const VISIBILITY_EPSILON_PX = 0.5;

// ---------------------------------------------------------------------------
// Minimal Chat Work: frozen `WorkspaceSnapshot.chat_work` consumption
// ---------------------------------------------------------------------------

/**
 * UI-side bounds mirroring the frozen `WorkspaceSnapshot.chat_work` contract.
 * The runtime projection owns authoritative truncation; these limits only keep
 * malformed or unnormalized payloads from growing the desktop view past the
 * agreed bounded windows.
 */
export const MAX_CHAT_WORK_ITEMS = 200 as const;
export const MAX_CHAT_WORK_EVENTS = 500 as const;
export const MAX_CHAT_WORK_PRESENCE = 32 as const;
export const MAX_CHAT_WORK_EXECUTIONS = 32 as const;
export const MAX_CHAT_WORK_EXECUTIONS_TOTAL = 128 as const;
export const MAX_CHAT_WORK_DECISION_BADGES = MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_PER_CHAT;
export const MAX_CHAT_WORK_DECISION_BADGES_TOTAL = MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL;

/**
 * Maximum bounded brief-gap window after a confirmed live Worker sample's
 * original `expires_at_ms` during which the single dispatch footer holds a
 * durable `Started` state with a frozen last-confirmed elapsed value instead
 * of flickering to `Status unavailable`. Always further capped by the sample's
 * own `max_sample_age_ms` and never extended by delayed or stale samples.
 */
export const CHAT_WORK_EXECUTION_BRIEF_GAP_MS = 5_000 as const;

export type ChatWorkItem = WorkspaceChatWork['items'][number];
export type ChatWorkEvent = WorkspaceChatWork['events'][number];
export type ChatWorkPresence = WorkspaceChatWork['worker_presence'][number];
export type ChatWorkExecution = WorkspaceWorkerExecution;
export type ChatWorkDecisionBadge = WorkspaceDecisionBadge;
export type ChatWorkStatus = ChatWorkItem['status'];
export type ChatWorkKind = ChatWorkItem['kind'];
export type ChatWorkEventOutcome = ChatWorkEvent['outcome'];
export type ChatWorkTone =
  | 'working'
  | 'attention'
  | 'danger'
  | 'success'
  | 'neutral';

export const BACKLOG_STATUS_LABELS: Readonly<Record<ChatWorkStatus, string>> = {
  todo: 'Todo',
  doing: 'Doing',
  done: 'Done',
  blocked: 'Blocked',
};

const BACKLOG_STATUS_TONES: Readonly<Record<ChatWorkStatus, ChatWorkTone>> = {
  todo: 'neutral',
  doing: 'working',
  done: 'success',
  blocked: 'danger',
};

const BACKLOG_KIND_LABELS: Readonly<Record<ChatWorkKind, string>> = {
  worker: 'Worker',
  coworker: 'Coworker',
};

const CHAT_WORK_ACTION_LABELS: Readonly<Record<string, string>> = {
  created: 'Added',
  edited: 'Updated',
  started: 'Started',
  blocked: 'Blocked',
  completed: 'Done',
  worker_reserved: 'Preparing',
  worker_execution_attached: 'Worker dispatched',
  worker_outcome_recorded: 'Result recorded',
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

type ChatWorkCandidate = Record<string, unknown> & {
  readonly identity: WorkspaceChatIdentity;
};

function isChatWorkCandidate(value: unknown): value is ChatWorkCandidate {
  return isRecord(value) && isValidWorkspaceChatIdentity(value.identity);
}

function chatWorkCandidates(value: unknown): ChatWorkCandidate[] {
  if (!Array.isArray(value)) {
    return [];
  }
  const candidates: ChatWorkCandidate[] = [];
  const values: readonly unknown[] = value;
  for (const candidate of values) {
    if (isChatWorkCandidate(candidate)) {
      candidates.push(candidate);
    }
  }
  return candidates;
}

interface ChatWorkCandidateAggregate {
  identity: WorkspaceChatIdentity;
  availability: 'available' | 'unavailable';
  status_counts?: WorkspaceBacklogStatusCounts;
  items: unknown[];
  events: unknown[];
  worker_presence: unknown[];
  worker_executions: unknown[];
  decision_badges: unknown[];
  bounds: {
    items_omitted: number;
    events_omitted: number;
    presence_omitted: number;
    executions_omitted: number;
    decision_badges_omitted: number;
  };
}

function rawChatWorkArray(value: unknown): unknown[] {
  return Array.isArray(value) ? value.slice() : [];
}

/**
 * Combines every raw row for the same complete canonical chat identity before
 * normalization. Selecting or verifying only the first entry would let a valid
 * entry hide a later contradicting Worker execution group and transfer its
 * terminal metadata.
 */
function mergeChatWorkCandidatesByIdentity(value: unknown): ChatWorkCandidate[] {
  const merged = new Map<string, ChatWorkCandidateAggregate>();
  for (const candidate of chatWorkCandidates(value)) {
    const key = formatWorkspaceChatIdentityKey(candidate.identity);
    if (key === null) {
      continue;
    }
    let aggregate = merged.get(key);
    if (aggregate === undefined) {
      aggregate = {
        identity: candidate.identity,
        availability: 'unavailable',
        items: [],
        events: [],
        worker_presence: [],
        worker_executions: [],
        decision_badges: [],
        bounds: {
          items_omitted: 0,
          events_omitted: 0,
          presence_omitted: 0,
          executions_omitted: 0,
          decision_badges_omitted: 0,
        },
      };
      merged.set(key, aggregate);
    }
    if (candidate.availability === 'available') {
      const counts = normalizeWorkspaceBacklogStatusCounts(candidate.status_counts);
      aggregate.status_counts = aggregate.availability === 'available'
        ? reconcileWorkspaceBacklogStatusCounts(aggregate.status_counts, counts)
        : counts;
      aggregate.availability = 'available';
    }
    const bounds = isRecord(candidate.bounds) ? candidate.bounds : {};
    aggregate.bounds.items_omitted += cleanNonNegativeInt(bounds.items_omitted);
    aggregate.bounds.events_omitted += cleanNonNegativeInt(bounds.events_omitted);
    aggregate.bounds.presence_omitted += cleanNonNegativeInt(bounds.presence_omitted);
    aggregate.bounds.executions_omitted += cleanNonNegativeInt(
      bounds.executions_omitted,
    );
    aggregate.bounds.decision_badges_omitted += cleanNonNegativeInt(
      bounds.decision_badges_omitted,
    );
    aggregate.items.push(...rawChatWorkArray(candidate.items));
    aggregate.events.push(...rawChatWorkArray(candidate.events));
    aggregate.worker_presence.push(...rawChatWorkArray(candidate.worker_presence));
    aggregate.worker_executions.push(...rawChatWorkArray(candidate.worker_executions));
    aggregate.decision_badges.push(...rawChatWorkArray(candidate.decision_badges));
  }
  return Array.from(merged.values()).map((aggregate) => ({
    identity: aggregate.identity,
    availability: aggregate.availability,
    status_counts: aggregate.status_counts,
    items: aggregate.items,
    events: aggregate.events,
    worker_presence: aggregate.worker_presence,
    worker_executions: aggregate.worker_executions,
    decision_badges: aggregate.decision_badges,
    bounds: {
      items_omitted: aggregate.bounds.items_omitted,
      events_omitted: aggregate.bounds.events_omitted,
      presence_omitted: aggregate.bounds.presence_omitted,
      executions_omitted: aggregate.bounds.executions_omitted,
      decision_badges_omitted: aggregate.bounds.decision_badges_omitted,
    },
  }));
}

function isNativeSampleCandidate(value: unknown): value is WorkspaceNativeSample {
  // The canonical chat identity is the only trusted key here. Every remaining
  // field is re-validated and normalized by evaluateWorkspaceNativeSampleAt.
  return isRecord(value) && isValidWorkspaceChatIdentity(value.chat_identity);
}

function nativeSampleCandidates(value: unknown): WorkspaceNativeSample[] {
  if (!Array.isArray(value)) {
    return [];
  }
  const samples: WorkspaceNativeSample[] = [];
  const values: readonly unknown[] = value;
  for (const candidate of values) {
    if (isNativeSampleCandidate(candidate)) {
      samples.push(candidate);
    }
  }
  return samples;
}

function cleanNonNegativeInt(value: unknown, fallback = 0): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return fallback;
  }
  const truncated = Math.trunc(value);
  return truncated >= 0 ? truncated : fallback;
}

function cleanNonNegativeIntOrNull(value: unknown): number | null {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return null;
  }
  const truncated = Math.trunc(value);
  return truncated >= 0 ? truncated : null;
}

function cleanOptionalTimestamp(value: unknown): number | null {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    return null;
  }
  const truncated = Math.trunc(value);
  return truncated >= 0 ? truncated : null;
}

function cleanOptionalPositiveTimestamp(value: unknown): number | null {
  const timestamp = cleanOptionalTimestamp(value);
  return timestamp !== null && timestamp > 0 ? timestamp : null;
}

function cleanOptionalString(value: unknown): string | null {
  if (typeof value !== 'string') {
    return null;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? value : null;
}

function isBacklogStatus(value: unknown): value is ChatWorkStatus {
  return (
    value === 'todo' || value === 'doing' || value === 'done' || value === 'blocked'
  );
}

function isBacklogKind(value: unknown): value is ChatWorkKind {
  return value === 'worker' || value === 'coworker';
}

function isUsableChatWorkItem(item: unknown): item is ChatWorkItem {
  if (!isRecord(item)) {
    return false;
  }
  return (
    typeof item.item_id === 'string' &&
    item.item_id.trim().length > 0 &&
    typeof item.binding_id === 'string' &&
    item.binding_id.trim().length > 0 &&
    typeof item.title === 'string' &&
    typeof item.revision === 'number' &&
    Number.isFinite(item.revision) &&
    isBacklogStatus(item.status) &&
    isBacklogKind(item.kind)
  );
}

function isUsableChatWorkEvent(event: unknown): event is ChatWorkEvent {
  if (!isRecord(event)) {
    return false;
  }
  return (
    typeof event.event_id === 'string' &&
    event.event_id.trim().length > 0 &&
    typeof event.item_id === 'string' &&
    event.item_id.trim().length > 0 &&
    typeof event.sequence === 'number' &&
    Number.isFinite(event.sequence) &&
    Number.isInteger(event.sequence) &&
    event.sequence >= 0 &&
    typeof event.action === 'string' &&
    event.action.trim().length > 0 &&
    typeof event.revision === 'number' &&
    Number.isFinite(event.revision) &&
    typeof event.recorded_at_ms === 'number' &&
    Number.isFinite(event.recorded_at_ms) &&
    isBacklogStatus(event.status)
  );
}

function containsPresenceSensitiveMarker(lower: string): boolean {
  for (let idx = 0; idx + 2 < lower.length; idx += 1) {
    if (
      lower[idx] === 's' &&
      lower[idx + 1] === 'k' &&
      lower[idx + 2] === '-' &&
      (idx === 0 || !/[a-z0-9]/.test(lower[idx - 1] ?? ''))
    ) {
      return true;
    }
  }
  return (
    lower.includes('bearer') ||
    lower.includes('api_key') ||
    lower.includes('apikey') ||
    lower.includes('authorization') ||
    lower.includes('secret') ||
    lower.includes('password') ||
    lower.includes('token') ||
    lower.includes('prompt') ||
    lower.includes('instruction')
  );
}

function cleanPresenceToken(value: unknown, maxBytes: number): string | null {
  if (typeof value !== 'string') {
    return null;
  }
  if (
    value.length === 0 ||
    value.trim() !== value ||
    UTF8_ENCODER.encode(value).byteLength > maxBytes ||
    !/^[A-Za-z0-9_.:-]+$/.test(value) ||
    containsPresenceSensitiveMarker(value.toLowerCase())
  ) {
    return null;
  }
  return value;
}

function cleanOptionalPresenceToken(
  value: unknown,
  maxBytes: number,
): string | null | undefined {
  if (value === null || value === undefined) {
    return null;
  }
  const clean = cleanPresenceToken(value, maxBytes);
  return clean === null ? undefined : clean;
}

function cleanStrictOptionalNonNegativeInt(value: unknown): number | null | undefined {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    return undefined;
  }
  return value;
}

function cleanStrictOptionalPositiveInt(value: unknown): number | null | undefined {
  if (value === null || value === undefined) {
    return null;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value <= 0) {
    return undefined;
  }
  return value;
}

function cleanStrictPresenceMaxSampleAgeMs(value: unknown): number | undefined {
  if (value === undefined) {
    return MAX_WORKSPACE_BACKLOG_PRESENCE_SAMPLE_AGE_MS;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    return undefined;
  }
  return value;
}

function normalizeChatWorkPresence(raw: unknown): ChatWorkPresence | null {
  if (!isRecord(raw)) {
    return null;
  }
  const itemId = cleanPresenceToken(raw.item_id, 128);
  const executionRef = cleanPresenceToken(raw.execution_ref, 512);
  const approvalId = cleanPresenceToken(raw.approval_id, 128);
  const taskId = cleanPresenceToken(raw.task_id, 128);
  const runId = cleanPresenceToken(raw.run_id, 128);
  const workerId = cleanPresenceToken(raw.worker_id, 128);
  const claimId = cleanOptionalPresenceToken(raw.claim_id, 128);
  const hostInstanceId = cleanOptionalPresenceToken(raw.host_instance_id, 128);
  const invocationId = cleanOptionalPresenceToken(raw.invocation_id, 128);
  const sequence = cleanStrictOptionalNonNegativeInt(raw.sequence);
  const availability =
    raw.availability === 'live' ||
    raw.availability === 'non_live' ||
    raw.availability === 'unavailable'
      ? raw.availability
      : null;
  const freshness =
    raw.freshness === 'fresh' ||
    raw.freshness === 'stale' ||
    raw.freshness === 'not_applicable'
      ? raw.freshness
      : null;
  const sampledAtMs = cleanStrictOptionalPositiveInt(raw.sampled_at_ms);
  const sampleAgeMs = cleanStrictOptionalNonNegativeInt(raw.sample_age_ms);
  const maxSampleAgeMs = cleanStrictPresenceMaxSampleAgeMs(raw.max_sample_age_ms);
  const expiresAtMs = cleanStrictOptionalPositiveInt(raw.expires_at_ms);
  const rawLive =
    raw.live === undefined ? false : typeof raw.live === 'boolean' ? raw.live : undefined;
  if (
    itemId === null ||
    executionRef === null ||
    approvalId === null ||
    taskId === null ||
    runId === null ||
    workerId === null ||
    claimId === undefined ||
    hostInstanceId === undefined ||
    invocationId === undefined ||
    sequence === undefined ||
    availability === null ||
    freshness === null ||
    sampledAtMs === undefined ||
    sampleAgeMs === undefined ||
    maxSampleAgeMs === undefined ||
    expiresAtMs === undefined ||
    rawLive === undefined
  ) {
    return null;
  }
  return {
    item_id: itemId,
    execution_ref: executionRef,
    approval_id: approvalId,
    task_id: taskId,
    run_id: runId,
    worker_id: workerId,
    claim_id: claimId,
    host_instance_id: hostInstanceId,
    invocation_id: invocationId,
    sequence,
    availability,
    freshness,
    live: rawLive && availability === 'live' && freshness === 'fresh',
    sampled_at_ms: sampledAtMs,
    sample_age_ms: sampleAgeMs,
    max_sample_age_ms: maxSampleAgeMs,
    expires_at_ms: expiresAtMs,
  };
}

function compareChatWorkEvents(left: ChatWorkEvent, right: ChatWorkEvent): number {
  if (left.sequence !== right.sequence) {
    return left.sequence - right.sequence;
  }
  const leftRecorded = cleanOptionalTimestamp(left.recorded_at_ms) ?? 0;
  const rightRecorded = cleanOptionalTimestamp(right.recorded_at_ms) ?? 0;
  if (leftRecorded !== rightRecorded) {
    return leftRecorded - rightRecorded;
  }
  if (left.event_id !== right.event_id) {
    return left.event_id < right.event_id ? -1 : 1;
  }
  return left.revision - right.revision;
}

function capChatWorkTail<T>(
  items: readonly T[],
  max: number,
): { items: T[]; omitted: number } {
  if (items.length <= max) {
    return { items: Array.from(items), omitted: 0 };
  }
  const omitted = items.length - max;
  return { items: Array.from(items.slice(omitted)), omitted };
}

function capChatWorkHead<T>(
  items: readonly T[],
  max: number,
): { items: T[]; omitted: number } {
  if (items.length <= max) {
    return { items: Array.from(items), omitted: 0 };
  }
  return { items: Array.from(items.slice(0, max)), omitted: items.length - max };
}

/**
 * Reconciles duplicate raw item rows by exact binding/item identity before the
 * bounded window. A duplicate is an omission; only a strictly newer revision
 * replaces the retained revision and its matching status.
 */
function reconcileChatWorkItems(
  items: readonly ChatWorkItem[],
): { items: ChatWorkItem[]; omitted: number } {
  const byIdentity = new Map<string, ChatWorkItem>();
  let omitted = 0;
  for (const item of items) {
    const key = `${item.binding_id}\u0000${item.item_id}`;
    const existing = byIdentity.get(key);
    if (existing === undefined) {
      byIdentity.set(key, item);
      continue;
    }
    omitted += 1;
    if (item.revision > existing.revision) {
      byIdentity.set(key, item);
    }
  }
  return { items: Array.from(byIdentity.values()), omitted };
}

function chatWorkPresenceEpochKey(
  presence: ChatWorkPresence,
  invocationId: string,
): string {
  return [
    presence.host_instance_id === null ? '0:' : `1:${presence.host_instance_id}`,
    `1:${invocationId}`,
    presence.claim_id === null ? '0:' : `1:${presence.claim_id}`,
  ].join('\u0000');
}

function chatWorkPresenceStateRank(presence: ChatWorkPresence): number {
  if (presence.availability === 'non_live') {
    return 3;
  }
  if (
    presence.live === true &&
    presence.availability === 'live' &&
    presence.freshness === 'fresh'
  ) {
    return 2;
  }
  if (presence.availability === 'unavailable' && presence.freshness !== 'stale') {
    return 1;
  }
  return 0;
}

function chatWorkPresenceAvailabilityRank(
  availability: ChatWorkPresence['availability'],
): number {
  if (availability === 'non_live') {
    return 2;
  }
  if (availability === 'live') {
    return 1;
  }
  return 0;
}

function chatWorkPresenceFreshnessRank(
  freshness: ChatWorkPresence['freshness'],
): number {
  if (freshness === 'fresh') {
    return 2;
  }
  if (freshness === 'not_applicable') {
    return 1;
  }
  return 0;
}

function compareOptionalNumberDesc(left: number | null, right: number | null): number {
  if (left !== null && right !== null) {
    return left === right ? 0 : left > right ? -1 : 1;
  }
  if (left !== null) {
    return -1;
  }
  if (right !== null) {
    return 1;
  }
  return 0;
}

function compareOptionalNumberAsc(left: number | null, right: number | null): number {
  if (left !== null && right !== null) {
    return left === right ? 0 : left < right ? -1 : 1;
  }
  if (left !== null) {
    return -1;
  }
  if (right !== null) {
    return 1;
  }
  return 0;
}

function compareOptionalStringsUtf8SomeFirst(
  left: string | null,
  right: string | null,
): number {
  if (left !== null && right !== null) {
    return compareStringsUtf8(left, right);
  }
  if (left !== null) {
    return -1;
  }
  if (right !== null) {
    return 1;
  }
  return 0;
}

function compareChatWorkPresenceWithinEpoch(
  left: ChatWorkPresence,
  right: ChatWorkPresence,
): number {
  return (
    compareOptionalNumberDesc(left.sequence, right.sequence) ||
    compareOptionalNumberDesc(left.sampled_at_ms, right.sampled_at_ms) ||
    chatWorkPresenceStateRank(right) - chatWorkPresenceStateRank(left) ||
    compareOptionalNumberDesc(left.expires_at_ms, right.expires_at_ms) ||
    compareOptionalNumberAsc(left.sample_age_ms, right.sample_age_ms) ||
    (left.max_sample_age_ms === right.max_sample_age_ms
      ? 0
      : left.max_sample_age_ms > right.max_sample_age_ms
        ? -1
        : 1) ||
    chatWorkPresenceAvailabilityRank(right.availability) -
      chatWorkPresenceAvailabilityRank(left.availability) ||
    chatWorkPresenceFreshnessRank(right.freshness) -
      chatWorkPresenceFreshnessRank(left.freshness) ||
    (left.live === right.live ? 0 : left.live ? -1 : 1)
  );
}

function compareChatWorkPresenceCrossEpoch(
  left: ChatWorkPresence,
  right: ChatWorkPresence,
): number {
  return (
    compareOptionalNumberDesc(left.sampled_at_ms, right.sampled_at_ms) ||
    chatWorkPresenceStateRank(right) - chatWorkPresenceStateRank(left) ||
    compareOptionalNumberDesc(left.sequence, right.sequence) ||
    compareOptionalNumberDesc(left.expires_at_ms, right.expires_at_ms) ||
    compareOptionalNumberAsc(left.sample_age_ms, right.sample_age_ms) ||
    (left.max_sample_age_ms === right.max_sample_age_ms
      ? 0
      : left.max_sample_age_ms > right.max_sample_age_ms
        ? -1
        : 1) ||
    chatWorkPresenceAvailabilityRank(right.availability) -
      chatWorkPresenceAvailabilityRank(left.availability) ||
    chatWorkPresenceFreshnessRank(right.freshness) -
      chatWorkPresenceFreshnessRank(left.freshness) ||
    (left.live === right.live ? 0 : left.live ? -1 : 1) ||
    compareOptionalStringsUtf8SomeFirst(left.host_instance_id, right.host_instance_id) ||
    compareOptionalStringsUtf8SomeFirst(left.invocation_id, right.invocation_id) ||
    compareOptionalStringsUtf8SomeFirst(left.claim_id, right.claim_id)
  );
}

function compareChatWorkPresenceListOrder(
  left: ChatWorkPresence,
  right: ChatWorkPresence,
): number {
  return (
    compareOptionalNumberDesc(left.sampled_at_ms, right.sampled_at_ms) ||
    compareOptionalNumberDesc(left.sequence, right.sequence) ||
    (left.live === right.live ? 0 : left.live ? -1 : 1) ||
    chatWorkPresenceStateRank(right) - chatWorkPresenceStateRank(left) ||
    compareStringsUtf8(left.item_id, right.item_id) ||
    compareStringsUtf8(left.execution_ref, right.execution_ref) ||
    compareStringsUtf8(left.approval_id, right.approval_id) ||
    compareStringsUtf8(left.task_id, right.task_id) ||
    compareStringsUtf8(left.run_id, right.run_id) ||
    compareStringsUtf8(left.worker_id, right.worker_id) ||
    compareOptionalStringsUtf8SomeFirst(left.host_instance_id, right.host_instance_id) ||
    compareOptionalStringsUtf8SomeFirst(left.invocation_id, right.invocation_id) ||
    compareOptionalStringsUtf8SomeFirst(left.claim_id, right.claim_id)
  );
}

function reconcileChatWorkPresenceAttempt(
  samples: readonly ChatWorkPresence[],
): { winner: ChatWorkPresence; omitted: number } | null {
  if (samples.length === 0) {
    return null;
  }
  const omitted = samples.length - 1;
  const sequencedByEpoch = new Map<string, ChatWorkPresence>();
  const crossEpochCandidates: ChatWorkPresence[] = [];

  for (const sample of samples) {
    if (sample.invocation_id !== null && sample.sequence !== null) {
      const epochKey = chatWorkPresenceEpochKey(sample, sample.invocation_id);
      const existing = sequencedByEpoch.get(epochKey);
      if (
        existing === undefined ||
        compareChatWorkPresenceWithinEpoch(sample, existing) < 0
      ) {
        sequencedByEpoch.set(epochKey, sample);
      }
    } else {
      crossEpochCandidates.push(sample);
    }
  }

  for (const winner of sequencedByEpoch.values()) {
    crossEpochCandidates.push(winner);
  }

  let best: ChatWorkPresence | null = null;
  for (const candidate of crossEpochCandidates) {
    if (best === null || compareChatWorkPresenceCrossEpoch(candidate, best) < 0) {
      best = candidate;
    }
  }
  return best === null ? null : { winner: best, omitted };
}

/**
 * Reconciles duplicate samples of the same immutable Worker attempt using
 * two-stage epoch-aware ordering (`sequence` within a concrete invocation
 * epoch, wall-clock `sampled_at_ms` across epochs) before liveness/state
 * tie-breakers, then sorts distinct winning attempts deterministically before
 * the bounded per-chat cap. Distinct attempts remain isolated.
 */
function reconcileChatWorkPresence(
  presence: readonly ChatWorkPresence[],
): { presence: ChatWorkPresence[]; omitted: number } {
  const byAttempt = new Map<string, ChatWorkPresence[]>();
  for (const entry of presence) {
    const key = chatWorkPresenceJoinKey(
      entry.item_id,
      entry.execution_ref,
      entry.approval_id,
      entry.task_id,
      entry.run_id,
      entry.worker_id,
    );
    const group = byAttempt.get(key);
    if (group === undefined) {
      byAttempt.set(key, [entry]);
    } else {
      group.push(entry);
    }
  }
  const winners: ChatWorkPresence[] = [];
  let omitted = 0;
  for (const group of byAttempt.values()) {
    const reconciled = reconcileChatWorkPresenceAttempt(group);
    if (reconciled !== null) {
      winners.push(reconciled.winner);
      omitted += reconciled.omitted;
    }
  }
  winners.sort(compareChatWorkPresenceListOrder);
  return { presence: winners, omitted };
}

function hasTrustworthyChatWorkPresenceOrigin(
  presence: ChatWorkPresence,
): boolean {
  return presence.host_instance_id !== null && presence.invocation_id !== null;
}

function sameTrustworthyChatWorkPresenceOrigin(
  left: ChatWorkPresence,
  right: ChatWorkPresence,
): boolean {
  return (
    hasTrustworthyChatWorkPresenceOrigin(left) &&
    hasTrustworthyChatWorkPresenceOrigin(right) &&
    left.host_instance_id === right.host_instance_id &&
    left.invocation_id === right.invocation_id &&
    left.claim_id === right.claim_id
  );
}

/**
 * Decides whether a previously accepted Worker presence sample must be retained
 * over an incoming refresh sample. Reconciliation is restricted to the exact
 * same immutable attempt identity and the exact same trustworthy host,
 * invocation, and claim epoch, and never renews or extends the retained
 * sample's original timestamps or expiry.
 */
export function shouldRetainPreviousChatWorkPresence(
  previous: ChatWorkPresence,
  incoming: ChatWorkPresence,
): boolean {
  if (
    chatWorkPresenceJoinKey(
      previous.item_id,
      previous.execution_ref,
      previous.approval_id,
      previous.task_id,
      previous.run_id,
      previous.worker_id,
    ) !==
    chatWorkPresenceJoinKey(
      incoming.item_id,
      incoming.execution_ref,
      incoming.approval_id,
      incoming.task_id,
      incoming.run_id,
      incoming.worker_id,
    )
  ) {
    return false;
  }
  if (!sameTrustworthyChatWorkPresenceOrigin(previous, incoming)) {
    return false;
  }
  if (previous.sequence !== null && incoming.sequence !== null) {
    if (incoming.sequence < previous.sequence) {
      return true;
    }
    if (incoming.sequence > previous.sequence) {
      return false;
    }
    if (previous.sampled_at_ms !== null && incoming.sampled_at_ms !== null) {
      if (incoming.sampled_at_ms < previous.sampled_at_ms) {
        return true;
      }
      if (incoming.sampled_at_ms > previous.sampled_at_ms) {
        return false;
      }
      return compareChatWorkPresenceWithinEpoch(previous, incoming) < 0;
    }
    return (
      previous.availability === 'non_live' &&
      incoming.availability !== 'non_live'
    );
  }
  if (previous.sampled_at_ms !== null && incoming.sampled_at_ms !== null) {
    return incoming.sampled_at_ms < previous.sampled_at_ms;
  }
  return false;
}

/**
 * Guards per-chat Worker presence entries on background refreshes so a newer
 * overall snapshot cannot overwrite a still-valid exact Worker sample with an
 * older sample from the same trustworthy host/invocation/claim epoch.
 *
 * Omitted presence entries are never resurrected, terminal executions always
 * win immediately, and foreign runs, restarted hosts, different epochs, and
 * unavailable sources remain strictly isolated.
 */
export function reconcileRefreshChatWorkPresenceEntries(
  currentChatWork: readonly WorkspaceChatWork[],
  incomingChatWork: readonly WorkspaceChatWork[],
  unavailableSourceIds: ReadonlySet<string> = new Set(),
): { chatWork: WorkspaceChatWork[]; replaced: boolean } {
  if (currentChatWork.length === 0 || incomingChatWork.length === 0) {
    return { chatWork: Array.from(incomingChatWork), replaced: false };
  }

  const currentPresenceByChat = new Map<string, Map<string, ChatWorkPresence>>();
  for (const entry of currentChatWork) {
    if (entry.availability !== 'available') {
      continue;
    }
    const chatKey = formatWorkspaceChatIdentityKey(entry.identity);
    if (chatKey === null) {
      continue;
    }
    const normalized: ChatWorkPresence[] = [];
    for (const raw of entry.worker_presence) {
      const clean = normalizeChatWorkPresence(raw);
      if (clean !== null) {
        normalized.push(clean);
      }
    }
    if (normalized.length === 0) {
      continue;
    }
    const byAttempt =
      currentPresenceByChat.get(chatKey) ?? new Map<string, ChatWorkPresence>();
    for (const presence of reconcileChatWorkPresence(normalized).presence) {
      const attemptKey = chatWorkPresenceJoinKey(
        presence.item_id,
        presence.execution_ref,
        presence.approval_id,
        presence.task_id,
        presence.run_id,
        presence.worker_id,
      );
      const existing = byAttempt.get(attemptKey);
      if (existing === undefined) {
        byAttempt.set(attemptKey, presence);
      } else {
        const reconciled = reconcileChatWorkPresenceAttempt([existing, presence]);
        if (reconciled !== null) {
          byAttempt.set(attemptKey, reconciled.winner);
        }
      }
    }
    if (byAttempt.size > 0) {
      currentPresenceByChat.set(chatKey, byAttempt);
    }
  }

  if (currentPresenceByChat.size === 0) {
    return { chatWork: Array.from(incomingChatWork), replaced: false };
  }

  let replaced = false;
  const nextChatWork = incomingChatWork.map((incomingWork) => {
    if (
      incomingWork.availability !== 'available' ||
      incomingWork.worker_presence.length === 0 ||
      unavailableSourceIds.has(incomingWork.identity.source_id)
    ) {
      return incomingWork;
    }
    const chatKey = formatWorkspaceChatIdentityKey(incomingWork.identity);
    if (chatKey === null) {
      return incomingWork;
    }
    const prevByAttempt = currentPresenceByChat.get(chatKey);
    if (prevByAttempt === undefined || prevByAttempt.size === 0) {
      return incomingWork;
    }

    const incomingItemsById = new Map<string, ChatWorkItem>();
    for (const item of reconcileChatWorkItems(incomingWork.items).items) {
      if (item.binding_id === incomingWork.identity.binding_id) {
        incomingItemsById.set(item.item_id, item);
      }
    }

    const rawExecutions = incomingWork.worker_executions ?? [];
    const attemptIndex = buildChatWorkExecutionAttemptIndex(rawExecutions);
    const executionByJoinKey = new Map<string, ChatWorkExecution>();
    for (const execution of rawExecutions) {
      const joinKey = chatWorkExecutionJoinKey(
        execution.item_id,
        execution.execution_ref,
      );
      if (attemptIndex.conflictingExecutions.has(joinKey)) {
        continue;
      }
      const existing = executionByJoinKey.get(joinKey);
      if (
        existing === undefined ||
        executionRecordRank(execution) > executionRecordRank(existing)
      ) {
        executionByJoinKey.set(joinKey, execution);
      }
    }

    let entryReplaced = false;
    const nextPresence = incomingWork.worker_presence.map((rawPresence) => {
      const incoming = normalizeChatWorkPresence(rawPresence);
      if (incoming === null) {
        return rawPresence;
      }
      const ownerItem = incomingItemsById.get(incoming.item_id);
      if (
        ownerItem === undefined ||
        ownerItem.kind !== 'worker' ||
        ownerItem.binding_id !== incomingWork.identity.binding_id ||
        ownerItem.status !== 'doing' ||
        ownerItem.current_execution_ref !== incoming.execution_ref
      ) {
        return rawPresence;
      }
      if (!doesChatWorkPresenceMatchExecutionAttempt(incoming, attemptIndex)) {
        return rawPresence;
      }
      const joinKey = chatWorkExecutionJoinKey(
        incoming.item_id,
        incoming.execution_ref,
      );
      const execution = executionByJoinKey.get(joinKey);
      if (execution !== undefined) {
        const statusKey = resolveChatWorkExecutionStatus(execution, ownerItem);
        if (isTerminalChatWorkExecution(statusKey)) {
          return rawPresence;
        }
      }
      const attemptKey = chatWorkPresenceJoinKey(
        incoming.item_id,
        incoming.execution_ref,
        incoming.approval_id,
        incoming.task_id,
        incoming.run_id,
        incoming.worker_id,
      );
      const previous = prevByAttempt.get(attemptKey);
      if (
        previous !== undefined &&
        shouldRetainPreviousChatWorkPresence(previous, incoming)
      ) {
        entryReplaced = true;
        replaced = true;
        return previous;
      }
      return rawPresence;
    });

    if (!entryReplaced) {
      return incomingWork;
    }
    return {
      ...incomingWork,
      worker_presence: nextPresence,
    };
  });

  return { chatWork: nextChatWork, replaced };
}

export interface ChatWorkBoundsView {
  itemsOmitted: number;
  eventsOmitted: number;
  presenceOmitted: number;
  executionsOmitted: number;
  decisionBadgesOmitted?: number;
}

export interface WorkspaceChatWorkSelection {
  chatKey: string | null;
  identity: WorkspaceChatIdentity | null;
  availability: 'available' | 'unavailable';
  statusCounts?: WorkspaceBacklogStatusCounts;
  items: ChatWorkItem[];
  events: ChatWorkEvent[];
  presence: ChatWorkPresence[];
  executions: ChatWorkExecution[];
  decisionBadges?: ChatWorkDecisionBadge[];
  bounds: ChatWorkBoundsView;
  notices: string[];
  unavailableReason: string | null;
}

function emptyChatWorkSelection(
  identity: WorkspaceChatIdentity | null,
  reason: string | null,
): WorkspaceChatWorkSelection {
  return {
    chatKey: identity !== null ? formatWorkspaceChatIdentityKey(identity) : null,
    identity,
    availability: 'unavailable',
    items: [],
    events: [],
    presence: [],
    executions: [],
    decisionBadges: [],
    bounds: {
      itemsOmitted: 0,
      eventsOmitted: 0,
      presenceOmitted: 0,
      executionsOmitted: 0,
      decisionBadgesOmitted: 0,
    },
    notices: reason !== null ? [reason] : [],
    unavailableReason: reason,
  };
}

/**
 * Reads the additive `WorkspaceSnapshot.chat_work` section without requiring the
 * shared DTO integration to be present in this frontend worktree. Missing data
 * is treated as unavailable, never as inferred legacy job/message state.
 */
export function readWorkspaceChatWork(snapshot: unknown): readonly ChatWorkCandidate[] {
  if (!isRecord(snapshot)) {
    return [];
  }
  return chatWorkCandidates(snapshot.chat_work);
}

function cleanExecutionId(value: unknown): string | null {
  if (typeof value !== 'string') {
    return null;
  }
  const clean = sanitizeWorkspaceSelectionToken(value);
  if (
    clean === null ||
    clean !== value ||
    UTF8_ENCODER.encode(clean).byteLength > 128 ||
    !/^[A-Za-z0-9_.:-]+$/.test(clean)
  ) {
    return null;
  }
  return clean;
}

function cleanExecutionMetadataText(value: unknown): string | null {
  const clean = sanitizeWorkspaceSelectionToken(value);
  if (clean === null) {
    return null;
  }
  if (/^(unknown|not_reported|not reported|n\/a|none)$/i.test(clean)) {
    return null;
  }
  return clean;
}

function cleanExecutionToken(value: unknown): string | null {
  if (typeof value !== 'string') {
    return null;
  }
  const trimmed = value.trim();
  const clean = sanitizeWorkspaceSelectionToken(value);
  if (
    trimmed.length === 0 ||
    clean === null ||
    clean !== trimmed ||
    UTF8_ENCODER.encode(clean).byteLength > 128 ||
    !/^[A-Za-z0-9_.-]+$/.test(clean)
  ) {
    return null;
  }
  return clean.toLowerCase();
}

const TERMINAL_EXECUTION_STATUS_TOKENS: ReadonlySet<string> = new Set([
  'completed',
  'failed',
  'cancelled',
  'timed_out',
  'unknown',
]);

const TERMINAL_EXECUTION_ACCEPTANCE_TOKENS: ReadonlySet<string> = new Set([
  'accepted',
  'verified_accepted',
  'rejected',
  'rejected_by_diff_gate',
  'execution_failed',
]);

function executionRecordRank(execution: ChatWorkExecution): number {
  const status = execution.worker_status?.toLowerCase() ?? '';
  const acceptance = execution.acceptance?.toLowerCase() ?? '';
  let rank = 0;
  if (
    execution.outcome !== null ||
    execution.finished_at_ms !== null ||
    TERMINAL_EXECUTION_STATUS_TOKENS.has(status) ||
    TERMINAL_EXECUTION_ACCEPTANCE_TOKENS.has(acceptance)
  ) {
    rank += 1_000;
  }
  if (execution.outcome !== null) {
    rank += execution.outcome === 'unknown' ? 64 : 192;
  }
  if (execution.worker_status !== null) {
    rank += 64;
  }
  if (execution.acceptance !== null) {
    rank += 32;
  }
  if (execution.duration_ms !== null) {
    rank += 16;
  }
  if (execution.finished_at_ms !== null) {
    rank += 8;
  }
  if (execution.started_at_ms !== null) {
    rank += 4;
  }
  if (execution.observed_model !== null) {
    rank += 2;
  }
  if (execution.observed_effort !== null) {
    rank += 1;
  }
  return rank;
}

function chatWorkExecutionJoinKey(itemId: string, executionRef: string): string {
  return `${itemId}\u0000${executionRef}`;
}

/**
 * Immutable attempt identity used to decide whether two execution records may
 * enrich one footer. Only rows with the same full identity may be ranked and
 * merged; the control chat binding is not part of this comparison and never
 * replaces the approved-host session binding.
 */
function chatWorkExecutionIdentityKey(execution: ChatWorkExecution): string {
  return [
    execution.item_id,
    execution.execution_ref,
    execution.approval_id,
    execution.task_id,
    execution.session_binding_id,
    execution.run_id,
    execution.worker_id,
  ].join('\u0000');
}

/**
 * Pairs a presence sample with metadata only when every available immutable
 * identity field matches exactly. The presence wire record has no
 * `session_binding_id`, so the approved-host runtime binding is never compared
 * with (or substituted by) the control chat binding.
 */
function chatWorkPresenceJoinKey(
  itemId: string,
  executionRef: string,
  approvalId: string,
  taskId: string,
  runId: string,
  workerId: string,
): string {
  return [itemId, executionRef, approvalId, taskId, runId, workerId].join('\u0000');
}

function compareChatWorkExecutions(
  left: ChatWorkExecution,
  right: ChatWorkExecution,
): number {
  const leftStarted = left.started_at_ms ?? Number.MIN_SAFE_INTEGER;
  const rightStarted = right.started_at_ms ?? Number.MIN_SAFE_INTEGER;
  if (leftStarted !== rightStarted) {
    return leftStarted - rightStarted;
  }
  if (left.item_id !== right.item_id) {
    return left.item_id < right.item_id ? -1 : 1;
  }
  if (left.execution_ref !== right.execution_ref) {
    return left.execution_ref < right.execution_ref ? -1 : 1;
  }
  return 0;
}

function normalizeChatWorkExecutionRecord(
  raw: unknown,
  identity: WorkspaceChatIdentity,
  itemById: ReadonlyMap<string, ChatWorkItem>,
  eventExecutionKeys: ReadonlySet<string>,
): ChatWorkExecution | null {
  if (!isRecord(raw)) {
    return null;
  }
  const itemId = cleanExecutionId(raw.item_id);
  const executionRef = cleanExecutionId(raw.execution_ref);
  const approvalId = cleanExecutionId(raw.approval_id);
  const taskId = cleanExecutionId(raw.task_id);
  const sessionBindingId = cleanExecutionId(raw.session_binding_id);
  const runId = cleanExecutionId(raw.run_id);
  const workerId = cleanExecutionId(raw.worker_id);
  if (
    itemId === null ||
    executionRef === null ||
    approvalId === null ||
    taskId === null ||
    sessionBindingId === null ||
    runId === null ||
    workerId === null
  ) {
    return null;
  }
  if (
    [itemId, executionRef, approvalId, taskId, sessionBindingId, runId, workerId].includes(
      'unknown',
    )
  ) {
    return null;
  }
  // The control chat binding and the approved-host runtime binding are distinct
  // and both are frozen at dispatch. Never require them to be equal or replace
  // the runtime binding with the control binding.
  const item = itemById.get(itemId);
  if (item !== undefined) {
    if (item.binding_id !== identity.binding_id || item.kind !== 'worker') {
      return null;
    }
  } else if (
    !eventExecutionKeys.has(chatWorkExecutionJoinKey(itemId, executionRef))
  ) {
    // An item may have left the bounded item window while its retained event
    // still proves this exact attempt. Metadata without either join is refused.
    return null;
  }

  const startedAtMs = cleanOptionalPositiveTimestamp(raw.started_at_ms);
  const rawFinishedAtMs = cleanOptionalPositiveTimestamp(raw.finished_at_ms);
  const finishedAtMs =
    startedAtMs !== null &&
    rawFinishedAtMs !== null &&
    rawFinishedAtMs < startedAtMs
      ? null
      : rawFinishedAtMs;
  const outcomeToken = cleanExecutionToken(raw.outcome);
  const outcome: ChatWorkExecution['outcome'] =
    outcomeToken === 'success' || outcomeToken === 'failure' || outcomeToken === 'unknown'
      ? outcomeToken
      : null;

  return {
    item_id: itemId,
    execution_ref: executionRef,
    approval_id: approvalId,
    task_id: taskId,
    session_binding_id: sessionBindingId,
    run_id: runId,
    worker_id: workerId,
    provider: cleanExecutionMetadataText(raw.provider),
    requested_model: cleanExecutionMetadataText(raw.requested_model),
    observed_model: cleanExecutionMetadataText(raw.observed_model),
    requested_effort: cleanExecutionMetadataText(raw.requested_effort),
    observed_effort: cleanExecutionMetadataText(raw.observed_effort),
    worker_status: cleanExecutionToken(raw.worker_status),
    started_at_ms: startedAtMs,
    finished_at_ms: finishedAtMs,
    duration_ms: cleanNonNegativeIntOrNull(raw.duration_ms),
    outcome,
    acceptance: cleanExecutionToken(raw.acceptance),
  };
}

function normalizeChatWorkExecutions(
  raw: unknown,
  identity: WorkspaceChatIdentity,
  itemById: ReadonlyMap<string, ChatWorkItem>,
  eventExecutionKeys: ReadonlySet<string>,
): { executions: ChatWorkExecution[]; omitted: number } {
  if (!Array.isArray(raw)) {
    return { executions: [], omitted: 0 };
  }
  let omitted = 0;
  interface ExecutionGroup {
    identityKey: string;
    selected: ChatWorkExecution | null;
    rows: number;
    conflicted: boolean;
  }
  const groups = new Map<string, ExecutionGroup>();
  for (const entry of raw) {
    const execution = normalizeChatWorkExecutionRecord(
      entry,
      identity,
      itemById,
      eventExecutionKeys,
    );
    if (execution === null) {
      omitted += 1;
      continue;
    }
    const key = chatWorkExecutionJoinKey(execution.item_id, execution.execution_ref);
    const identityKey = chatWorkExecutionIdentityKey(execution);
    const group = groups.get(key);
    if (group === undefined) {
      groups.set(key, {
        identityKey,
        selected: execution,
        rows: 1,
        conflicted: false,
      });
      continue;
    }
    group.rows += 1;
    if (group.conflicted) {
      // A later row must never resurrect a quarantined attempt.
      omitted += 1;
      continue;
    }
    if (group.identityKey !== identityKey) {
      // Immutable approval/task/session/run/worker identity contradicted this
      // same item/execution ref: refuse the whole group instead of ranking it.
      omitted += group.rows;
      group.conflicted = true;
      group.selected = null;
      continue;
    }
    const existing = group.selected;
    if (
      existing === null ||
      executionRecordRank(execution) > executionRecordRank(existing)
    ) {
      group.selected = execution;
    }
  }
  const ordered = Array.from(groups.values())
    .filter(
      (group): group is ExecutionGroup & { selected: ChatWorkExecution } =>
        !group.conflicted && group.selected !== null,
    )
    .map((group) => group.selected)
    .sort(compareChatWorkExecutions);
  const capped = capChatWorkTail(ordered, MAX_CHAT_WORK_EXECUTIONS);
  return {
    executions: capped.items,
    omitted: omitted + capped.omitted,
  };
}

function buildChatWorkSelectionFromWork(
  identity: WorkspaceChatIdentity,
  work: ChatWorkCandidate,
): WorkspaceChatWorkSelection {
  const chatKey = formatWorkspaceChatIdentityKey(identity);
  const rawBounds: Record<string, unknown> = isRecord(work.bounds) ? work.bounds : {};
  const availability: 'available' | 'unavailable' =
    work.availability === 'available' ? 'available' : 'unavailable';

  const rawItems: readonly unknown[] = Array.isArray(work.items) ? work.items : [];
  const usableItems = rawItems.filter(isUsableChatWorkItem);
  const itemResult = reconcileChatWorkItems(usableItems);
  const statusCounts = availability === 'available'
    ? normalizeWorkspaceBacklogStatusCounts(work.status_counts, itemResult.items)
    : undefined;
  const items = retainWorkspaceBacklogItems(itemResult.items, MAX_CHAT_WORK_ITEMS);
  const itemById = new Map<string, ChatWorkItem>(
    items.map((item) => [item.item_id, item] as const),
  );
  const itemOrderIndex = new Map<string, number>(
    items.map((item, idx) => [item.item_id, idx] as const),
  );

  const rawExecutions: readonly unknown[] = Array.isArray(work.worker_executions)
    ? work.worker_executions
    : [];
  const rawDecisionBadges: readonly unknown[] = Array.isArray(work.decision_badges)
    ? work.decision_badges
    : [];

  const rawEvents: readonly unknown[] = Array.isArray(work.events) ? work.events : [];
  const usableEvents = rawEvents.filter(isUsableChatWorkEvent).sort(compareChatWorkEvents);
  const dedupedEvents: ChatWorkEvent[] = [];
  const seenEventIds = new Set<string>();
  for (const event of usableEvents) {
    if (seenEventIds.has(event.event_id)) {
      continue;
    }
    seenEventIds.add(event.event_id);
    dedupedEvents.push(event);
  }
  const eventCap = capChatWorkTail(dedupedEvents, MAX_CHAT_WORK_EVENTS);
  const eventExecutionKeys = new Set<string>();
  for (const event of eventCap.items) {
    if (event.execution_ref !== null) {
      eventExecutionKeys.add(
        chatWorkExecutionJoinKey(event.item_id, event.execution_ref),
      );
    }
  }
  const executionResult = normalizeChatWorkExecutions(
    rawExecutions,
    identity,
    itemById,
    eventExecutionKeys,
  );
  const decisionBadgeResult = normalizeDecisionBadgeList(
    rawDecisionBadges,
    identity,
    itemById,
    itemOrderIndex,
  );

  const rawPresence: readonly unknown[] = Array.isArray(work.worker_presence)
    ? work.worker_presence
    : [];
  const usablePresence: ChatWorkPresence[] = [];
  for (const entry of rawPresence) {
    const normalized = normalizeChatWorkPresence(entry);
    if (normalized !== null) {
      usablePresence.push(normalized);
    }
  }
  const presenceResult = reconcileChatWorkPresence(usablePresence);
  const presenceCap = capChatWorkHead(presenceResult.presence, MAX_CHAT_WORK_PRESENCE);

  const itemsOmitted =
    cleanNonNegativeInt(rawBounds.items_omitted) +
    (rawItems.length - usableItems.length) +
    itemResult.omitted +
    (itemResult.items.length - items.length);
  const eventsOmitted =
    cleanNonNegativeInt(rawBounds.events_omitted) +
    (rawEvents.length - usableEvents.length) +
    eventCap.omitted;
  const presenceOmitted =
    cleanNonNegativeInt(rawBounds.presence_omitted) +
    (rawPresence.length - usablePresence.length) +
    presenceResult.omitted +
    presenceCap.omitted;
  const executionsOmitted =
    cleanNonNegativeInt(rawBounds.executions_omitted) + executionResult.omitted;
  const decisionBadgesOmitted =
    cleanNonNegativeInt(rawBounds.decision_badges_omitted) +
    decisionBadgeResult.omitted;

  const notices: string[] = [];
  if (availability === 'unavailable') {
    notices.push('Backlog data is currently unavailable for this chat.');
  }
  if (itemsOmitted > 0 && statusCounts === undefined) {
    notices.push(
      'This view shows a limited backlog. Status totals are unavailable.',
    );
  }
  if (eventsOmitted > 0) {
    notices.push(
      `${eventsOmitted} older stream ${eventsOmitted === 1 ? 'event is' : 'events are'} outside this bounded window.`,
    );
  }
  if (presenceOmitted > 0) {
    notices.push(
      `${presenceOmitted} worker presence ${presenceOmitted === 1 ? 'record is' : 'records are'} outside this bounded window.`,
    );
  }
  if (executionsOmitted > 0) {
    notices.push(
      `${executionsOmitted} worker execution ${executionsOmitted === 1 ? 'record is' : 'records are'} outside this bounded window.`,
    );
  }
  if (decisionBadgesOmitted > 0) {
    notices.push(
      `${decisionBadgesOmitted} decision advice ${decisionBadgesOmitted === 1 ? 'record is' : 'records are'} outside this bounded window.`,
    );
  }

  return {
    chatKey,
    identity,
    availability,
    ...(statusCounts === undefined ? {} : { statusCounts }),
    items,
    events: eventCap.items,
    presence: presenceCap.items,
    executions: executionResult.executions,
    decisionBadges: decisionBadgeResult.items,
    bounds: {
      itemsOmitted,
      eventsOmitted,
      presenceOmitted,
      executionsOmitted,
      decisionBadgesOmitted,
    },
    notices,
    unavailableReason:
      availability === 'unavailable'
        ? 'Backlog data is currently unavailable for this chat.'
        : null,
  };
}

/**
 * Selects the exact canonical chat identity after composing every raw row for
 * that identity. Titles, project labels, binding suffixes, session ids, and job
 * ids are never used as identity substitutes.
 */
export function selectWorkspaceChatWork(
  chatWork: unknown,
  identity: WorkspaceChatIdentity | null | undefined,
): WorkspaceChatWorkSelection {
  if (identity === null || identity === undefined || !isValidWorkspaceChatIdentity(identity)) {
    return emptyChatWorkSelection(null, 'Chat identity is unavailable.');
  }
  for (const candidate of mergeChatWorkCandidatesByIdentity(chatWork)) {
    if (workspaceChatIdentitiesEqual(candidate.identity, identity)) {
      return buildChatWorkSelectionFromWork(candidate.identity, candidate);
    }
  }
  return emptyChatWorkSelection(identity, 'No backlog data is recorded for this chat yet.');
}

export interface ChatWorkEventView {
  key: string;
  eventId: string;
  sequence: number;
  itemId: string;
  revision: number;
  action: string;
  actionLabel: string;
  recordedAtMs: number;
  title: string;
  status: ChatWorkStatus;
  statusLabel: string;
  executionRef: string | null;
  outcome: ChatWorkEventOutcome;
  note: string | null;
  tone: ChatWorkTone;
  workerExecution: ChatWorkExecutionSummaryView | null;
  decisionBadge?: ChatWorkDecisionBadge | null;
}

type PlanningRole = 'advisor' | 'orchestrator';
type PlanningEventStatus = 'started' | 'completed' | 'failed' | 'cancelled' | 'unknown';

const PLANNING_OPERATION_ROLES = new Map<string, PlanningRole>([
  ['coworker.planning.advisor', 'advisor'],
  ['coworker.planning.architect', 'advisor'],
  ['coworker.planning.orchestrator', 'orchestrator'],
]);

const PLANNING_EVENT_STATUS: Readonly<Record<PlanningEventStatus, { label: string; tone: ChatWorkTone }>> = {
  started: { label: 'Started', tone: 'neutral' },
  completed: { label: 'Completed', tone: 'success' },
  failed: { label: 'Failed', tone: 'danger' },
  cancelled: { label: 'Cancelled', tone: 'neutral' },
  unknown: { label: 'Outcome unknown', tone: 'neutral' },
};

interface PlanningEventView {
  key: string;
  eventId: string;
  sortAtMs: number;
  recordedAtMs: number;
  planningRole: PlanningRole;
  title: string;
  status: PlanningEventStatus;
  actionLabel: string;
  tone: ChatWorkTone;
  executor: ObservationExecutor | null;
  durationLabel: string | null;
}

type ChatActivityEventView = ChatWorkEventView | PlanningEventView;

function humanizeChatWorkAction(action: string): string {
  const words = action.replace(/[_-]+/g, ' ').trim();
  if (words.length === 0) {
    return 'Updated';
  }
  return `${words.charAt(0).toUpperCase()}${words.slice(1)}`;
}

function resolveChatWorkActionLabel(event: ChatWorkEvent): string {
  if (event.action === 'worker_outcome_recorded') {
    if (event.outcome === 'success') {
      return 'Awaiting check';
    }
    if (event.outcome === 'failure') {
      return 'Failed';
    }
    if (event.outcome === 'unknown') {
      return 'Outcome unknown';
    }
    return 'Result recorded';
  }
  return CHAT_WORK_ACTION_LABELS[event.action] ?? humanizeChatWorkAction(event.action);
}

function resolveChatWorkEventTone(event: ChatWorkEvent): ChatWorkTone {
  if (event.status === 'done' || event.action === 'completed') {
    return 'success';
  }
  if (event.status === 'blocked' || event.action === 'blocked') {
    return 'danger';
  }
  if (event.action === 'worker_outcome_recorded') {
    if (event.outcome === 'success') {
      return 'success';
    }
    if (event.outcome === 'failure') {
      return 'danger';
    }
    return 'neutral';
  }
  // Reservations, Doing, edits, and dispatch receipts never use Working or
  // attention tones; only actual live presence may do that elsewhere.
  return 'neutral';
}

export type ChatWorkExecutionStatusKey =
  | 'completed'
  | 'checking'
  | 'rejected'
  | 'failed'
  | 'timed_out'
  | 'cancelled'
  | 'unknown'
  | 'queued'
  | 'claimed'
  | 'dispatched'
  | 'started'
  | 'working'
  | 'unavailable'
  | 'cancelling';

export type ChatWorkExecutionDuration =
  | { readonly kind: 'final'; readonly durationMs: number }
  | { readonly kind: 'elapsed'; readonly startedAtMs: number }
  | { readonly kind: 'last_confirmed'; readonly elapsedMs: number };

/**
 * Compact, scope-verified execution metadata for one stream footer. Durable
 * execution state stays separate from live evidence: Working/Status unavailable
 * are resolved at render time from the exact presence record and current clock.
 */
export interface ChatWorkExecutionSummaryView {
  key: string;
  attemptKey?: string | null;
  executionRef: string;
  itemId: string;
  provider: string | null;
  modelRaw: string | null;
  model: string | null;
  effort: string | null;
  statusKey: ChatWorkExecutionStatusKey;
  statusLabel: string;
  tone: ChatWorkTone;
  duration: ChatWorkExecutionDuration | null;
  reviewScope?: { approvalId: string; taskId: string };
  finishedAtMs?: number | null;
  completedAtMs?: number | null;
  /** Additive current-clock inputs; older literal summaries may omit them. */
  startedAtMs?: number | null;
  presence?: ChatWorkPresence | null;
  itemStatus?: ChatWorkStatus | null;
  itemCurrentExecutionRef?: string | null;
}

const EXECUTION_STATUS_PRESENTATION: Readonly<
  Record<ChatWorkExecutionStatusKey, { label: string; tone: ChatWorkTone }>
> = {
  completed: { label: 'Completed', tone: 'success' },
  checking: { label: 'Awaiting check', tone: 'neutral' },
  rejected: { label: 'Rejected', tone: 'danger' },
  failed: { label: 'Failed', tone: 'danger' },
  timed_out: { label: 'Timed out', tone: 'danger' },
  cancelled: { label: 'Cancelled', tone: 'neutral' },
  unknown: { label: 'Unknown', tone: 'neutral' },
  queued: { label: 'Queued', tone: 'neutral' },
  claimed: { label: 'Claimed', tone: 'neutral' },
  dispatched: { label: 'Dispatched', tone: 'neutral' },
  started: { label: 'Started', tone: 'neutral' },
  working: { label: 'Started', tone: 'neutral' },
  unavailable: { label: 'Status unavailable', tone: 'neutral' },
  cancelling: { label: 'Cancelling', tone: 'attention' },
};

const CANCELLED_EXECUTION_TOKENS: ReadonlySet<string> = new Set([
  'cancelled',
  'canceled',
]);

const REJECTED_ACCEPTANCE_TOKENS: ReadonlySet<string> = new Set([
  'rejected',
  'rejected_by_diff_gate',
  'not_accepted',
]);

const CHECKING_ACCEPTANCE_TOKENS: ReadonlySet<string> = new Set([
  'accepted',
  'verified_accepted',
  'pending_review',
  'ready_for_review',
]);

const ACCEPTED_DONE_ACCEPTANCE_TOKENS: ReadonlySet<string> = new Set([
  'accepted',
  'verified_accepted',
]);

function lowerToken(value: string | null | undefined): string {
  return typeof value === 'string' ? value.trim().toLowerCase() : '';
}

function resolveChatWorkExecutionStatus(
  execution: ChatWorkExecution,
  item: ChatWorkItem | null,
): ChatWorkExecutionStatusKey {
  const workerStatus = lowerToken(execution.worker_status);
  const outcome = lowerToken(execution.outcome);
  const acceptance = lowerToken(execution.acceptance);

  const terminalNonSuccess =
    CANCELLED_EXECUTION_TOKENS.has(workerStatus) ||
    CANCELLED_EXECUTION_TOKENS.has(outcome) ||
    workerStatus === 'cancel_requested' ||
    workerStatus === 'timed_out' ||
    outcome === 'timed_out' ||
    outcome === 'failure' ||
    workerStatus === 'failed' ||
    acceptance === 'execution_failed' ||
    outcome === 'unknown' ||
    workerStatus === 'unknown';
  const technicallySuccessful =
    !terminalNonSuccess &&
    (outcome === 'success' ||
      workerStatus === 'completed' ||
      workerStatus === 'succeeded');
  const acceptedExecution =
    technicallySuccessful &&
    !REJECTED_ACCEPTANCE_TOKENS.has(acceptance) &&
    ACCEPTED_DONE_ACCEPTANCE_TOKENS.has(acceptance);
  const guardedDone =
    acceptedExecution ||
    (item !== null &&
      item.status === 'done' &&
      technicallySuccessful &&
      !REJECTED_ACCEPTANCE_TOKENS.has(acceptance) &&
      item.current_execution_ref === execution.execution_ref);
  if (guardedDone) {
    return 'completed';
  }

  if (
    CANCELLED_EXECUTION_TOKENS.has(workerStatus) ||
    CANCELLED_EXECUTION_TOKENS.has(outcome)
  ) {
    return 'cancelled';
  }
  if (workerStatus === 'cancel_requested') {
    return 'cancelling';
  }
  if (workerStatus === 'timed_out' || outcome === 'timed_out') {
    return 'timed_out';
  }
  if (
    outcome === 'failure' ||
    workerStatus === 'failed' ||
    acceptance === 'execution_failed'
  ) {
    return 'failed';
  }
  if (outcome === 'unknown' || workerStatus === 'unknown') {
    return 'unknown';
  }
  if (REJECTED_ACCEPTANCE_TOKENS.has(acceptance)) {
    return 'rejected';
  }
  if (
    outcome === 'success' ||
    workerStatus === 'completed' ||
    workerStatus === 'ready_for_review' ||
    workerStatus === 'succeeded' ||
    CHECKING_ACCEPTANCE_TOKENS.has(acceptance)
  ) {
    return 'checking';
  }
  if (workerStatus === 'queued') {
    return 'queued';
  }
  if (workerStatus === 'claimed') {
    return 'claimed';
  }
  return 'dispatched';
}

function isTerminalChatWorkExecution(statusKey: ChatWorkExecutionStatusKey): boolean {
  return (
    statusKey === 'completed' ||
    statusKey === 'checking' ||
    statusKey === 'rejected' ||
    statusKey === 'failed' ||
    statusKey === 'timed_out' ||
    statusKey === 'cancelled' ||
    statusKey === 'unknown'
  );
}

function resolveChatWorkExecutionDuration(
  execution: ChatWorkExecution,
  statusKey: ChatWorkExecutionStatusKey,
): ChatWorkExecutionDuration | null {
  const terminal = isTerminalChatWorkExecution(statusKey);
  if (terminal && execution.duration_ms !== null) {
    return { kind: 'final', durationMs: execution.duration_ms };
  }
  const startedAtMs = execution.started_at_ms;
  const finishedAtMs = execution.finished_at_ms;
  if (
    startedAtMs !== null &&
    finishedAtMs !== null &&
    finishedAtMs >= startedAtMs
  ) {
    return { kind: 'final', durationMs: finishedAtMs - startedAtMs };
  }
  if (terminal) {
    return null;
  }
  if (startedAtMs !== null) {
    return { kind: 'elapsed', startedAtMs };
  }
  return null;
}

function formatChatWorkExecutionDuration(
  duration: ChatWorkExecutionDuration | null,
  nowMs: number,
): string | null {
  if (duration === null) {
    return null;
  }
  if (duration.kind === 'final') {
    return formatDurationMs(duration.durationMs);
  }
  if (duration.kind === 'last_confirmed') {
    if (!Number.isFinite(duration.elapsedMs) || duration.elapsedMs < 0) {
      return null;
    }
    return `Elapsed ${formatDurationMs(Math.trunc(duration.elapsedMs))}`;
  }
  if (!Number.isFinite(nowMs)) {
    return null;
  }
  const elapsedMs = Math.trunc(nowMs) - duration.startedAtMs;
  if (elapsedMs < 0) {
    return null;
  }
  return `Elapsed ${formatDurationMs(elapsedMs)}`;
}

function formatConfirmedAgeLabel(
  confirmedAtMs: number | null,
  nowMs: number,
): string | null {
  if (
    confirmedAtMs === null ||
    !Number.isFinite(confirmedAtMs) ||
    !Number.isFinite(nowMs)
  ) {
    return null;
  }
  const ageMs = Math.trunc(nowMs) - Math.trunc(confirmedAtMs);
  if (ageMs < 0) {
    return null;
  }
  if (ageMs === 0) {
    return 'just now';
  }
  return `${formatDurationMs(ageMs)} ago`;
}

/**
 * Resolves a stored final/elapsed duration label. Footer liveness uses
 * `resolveChatWorkExecutionFooterState` so expired presence cannot keep ticking.
 */
export function resolveChatWorkExecutionDurationLabel(
  view: ChatWorkExecutionSummaryView,
  nowMs: number,
): string | null {
  return formatChatWorkExecutionDuration(view.duration, nowMs);
}

export interface ChatWorkExecutionFooterState {
  statusKey: ChatWorkExecutionStatusKey;
  statusLabel: string;
  statusAriaLabel?: string | null;
  statusTitle?: string | null;
  tone: ChatWorkTone;
  duration: ChatWorkExecutionDuration | null;
  durationLabel: string | null;
  durationAriaLabel?: string | null;
  durationTitle?: string | null;
}

/**
 * Bounded per-attempt continuity record anchored to the original confirmed live
 * Worker presence observation. Never grants fresh liveness, never extends
 * `expiresAtMs`, and never advances `lastConfirmedElapsedMs` during a gap.
 * Once brief-gap continuity ends (`briefGapClosed: true`), the record remains
 * solely as a scoped attempt-specific last-confirmed marker so empty
 * `worker_presence` resolves to `Status unavailable` instead of reverting to
 * `Dispatched`, without ever re-entering `Started`.
 */
export interface ChatWorkExecutionContinuityEntry {
  readonly attemptKey: string;
  readonly hostInstanceId: string | null;
  readonly invocationId: string | null;
  readonly claimId: string | null;
  readonly sequence: number | null;
  readonly sampledAtMs: number;
  readonly maxSampleAgeMs: number;
  readonly expiresAtMs: number;
  readonly lastConfirmedAtMs: number;
  readonly lastConfirmedElapsedMs: number | null;
  readonly briefGapClosed?: boolean;
}

export type ChatWorkExecutionContinuityStore = ReadonlyMap<
  string,
  ChatWorkExecutionContinuityEntry
>;

export interface ChatWorkExecutionFooterResolutionOptions {
  readonly isStale?: boolean;
  readonly refreshFailed?: boolean;
  readonly briefGapMs?: number;
  readonly activeChatKey?: string | null;
}

export interface ReconciledChatWorkExecutionFooters {
  readonly store: ChatWorkExecutionContinuityStore;
  readonly footersByEventKey: ReadonlyMap<string, ChatWorkExecutionFooterState>;
}

export function createChatWorkExecutionContinuityStore(): ChatWorkExecutionContinuityStore {
  return new Map();
}

function resolveChatWorkExecutionAttemptKey(
  view: ChatWorkExecutionSummaryView,
): string | null {
  if (typeof view.attemptKey === 'string' && view.attemptKey.length > 0) {
    return view.attemptKey;
  }
  const presence = view.presence ?? null;
  if (presence === null) {
    return null;
  }
  const separatorIndex = view.key.indexOf('\u0000');
  const chatKey =
    separatorIndex > 0 ? view.key.slice(0, separatorIndex) : 'unscoped';
  return `${chatKey}\u0000${chatWorkPresenceJoinKey(
    presence.item_id,
    presence.execution_ref,
    presence.approval_id,
    presence.task_id,
    presence.run_id,
    presence.worker_id,
  )}`;
}

function resolveBriefGapWindowMs(
  maxSampleAgeMs: number,
  options: ChatWorkExecutionFooterResolutionOptions,
): number {
  const configured =
    typeof options.briefGapMs === 'number' &&
    Number.isFinite(options.briefGapMs) &&
    options.briefGapMs >= 0
      ? Math.trunc(options.briefGapMs)
      : CHAT_WORK_EXECUTION_BRIEF_GAP_MS;
  const sampleBound =
    Number.isFinite(maxSampleAgeMs) && maxSampleAgeMs > 0
      ? Math.trunc(maxSampleAgeMs)
      : 0;
  return Math.min(configured, sampleBound);
}

function canHoldContinuityDuringBriefGap(
  entry: ChatWorkExecutionContinuityEntry,
  presence: ChatWorkPresence | null,
  nowMs: number,
  options: ChatWorkExecutionFooterResolutionOptions,
): boolean {
  if (
    entry.briefGapClosed === true ||
    entry.hostInstanceId === null ||
    entry.invocationId === null
  ) {
    return false;
  }
  if (!Number.isFinite(nowMs)) {
    return false;
  }
  const truncatedNowMs = Math.trunc(nowMs);
  const briefGapMs = resolveBriefGapWindowMs(entry.maxSampleAgeMs, options);
  if (briefGapMs <= 0) {
    return false;
  }
  const gapDeadlineMs = entry.expiresAtMs + briefGapMs;
  if (
    !Number.isFinite(entry.sampledAtMs) ||
    !Number.isFinite(entry.expiresAtMs) ||
    !Number.isFinite(gapDeadlineMs) ||
    truncatedNowMs < entry.sampledAtMs ||
    truncatedNowMs >= gapDeadlineMs
  ) {
    return false;
  }
  if (presence === null) {
    return true;
  }
  if (presence.availability === 'non_live') {
    return false;
  }
  if (
    presence.host_instance_id === null ||
    presence.host_instance_id !== entry.hostInstanceId
  ) {
    return false;
  }
  if (presence.invocation_id !== null) {
    if (presence.invocation_id !== entry.invocationId) {
      return false;
    }
    if (presence.claim_id !== entry.claimId) {
      return false;
    }
  } else {
    // An unavailable host probe without a process snapshot still carries the
    // running host_instance_id. Any non-unavailable record without invocation_id
    // or with a conflicting claim_id fails closed.
    if (presence.availability !== 'unavailable') {
      return false;
    }
    if (presence.claim_id !== null && presence.claim_id !== entry.claimId) {
      return false;
    }
  }
  if (
    presence.sampled_at_ms !== null &&
    presence.sampled_at_ms > truncatedNowMs
  ) {
    return false;
  }
  return true;
}

function closeContinuityBriefGap(
  entry: ChatWorkExecutionContinuityEntry,
): ChatWorkExecutionContinuityEntry {
  return entry.briefGapClosed === true
    ? entry
    : { ...entry, briefGapClosed: true };
}

function continuityEntriesEqual(
  left: ChatWorkExecutionContinuityEntry | undefined,
  right: ChatWorkExecutionContinuityEntry | undefined,
): boolean {
  if (left === right) {
    return true;
  }
  if (left === undefined || right === undefined) {
    return false;
  }
  return (
    left.attemptKey === right.attemptKey &&
    left.hostInstanceId === right.hostInstanceId &&
    left.invocationId === right.invocationId &&
    left.claimId === right.claimId &&
    left.sequence === right.sequence &&
    left.sampledAtMs === right.sampledAtMs &&
    left.maxSampleAgeMs === right.maxSampleAgeMs &&
    left.expiresAtMs === right.expiresAtMs &&
    left.lastConfirmedAtMs === right.lastConfirmedAtMs &&
    left.lastConfirmedElapsedMs === right.lastConfirmedElapsedMs &&
    Boolean(left.briefGapClosed) === Boolean(right.briefGapClosed)
  );
}

/**
 * Resolves the one footer at the current clock tick. Only the existing exact
 * current-execution presence validator may confirm live `working` state. Both
 * fresh live evidence (`working`) and bounded brief-gap continuity (`started`)
 * render the same neutral durable `Started` caption and `Elapsed` prefix so
 * late renewals do not visibly flicker, while preserving internal live vs
 * last-confirmed state and presenting evidence freshness and last-confirmed
 * time via accessible text and title. In a brief gap, elapsed stays frozen at
 * the last confirmed value without advancing or jumping backwards. Genuine
 * expiration (including when `worker_presence` later becomes empty for a
 * previously confirmed attempt), explicit `non_live`, restarted hosts, foreign
 * runs, and unconfirmed stale/unavailable samples become `Status unavailable`
 * with no timer; never-observed dispatch-only work stays `Dispatched`; terminal
 * results immediately win.
 */
export function resolveChatWorkExecutionFooterState(
  view: ChatWorkExecutionSummaryView,
  nowMs: number,
  continuity?: ChatWorkExecutionContinuityEntry | null,
  options: ChatWorkExecutionFooterResolutionOptions = {},
): ChatWorkExecutionFooterState {
  let statusKey = view.statusKey;
  const presence = view.presence ?? null;
  const suppressed = Boolean(options.isStale || options.refreshFailed);
  let heldLastConfirmedElapsedMs: number | null = null;
  let confirmedAtMs: number | null = null;
  const attemptKey = resolveChatWorkExecutionAttemptKey(view);

  if (!isTerminalChatWorkExecution(statusKey) && statusKey === 'dispatched') {
    const itemStatus = view.itemStatus ?? null;
    const item =
      itemStatus !== null
        ? {
            status: itemStatus,
            current_execution_ref: view.itemCurrentExecutionRef ?? null,
          }
        : null;
    const activeDispatch =
      item !== null &&
      item.status === 'doing' &&
      item.current_execution_ref === view.executionRef;
    const liveNow =
      !suppressed &&
      presence !== null &&
      item !== null &&
      isLiveChatWorkWorkerPresence(presence, item, nowMs);
    const matchingContinuity =
      continuity !== null &&
      continuity !== undefined &&
      attemptKey !== null &&
      continuity.attemptKey === attemptKey
        ? continuity
        : null;

    if (liveNow) {
      statusKey = 'working';
      confirmedAtMs = presence.sampled_at_ms;
    } else if (
      activeDispatch &&
      matchingContinuity !== null &&
      canHoldContinuityDuringBriefGap(matchingContinuity, presence, nowMs, options)
    ) {
      statusKey = 'started';
      heldLastConfirmedElapsedMs = matchingContinuity.lastConfirmedElapsedMs;
      confirmedAtMs = matchingContinuity.sampledAtMs;
    } else if (presence !== null || matchingContinuity !== null) {
      statusKey = 'unavailable';
    }
  }

  let duration: ChatWorkExecutionDuration | null;
  if (statusKey === 'working') {
    const startedAtMs = view.startedAtMs ?? null;
    duration =
      startedAtMs !== null && startedAtMs > 0
        ? { kind: 'elapsed', startedAtMs }
        : null;
  } else if (statusKey === 'started') {
    duration =
      heldLastConfirmedElapsedMs !== null && heldLastConfirmedElapsedMs >= 0
        ? { kind: 'last_confirmed', elapsedMs: heldLastConfirmedElapsedMs }
        : null;
  } else if (isTerminalChatWorkExecution(view.statusKey)) {
    duration = view.duration;
  } else {
    // Queued, claimed, dispatched, unavailable, and cancelling footers never
    // tick. Only proven fresh Worker presence advances an elapsed timer.
    duration = null;
  }

  const presentation = EXECUTION_STATUS_PRESENTATION[statusKey];
  const durationLabel = formatChatWorkExecutionDuration(duration, nowMs);
  const confirmedAge = formatConfirmedAgeLabel(confirmedAtMs, nowMs);

  let statusDetail: string | null = null;
  if (statusKey === 'working') {
    statusDetail =
      confirmedAge !== null
        ? `Started, live evidence fresh (last confirmed ${confirmedAge})`
        : 'Started, live evidence fresh';
  } else if (statusKey === 'started') {
    statusDetail =
      confirmedAge !== null
        ? `Started, last confirmed status (confirmed ${confirmedAge})`
        : 'Started, last confirmed status';
  }

  let durationDetail: string | null = null;
  if (duration !== null && durationLabel !== null) {
    if (duration.kind === 'elapsed') {
      const elapsedValue = formatDurationMs(
        Math.trunc(nowMs) - duration.startedAtMs,
      );
      durationDetail =
        confirmedAge !== null
          ? `Elapsed ${elapsedValue}, live evidence fresh (last confirmed ${confirmedAge})`
          : `Elapsed ${elapsedValue}, live evidence fresh`;
    } else if (duration.kind === 'last_confirmed') {
      const elapsedValue = formatDurationMs(Math.trunc(duration.elapsedMs));
      durationDetail =
        confirmedAge !== null
          ? `Last confirmed elapsed ${elapsedValue} (confirmed ${confirmedAge})`
          : `Last confirmed elapsed ${elapsedValue}`;
    }
  }

  return {
    statusKey,
    statusLabel: presentation.label,
    ...(statusDetail !== null
      ? { statusAriaLabel: statusDetail, statusTitle: statusDetail }
      : {}),
    tone: presentation.tone,
    duration,
    durationLabel,
    ...(durationDetail !== null
      ? { durationAriaLabel: durationDetail, durationTitle: durationDetail }
      : {}),
  };
}

/**
 * Pure per-render footer resolver that advances bounded continuity entries for
 * confirmed live Worker attempts without adding timers or backend queries.
 * Preserves original observation expiry verbatim across brief gaps, closes
 * brief-gap eligibility immediately on explicit `non_live`, restarted hosts, or
 * real expiration while retaining a scoped attempt-specific last-confirmed
 * marker for non-terminal attempts so empty `worker_presence` stays
 * `Status unavailable` instead of reverting to `Dispatched`, immediately evicts
 * on terminal results, and never carries state across foreign runs or chats.
 */
export function resolveChatWorkExecutionFootersWithContinuity(
  previousStore: ChatWorkExecutionContinuityStore,
  events: readonly {
    readonly key: string;
    readonly workerExecution?: ChatWorkExecutionSummaryView | null;
  }[],
  nowMs: number,
  options: ChatWorkExecutionFooterResolutionOptions = {},
): ReconciledChatWorkExecutionFooters {
  const truncatedNowMs = Number.isFinite(nowMs) ? Math.trunc(nowMs) : Number.NaN;
  const activeChatKey = options.activeChatKey ?? null;
  const activeChatPrefix =
    activeChatKey !== null ? `${activeChatKey}\u0000` : null;

  const nextStore = new Map<string, ChatWorkExecutionContinuityEntry>();
  const footersByEventKey = new Map<string, ChatWorkExecutionFooterState>();
  const seenAttemptKeys = new Set<string>();

  for (const event of events) {
    const view = event.workerExecution ?? null;
    if (view === null) {
      continue;
    }
    const attemptKey = resolveChatWorkExecutionAttemptKey(view);
    if (attemptKey !== null) {
      seenAttemptKeys.add(attemptKey);
    }
    const cached =
      attemptKey !== null ? previousStore.get(attemptKey) : undefined;
    const footerState = resolveChatWorkExecutionFooterState(
      view,
      nowMs,
      cached ?? null,
      options,
    );
    footersByEventKey.set(event.key, footerState);

    if (attemptKey === null) {
      continue;
    }

    if (footerState.statusKey === 'working') {
      const presence = view.presence ?? null;
      if (
        presence !== null &&
        presence.sampled_at_ms !== null &&
        presence.expires_at_ms !== null &&
        Number.isFinite(truncatedNowMs)
      ) {
        const confirmedAtMs = Math.min(truncatedNowMs, presence.expires_at_ms);
        const startedAtMs = view.startedAtMs ?? null;
        const confirmedElapsedMs =
          startedAtMs !== null && startedAtMs > 0 && confirmedAtMs >= startedAtMs
            ? confirmedAtMs - startedAtMs
            : null;
        const trustworthyOrigin = hasTrustworthyChatWorkPresenceOrigin(presence);
        nextStore.set(attemptKey, {
          attemptKey,
          hostInstanceId: presence.host_instance_id,
          invocationId: presence.invocation_id,
          claimId: presence.claim_id,
          sequence: presence.sequence,
          sampledAtMs: presence.sampled_at_ms,
          maxSampleAgeMs: presence.max_sample_age_ms,
          expiresAtMs: presence.expires_at_ms,
          lastConfirmedAtMs: confirmedAtMs,
          lastConfirmedElapsedMs: confirmedElapsedMs,
          ...(trustworthyOrigin ? {} : { briefGapClosed: true }),
        });
      }
      continue;
    }

    if (footerState.statusKey === 'started' && cached !== undefined) {
      // Preserve the original confirmed observation verbatim: never extend
      // `expiresAtMs` or advance `lastConfirmedElapsedMs` during a brief gap.
      nextStore.set(attemptKey, cached);
      continue;
    }

    if (cached !== undefined && !isTerminalChatWorkExecution(view.statusKey)) {
      // Brief-gap continuity is closed, but retain the scoped attempt-specific
      // last-confirmed marker while the non-terminal attempt remains present so
      // empty `worker_presence` stays `Status unavailable` instead of reverting
      // to `Dispatched`.
      nextStore.set(attemptKey, closeContinuityBriefGap(cached));
    }
  }

  const deferredClosedEntries: Array<
    readonly [string, ChatWorkExecutionContinuityEntry]
  > = [];
  for (const [attemptKey, entry] of previousStore) {
    if (seenAttemptKeys.has(attemptKey)) {
      continue;
    }
    if (activeChatPrefix !== null && attemptKey.startsWith(activeChatPrefix)) {
      continue;
    }
    if (entry.briefGapClosed !== true && Number.isFinite(truncatedNowMs)) {
      const briefGapMs = resolveBriefGapWindowMs(entry.maxSampleAgeMs, options);
      const gapDeadlineMs = entry.expiresAtMs + briefGapMs;
      if (
        Number.isFinite(entry.sampledAtMs) &&
        Number.isFinite(entry.expiresAtMs) &&
        Number.isFinite(gapDeadlineMs) &&
        truncatedNowMs >= entry.sampledAtMs &&
        truncatedNowMs < gapDeadlineMs
      ) {
        if (nextStore.size < MAX_CHAT_WORK_EXECUTIONS_TOTAL) {
          nextStore.set(attemptKey, entry);
        }
        continue;
      }
    }
    deferredClosedEntries.push([attemptKey, closeContinuityBriefGap(entry)]);
  }
  for (const [attemptKey, closedEntry] of deferredClosedEntries) {
    if (nextStore.size >= MAX_CHAT_WORK_EXECUTIONS_TOTAL) {
      break;
    }
    nextStore.set(attemptKey, closedEntry);
  }

  let storeChanged = nextStore.size !== previousStore.size;
  if (!storeChanged) {
    for (const [attemptKey, entry] of nextStore) {
      if (!continuityEntriesEqual(previousStore.get(attemptKey), entry)) {
        storeChanged = true;
        break;
      }
    }
  }

  return {
    store: storeChanged ? nextStore : previousStore,
    footersByEventKey,
  };
}

export function buildChatWorkExecutionSummaries(
  selection: WorkspaceChatWorkSelection,
): ChatWorkExecutionSummaryView[] {
  const chatKey = selection.chatKey ?? 'unscoped';
  const itemById = new Map<string, ChatWorkItem>(
    selection.items.map((item) => [item.item_id, item] as const),
  );
  const normalizedPresence: ChatWorkPresence[] = [];
  for (const raw of selection.presence) {
    const normalized = normalizeChatWorkPresence(raw);
    if (normalized !== null) {
      normalizedPresence.push(normalized);
    }
  }
  const presenceByExecution = new Map<string, ChatWorkPresence>();
  for (const presence of reconcileChatWorkPresence(normalizedPresence).presence) {
    const key = chatWorkPresenceJoinKey(
      presence.item_id,
      presence.execution_ref,
      presence.approval_id,
      presence.task_id,
      presence.run_id,
      presence.worker_id,
    );
    if (!presenceByExecution.has(key)) {
      presenceByExecution.set(key, presence);
    }
  }
  // Normalization already quarantines contradicting records. Re-check here so
  // a caller-constructed selection still cannot attach Completed/model/final
  // duration from a group whose immutable identity contradicts itself.
  const identityByJoinKey = new Map<string, string>();
  const conflictingJoinKeys = new Set<string>();
  for (const execution of selection.executions) {
    const joinKey = chatWorkExecutionJoinKey(
      execution.item_id,
      execution.execution_ref,
    );
    const identityKey = chatWorkExecutionIdentityKey(execution);
    const existing = identityByJoinKey.get(joinKey);
    if (existing === undefined) {
      identityByJoinKey.set(joinKey, identityKey);
    } else if (existing !== identityKey) {
      conflictingJoinKeys.add(joinKey);
    }
  }
  const summaries: ChatWorkExecutionSummaryView[] = [];
  for (const execution of selection.executions) {
    const item = itemById.get(execution.item_id) ?? null;
    const statusKey = resolveChatWorkExecutionStatus(execution, item);
    const presentation = EXECUTION_STATUS_PRESENTATION[statusKey];
    const modelRaw = execution.observed_model ?? execution.requested_model;
    const effortRaw = execution.observed_effort ?? execution.requested_effort;
    const joinKey = chatWorkExecutionJoinKey(
      execution.item_id,
      execution.execution_ref,
    );
    if (conflictingJoinKeys.has(joinKey)) {
      continue;
    }
    const presenceJoinKey = chatWorkPresenceJoinKey(
      execution.item_id,
      execution.execution_ref,
      execution.approval_id,
      execution.task_id,
      execution.run_id,
      execution.worker_id,
    );
    summaries.push({
      key: `${chatKey}\u0000${joinKey}`,
      attemptKey: `${chatKey}\u0000${presenceJoinKey}`,
      executionRef: execution.execution_ref,
      itemId: execution.item_id,
      provider: execution.provider,
      modelRaw,
      model: modelRaw !== null ? formatFriendlyModel(modelRaw) : null,
      effort: effortRaw !== null ? formatExecutionEffort(effortRaw) : null,
      statusKey,
      statusLabel: presentation.label,
      tone: presentation.tone,
      duration: resolveChatWorkExecutionDuration(execution, statusKey),
      startedAtMs: execution.started_at_ms,
      finishedAtMs: execution.finished_at_ms,
      completedAtMs: item?.current_execution_ref === execution.execution_ref && item.status === 'done'
        ? item.completed_at_ms : null,
      reviewScope: { approvalId: execution.approval_id, taskId: execution.task_id },
      presence: presenceByExecution.get(presenceJoinKey) ?? null,
      itemStatus: item?.status ?? null,
      itemCurrentExecutionRef: item?.current_execution_ref ?? null,
    });
  }
  return summaries;
}

function buildChatWorkDecisionBadgeMap(
  selection: WorkspaceChatWorkSelection,
): Map<string, ChatWorkDecisionBadge> {
  const rawBadges = selection.decisionBadges ?? [];
  if (rawBadges.length === 0 || selection.identity === null || selection.availability !== 'available') {
    return new Map();
  }
  const itemById = new Map<string, ChatWorkItem>(
    selection.items.map((item) => [item.item_id, item] as const),
  );
  const itemOrderIndex = new Map<string, number>(
    selection.items.map((item, idx) => [item.item_id, idx] as const),
  );
  const { items: badges } = normalizeDecisionBadgeList(
    rawBadges,
    selection.identity,
    itemById,
    itemOrderIndex,
  );
  const byExecutionKey = new Map<string, ChatWorkDecisionBadge>();
  for (const badge of badges) {
    byExecutionKey.set(
      chatWorkExecutionJoinKey(badge.item_id, badge.execution_ref),
      badge,
    );
  }
  return byExecutionKey;
}

/**
 * Builds the chronological stream oldest to newest. Only the actual
 * `worker_outcome_recorded` event may carry an outcome; a later durable result
 * is never projected backwards onto earlier reservation or completion events.
 *
 * A compact execution footer attaches only to the latest retained event for its
 * exact `item_id` + `execution_ref`, so refreshed snapshots and duplicate events
 * never duplicate footers, collapse another item's textual ref, or rewrite an
 * older event's action, time, or outcome.
 *
 * Likewise, a verified decision badge attaches only to the latest retained
 * event for an item's current Worker execution (`item_id` + `current_execution_ref`),
 * keeping position stable across `pending -> result` refreshes without
 * duplicating onto earlier events or superseded executions.
 */
export function buildChatWorkEventViews(
  selection: WorkspaceChatWorkSelection,
): ChatWorkEventView[] {
  const chatKey = selection.chatKey ?? 'unscoped';
  const views = selection.events.map((event) => {
    const title = typeof event.title === 'string' ? event.title : '';
    return {
      key: `${chatKey}\u0000${event.event_id}\u0000${event.sequence}`,
      eventId: event.event_id,
      sequence: event.sequence,
      itemId: event.item_id,
      revision: event.revision,
      action: event.action,
      actionLabel: resolveChatWorkActionLabel(event),
      recordedAtMs: cleanOptionalTimestamp(event.recorded_at_ms) ?? 0,
      title,
      status: event.status,
      statusLabel: BACKLOG_STATUS_LABELS[event.status],
      executionRef: cleanOptionalString(event.execution_ref),
      outcome: event.action === 'worker_outcome_recorded' ? event.outcome : null,
      note: cleanOptionalString(event.note),
      tone: resolveChatWorkEventTone(event),
      workerExecution: null as ChatWorkExecutionSummaryView | null,
      decisionBadge: null as ChatWorkDecisionBadge | null,
    };
  });

  const latestEventByExecutionKey = new Map<string, number>();
  selection.events.forEach((event, index) => {
    const executionRef = cleanOptionalString(event.execution_ref);
    if (executionRef !== null) {
      latestEventByExecutionKey.set(
        chatWorkExecutionJoinKey(event.item_id, executionRef),
        index,
      );
    }
  });
  for (const summary of buildChatWorkExecutionSummaries(selection)) {
    const latestIndex = latestEventByExecutionKey.get(
      chatWorkExecutionJoinKey(summary.itemId, summary.executionRef),
    );
    if (latestIndex !== undefined) {
      views[latestIndex]!.workerExecution = summary;
    }
  }
  for (const [joinKey, badge] of buildChatWorkDecisionBadgeMap(selection)) {
    const latestIndex = latestEventByExecutionKey.get(joinKey);
    if (latestIndex !== undefined) {
      views[latestIndex]!.decisionBadge = badge;
    }
  }
  return views;
}

/** Merge recorded planning activity without changing the backlog sequence. */
export function buildChatActivityEventViews(
  selection: WorkspaceChatWorkSelection,
  chat: WorkspaceChatSummary | null,
  snapshot: Pick<WorkspaceSnapshot, 'observation' | 'job_histories'> | null,
): ChatActivityEventView[] {
  const backlogEvents = buildChatWorkEventViews(selection);
  if (!chat || !snapshot || selection.chatKey === null) {
    return backlogEvents;
  }

  const context = { observation: snapshot.observation, jobHistories: snapshot.job_histories };
  const planningEvents = new Map<string, PlanningEventView>();
  for (const request of snapshot.observation.requests) {
    const planningRole = PLANNING_OPERATION_ROLES.get(request.operation);
    if (
      planningRole === undefined ||
      !doesObservationRequestMatchChat(request, chat, context)
    ) {
      continue;
    }

    const startedAtMs = cleanOptionalPositiveTimestamp(request.started_at_ms);
    const finishedAtMs = cleanOptionalPositiveTimestamp(request.finished_at_ms);
    const state = request.state;
    let status: PlanningEventStatus;
    if (state === 'completed' || state === 'failed' || state === 'cancelled') {
      status = state;
    } else if (finishedAtMs !== null) {
      status = 'unknown';
    } else if (startedAtMs !== null) {
      // A journal entry records a start. It does not keep the process live.
      status = 'started';
    } else {
      continue;
    }

    const eventId = `planning:${request.id}`;
    const isTerminal = status !== 'started';
    const recordedAtMs = (isTerminal ? finishedAtMs : startedAtMs) ??
      cleanOptionalPositiveTimestamp(request.updated_at_ms) ?? 0;
    const previous = planningEvents.get(eventId);
    if (previous) {
      const previousIsTerminal = previous.status !== 'started';
      if (previousIsTerminal && !isTerminal) {
        continue;
      }
      if (previousIsTerminal === isTerminal && previous.recordedAtMs >= recordedAtMs) {
        continue;
      }
    }

    const duration = isTerminal ? projectDuration(request) : null;
    planningEvents.set(eventId, {
      key: `${selection.chatKey}\u0000${eventId}`,
      eventId,
      // A terminal update keeps the original row position when the start is known.
      sortAtMs: startedAtMs ?? recordedAtMs,
      recordedAtMs,
      planningRole,
      title: planningRole === 'advisor' ? 'Advisor consultation' : 'Orchestrator technical planning',
      status,
      actionLabel: PLANNING_EVENT_STATUS[status].label,
      tone: PLANNING_EVENT_STATUS[status].tone,
      executor: request.executor,
      durationLabel: duration && duration.kind !== 'unknown' ? duration.text : null,
    });
  }

  if (planningEvents.size === 0) {
    return backlogEvents;
  }
  const orderedPlanningEvents = [...planningEvents.values()].sort(
    (a, b) => a.sortAtMs - b.sortAtMs || compareStringsUtf8(a.eventId, b.eventId),
  );
  const events: ChatActivityEventView[] = [];
  let nextPlanningEvent = 0;
  for (const event of backlogEvents) {
    while (
      nextPlanningEvent < orderedPlanningEvents.length &&
      orderedPlanningEvents[nextPlanningEvent]!.sortAtMs < event.recordedAtMs
    ) {
      events.push(orderedPlanningEvents[nextPlanningEvent]!);
      nextPlanningEvent += 1;
    }
    events.push(event);
  }
  return events.concat(orderedPlanningEvents.slice(nextPlanningEvent));
}

export interface ChatWorkBacklogItemView {
  key: string;
  itemId: string;
  revision: number;
  title: string;
  kind: ChatWorkKind;
  kindLabel: string;
  status: ChatWorkStatus;
  statusLabel: string;
  statusTone: ChatWorkTone;
  blockedReason: string | null;
  acceptanceCondition: string | null;
  deliveryDescription: string | null;
  completionNote: string | null;
  completionEvidence: string | null;
  completedAtMs: number | null;
  updatedAtMs: number | null;
  decisionBadge?: ChatWorkDecisionBadge | null;
}

export interface ChatWorkBacklogGroup {
  status: ChatWorkStatus;
  label: string;
  total: number | null;
  items: ChatWorkBacklogItemView[];
}

function buildChatWorkBacklogItemView(
  item: ChatWorkItem,
  chatKey: string | null,
  decisionBadge: ChatWorkDecisionBadge | null,
): ChatWorkBacklogItemView {
  return {
    key: `${chatKey ?? 'unscoped'}\u0000${item.item_id}\u0000${item.revision}`,
    itemId: item.item_id,
    revision: item.revision,
    title: typeof item.title === 'string' ? item.title : '',
    kind: item.kind,
    kindLabel: BACKLOG_KIND_LABELS[item.kind],
    status: item.status,
    statusLabel: BACKLOG_STATUS_LABELS[item.status],
    statusTone: BACKLOG_STATUS_TONES[item.status],
    blockedReason: cleanOptionalString(item.blocked_reason),
    acceptanceCondition: cleanOptionalString(item.acceptance_condition),
    deliveryDescription: cleanOptionalString(item.delivery_description),
    completionNote: cleanOptionalString(item.completion_note),
    completionEvidence: cleanOptionalString(item.completion_evidence),
    completedAtMs: cleanOptionalTimestamp(item.completed_at_ms),
    updatedAtMs: cleanOptionalTimestamp(item.updated_at_ms),
    decisionBadge,
  };
}

export function buildChatWorkBacklogGroups(
  selection: WorkspaceChatWorkSelection,
): ChatWorkBacklogGroup[] {
  const badgeByExecutionKey = buildChatWorkDecisionBadgeMap(selection);
  const items = selection.items.map((item) => {
    const executionRef = cleanOptionalString(item.current_execution_ref);
    const decisionBadge =
      item.kind === 'worker' && executionRef !== null
        ? (badgeByExecutionKey.get(
            chatWorkExecutionJoinKey(item.item_id, executionRef),
          ) ?? null)
        : null;
    return buildChatWorkBacklogItemView(item, selection.chatKey, decisionBadge);
  });
  const completeWindow =
    selection.availability === 'available' && selection.bounds.itemsOmitted === 0;
  return BACKLOG_STATUS_ORDER.map((status) => {
    const groupItems = items.filter((item) => item.status === status);
    return {
      status,
      label: BACKLOG_STATUS_LABELS[status],
      total: selection.statusCounts?.[status] ?? (completeWindow ? groupItems.length : null),
      items: groupItems,
    };
  });
}

export function backlogStatusTone(status: ChatWorkStatus): ChatWorkTone {
  return BACKLOG_STATUS_TONES[status];
}

export interface ChatWorkAgentView {
  key: string;
  role: 'coworker' | 'worker';
  roleLabel: 'Coworker' | 'Worker';
  detail: string;
  itemId: string | null;
  working: boolean;
  observedModel?: string | null;
  observedModelRaw?: string | null;
}

export interface ChatWorkLiveness {
  chatKey: string | null;
  identity: WorkspaceChatIdentity | null;
  workAvailable: boolean;
  statusCounts?: WorkspaceBacklogStatusCounts;
  items: ChatWorkItem[];
  events: ChatWorkEvent[];
  presence: ChatWorkPresence[];
  executions?: ChatWorkExecution[];
  decisionBadges?: ChatWorkDecisionBadge[];
  bounds: ChatWorkBoundsView;
  notices: string[];
  coworker: {
    samplePresent: boolean;
    availability: string;
    activity: string;
    freshness: string;
    live: boolean;
    waitingForHuman: boolean;
  };
  agents: ChatWorkAgentView[];
  workingAgentCount: number;
  isWorking: boolean;
  waitingForHuman: boolean;
  statusLabel: string | null;
  statusTone: ChatWorkTone;
}

export interface ChatWorkLivenessOptions {
  nowMs: number;
  staleThresholdMs?: number;
  isStale?: boolean;
  refreshFailed?: boolean;
}

function isLiveChatWorkWorkerPresence(
  presence: ChatWorkPresence,
  item: Pick<ChatWorkItem, 'status' | 'current_execution_ref'>,
  nowMs: number,
): boolean {
  if (item.status !== 'doing' || item.current_execution_ref === null) {
    return false;
  }
  if (presence.execution_ref !== item.current_execution_ref) {
    return false;
  }
  if (presence.live !== true || presence.availability !== 'live') {
    return false;
  }
  if (presence.freshness !== 'fresh') {
    return false;
  }
  if (!Number.isFinite(nowMs)) {
    return false;
  }
  const sampledAtMs = cleanOptionalTimestamp(presence.sampled_at_ms);
  const sampleAgeMs = cleanOptionalTimestamp(presence.sample_age_ms);
  const maxSampleAgeMs = cleanOptionalTimestamp(presence.max_sample_age_ms);
  const expiresAtMs = cleanOptionalTimestamp(presence.expires_at_ms);
  if (
    sampledAtMs === null ||
    sampledAtMs <= 0 ||
    sampleAgeMs === null ||
    maxSampleAgeMs === null ||
    maxSampleAgeMs <= 0 ||
    expiresAtMs === null ||
    expiresAtMs <= 0
  ) {
    return false;
  }

  // Age the original wall-clock sample. A static `sample_age_ms` carried by an
  // old snapshot (or a re-rendered/refreshed snapshot without a new sample) must
  // never keep a Worker looking fresh.
  const currentAgeMs = nowMs - sampledAtMs;
  if (currentAgeMs < 0 || currentAgeMs > maxSampleAgeMs) {
    return false;
  }
  if (sampleAgeMs > maxSampleAgeMs) {
    return false;
  }

  // The deadline is mandatory and must be a real future instant that agrees
  // with the sample and its freshness TTL. Missing, already-expired, or
  // overlong/inconsistent deadlines fail closed.
  if (expiresAtMs <= sampledAtMs || nowMs >= expiresAtMs) {
    return false;
  }
  const latestConsistentDeadlineMs = sampledAtMs + maxSampleAgeMs;
  if (
    !Number.isFinite(latestConsistentDeadlineMs) ||
    expiresAtMs > latestConsistentDeadlineMs
  ) {
    return false;
  }
  return true;
}

interface ChatWorkExecutionAttemptIndex {
  readonly expectedAttemptByExecution: ReadonlyMap<string, string>;
  readonly conflictingExecutions: ReadonlySet<string>;
}

function buildChatWorkExecutionAttemptIndex(
  executions: readonly ChatWorkExecution[],
): ChatWorkExecutionAttemptIndex {
  const executionIdentityByJoinKey = new Map<string, string>();
  const expectedAttemptByExecution = new Map<string, string>();
  const conflictingExecutions = new Set<string>();
  for (const execution of executions) {
    const joinKey = chatWorkExecutionJoinKey(
      execution.item_id,
      execution.execution_ref,
    );
    const identityKey = chatWorkExecutionIdentityKey(execution);
    const existingIdentity = executionIdentityByJoinKey.get(joinKey);
    if (existingIdentity === undefined) {
      executionIdentityByJoinKey.set(joinKey, identityKey);
      expectedAttemptByExecution.set(
        joinKey,
        chatWorkPresenceJoinKey(
          execution.item_id,
          execution.execution_ref,
          execution.approval_id,
          execution.task_id,
          execution.run_id,
          execution.worker_id,
        ),
      );
    } else if (existingIdentity !== identityKey) {
      conflictingExecutions.add(joinKey);
    }
  }
  return { expectedAttemptByExecution, conflictingExecutions };
}

function doesChatWorkPresenceMatchExecutionAttempt(
  presence: ChatWorkPresence,
  attemptIndex: ChatWorkExecutionAttemptIndex,
): boolean {
  const joinKey = chatWorkExecutionJoinKey(presence.item_id, presence.execution_ref);
  if (attemptIndex.conflictingExecutions.has(joinKey)) {
    return false;
  }
  const expectedAttemptKey = attemptIndex.expectedAttemptByExecution.get(joinKey);
  if (expectedAttemptKey === undefined) {
    return true;
  }
  const actualAttemptKey = chatWorkPresenceJoinKey(
    presence.item_id,
    presence.execution_ref,
    presence.approval_id,
    presence.task_id,
    presence.run_id,
    presence.worker_id,
  );
  return actualAttemptKey === expectedAttemptKey;
}

function normalizeReconciledChatWorkPresence(
  presence: readonly ChatWorkPresence[],
): ChatWorkPresence[] {
  const normalized: ChatWorkPresence[] = [];
  for (const raw of presence) {
    const entry = normalizeChatWorkPresence(raw);
    if (entry !== null) {
      normalized.push(entry);
    }
  }
  return reconcileChatWorkPresence(normalized).presence;
}

function collectLiveChatWorkWorkerAgents(
  selection: WorkspaceChatWorkSelection,
  nowMs: number,
): ChatWorkAgentView[] {
  if (selection.availability !== 'available' || selection.identity === null) {
    return [];
  }
  const expectedBindingId = selection.identity.binding_id;
  const itemsById = new Map<string, ChatWorkItem>();
  for (const item of selection.items) {
    itemsById.set(item.item_id, item);
  }
  const attemptIndex = buildChatWorkExecutionAttemptIndex(selection.executions);
  const executionByAttemptKey = new Map<string, ChatWorkExecution>();
  for (const execution of selection.executions) {
    const executionItem = itemsById.get(execution.item_id);
    const joinKey = chatWorkExecutionJoinKey(
      execution.item_id,
      execution.execution_ref,
    );
    if (
      attemptIndex.conflictingExecutions.has(joinKey) ||
      !executionItem ||
      executionItem.binding_id !== expectedBindingId
    ) {
      continue;
    }
    const attemptKey = chatWorkPresenceJoinKey(
      execution.item_id,
      execution.execution_ref,
      execution.approval_id,
      execution.task_id,
      execution.run_id,
      execution.worker_id,
    );
    if (!executionByAttemptKey.has(attemptKey)) {
      executionByAttemptKey.set(attemptKey, execution);
    }
  }
  const agents: ChatWorkAgentView[] = [];
  const seen = new Set<string>();
  for (const presence of normalizeReconciledChatWorkPresence(selection.presence)) {
    const item = itemsById.get(presence.item_id);
    if (
      !item ||
      item.kind !== 'worker' ||
      item.binding_id !== expectedBindingId ||
      !isLiveChatWorkWorkerPresence(presence, item, nowMs)
    ) {
      continue;
    }
    if (!doesChatWorkPresenceMatchExecutionAttempt(presence, attemptIndex)) {
      continue;
    }
    const key = `${selection.chatKey ?? 'unscoped'}\u0000worker\u0000${item.item_id}\u0000${item.current_execution_ref ?? ''}`;
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    const presenceAttemptKey = chatWorkPresenceJoinKey(
      presence.item_id,
      presence.execution_ref,
      presence.approval_id,
      presence.task_id,
      presence.run_id,
      presence.worker_id,
    );
    const matchedExecution = executionByAttemptKey.get(presenceAttemptKey) ?? null;
    // Only use a verified observed runtime execution model for this exact
    // item/execution identity. Never substitute requested_model or config.
    const observedModelRaw =
      matchedExecution !== null
        ? cleanOptionalString(matchedExecution.observed_model)
        : null;
    const observedModel =
      observedModelRaw !== null ? formatFriendlyModel(observedModelRaw) : null;
    agents.push({
      key,
      role: 'worker',
      roleLabel: 'Worker',
      detail: item.title,
      itemId: item.item_id,
      working: true,
      observedModel,
      observedModelRaw,
    });
  }
  return agents;
}

/**
 * Derives liveness and `NeedsYou` only from actual fresh native samples and
 * exactly correlated host-adapter worker presence. Durable backlog state such as
 * Doing, Blocked, Done, a failure, or an awaiting-check outcome is never used as
 * a liveness or human-request substitute.
 */
export function evaluateChatWorkLiveness(
  selection: WorkspaceChatWorkSelection,
  nativeSample: WorkspaceNativeSample | null | undefined,
  options: ChatWorkLivenessOptions,
): ChatWorkLiveness {
  const nowMs = Number.isFinite(options.nowMs) ? Math.trunc(options.nowMs) : Date.now();
  const staleThresholdMs =
    typeof options.staleThresholdMs === 'number' && options.staleThresholdMs > 0
      ? options.staleThresholdMs
      : WORKSPACE_SAMPLE_STALE_THRESHOLD_MS;
  const suppressed = Boolean(options.isStale || options.refreshFailed);

  const evaluated =
    nativeSample !== null && nativeSample !== undefined
      ? evaluateWorkspaceNativeSampleAt(nativeSample, nowMs, staleThresholdMs)
      : null;
  const coworkerAvailability = evaluated?.effective_availability ?? 'unavailable';
  const coworkerActivity = evaluated?.effective_activity ?? 'unknown';
  const coworkerFreshness = evaluated?.freshness ?? 'unknown';
  const coworkerLive =
    !suppressed &&
    coworkerAvailability === 'available' &&
    coworkerActivity === 'working';
  const coworkerWaiting =
    !suppressed &&
    coworkerAvailability === 'available' &&
    coworkerFreshness === 'fresh' &&
    (coworkerActivity === 'waiting_for_approval' ||
      coworkerActivity === 'waiting_for_input');

  const agents: ChatWorkAgentView[] = [];
  if (coworkerLive) {
    agents.push({
      key: `${selection.chatKey ?? 'unscoped'}\u0000coworker`,
      role: 'coworker',
      roleLabel: 'Coworker',
      detail: 'Working in Codex',
      itemId: null,
      working: true,
      observedModel: null,
      observedModelRaw: null,
    });
  }
  if (!suppressed) {
    agents.push(...collectLiveChatWorkWorkerAgents(selection, nowMs));
  }

  const workingAgentCount = agents.filter((agent) => agent.working).length;
  const isWorking = workingAgentCount > 0;
  const waitingForHuman = coworkerWaiting;
  const hasFreshNativeChat =
    !suppressed &&
    coworkerAvailability === 'available' &&
    coworkerFreshness === 'fresh';
  const statusLabel = waitingForHuman
    ? 'Waiting for you in Codex'
    : isWorking
      ? 'Working'
      : hasFreshNativeChat
        ? 'Codex chat'
        : null;
  const statusTone: ChatWorkTone = waitingForHuman
    ? 'attention'
    : isWorking
      ? 'working'
      : 'neutral';

  return {
    chatKey: selection.chatKey,
    identity: selection.identity,
    workAvailable: selection.availability === 'available',
    statusCounts: selection.statusCounts,
    items: selection.items,
    events: selection.events,
    presence: selection.presence,
    executions: selection.executions,
    decisionBadges: selection.decisionBadges ?? [],
    bounds: selection.bounds,
    notices: selection.notices,
    coworker: {
      samplePresent: nativeSample !== null && nativeSample !== undefined,
      availability: coworkerAvailability,
      activity: coworkerActivity,
      freshness: coworkerFreshness,
      live: coworkerLive,
      waitingForHuman: coworkerWaiting,
    },
    agents,
    workingAgentCount,
    isWorking,
    waitingForHuman,
    statusLabel,
    statusTone,
  };
}

/**
 * Builds one exact-identity liveness entry per discovered chat. Native samples
 * without a chat_work entry remain visible as Coworker state; chat_work without
 * a native sample keeps durable backlog but no inferred Working/NeedsYou.
 */
export function buildChatWorkLivenessIndex(
  chatWork: unknown,
  nativeSamples: unknown,
  options: ChatWorkLivenessOptions,
): Map<string, ChatWorkLiveness> {
  const workByKey = new Map<string, ChatWorkCandidate>();
  for (const work of mergeChatWorkCandidatesByIdentity(chatWork)) {
    const key = formatWorkspaceChatIdentityKey(work.identity);
    if (key !== null && !workByKey.has(key)) {
      workByKey.set(key, work);
    }
  }

  const sampleByKey = new Map<string, WorkspaceNativeSample>();
  for (const sample of nativeSampleCandidates(nativeSamples)) {
    const key = formatWorkspaceChatIdentityKey(sample.chat_identity);
    if (key !== null && !sampleByKey.has(key)) {
      sampleByKey.set(key, sample);
    }
  }

  const identities = new Map<string, WorkspaceChatIdentity>();
  for (const [key, work] of workByKey) {
    identities.set(key, work.identity);
  }
  for (const [key, sample] of sampleByKey) {
    if (!identities.has(key)) {
      identities.set(key, sample.chat_identity);
    }
  }

  const index = new Map<string, ChatWorkLiveness>();
  const orderedKeys = Array.from(identities.keys()).sort();
  for (const key of orderedKeys) {
    const identity = identities.get(key);
    if (!identity) {
      continue;
    }
    const work = workByKey.get(key);
    const selection =
      work !== undefined
        ? buildChatWorkSelectionFromWork(identity, work)
        : emptyChatWorkSelection(
            identity,
            'No backlog data is recorded for this chat yet.',
          );
    index.set(
      key,
      evaluateChatWorkLiveness(selection, sampleByKey.get(key) ?? null, options),
    );
  }
  return index;
}

export interface ChatWorkLivenessSummary {
  workingAgentCount: number;
  workingChatCount: number;
  waitingChatCount: number;
}

export function summarizeChatWorkLiveness(
  index: ReadonlyMap<string, ChatWorkLiveness>,
  chatKeys?: readonly string[],
): ChatWorkLivenessSummary {
  const keys = chatKeys !== undefined ? chatKeys : Array.from(index.keys());
  let workingAgentCount = 0;
  let workingChatCount = 0;
  let waitingChatCount = 0;
  for (const key of keys) {
    const entry = index.get(key);
    if (!entry) {
      continue;
    }
    workingAgentCount += entry.workingAgentCount;
    if (entry.isWorking) {
      workingChatCount += 1;
    }
    if (entry.waitingForHuman) {
      waitingChatCount += 1;
    }
  }
  return { workingAgentCount, workingChatCount, waitingChatCount };
}

export type SidebarChatStatusKind =
  | 'waiting'
  | 'working'
  | 'idle'
  | 'terminal'
  | 'unknown';

export interface SidebarChatStatusView {
  kind: SidebarChatStatusKind;
  label: string;
  tone: ChatWorkTone;
}

export interface SidebarChatStatusOptions {
  suppressed?: boolean;
}

function isExplicitNonLiveChatWorkWorkerPresence(
  presence: ChatWorkPresence,
): boolean {
  return (
    presence.availability === 'non_live' &&
    presence.freshness !== 'stale' &&
    !presence.live
  );
}

interface ChatWorkMatchedPresenceIndex {
  readonly attemptIndex: ChatWorkExecutionAttemptIndex;
  readonly byExecutionKey: ReadonlyMap<string, ChatWorkPresence[]>;
}

function buildChatWorkMatchedPresenceIndex(
  liveness: ChatWorkLiveness,
): ChatWorkMatchedPresenceIndex {
  const attemptIndex = buildChatWorkExecutionAttemptIndex(liveness.executions ?? []);
  const byExecutionKey = new Map<string, ChatWorkPresence[]>();
  for (const presence of normalizeReconciledChatWorkPresence(liveness.presence)) {
    if (!doesChatWorkPresenceMatchExecutionAttempt(presence, attemptIndex)) {
      continue;
    }
    const joinKey = chatWorkExecutionJoinKey(
      presence.item_id,
      presence.execution_ref,
    );
    const group = byExecutionKey.get(joinKey);
    if (group === undefined) {
      byExecutionKey.set(joinKey, [presence]);
    } else {
      group.push(presence);
    }
  }
  return { attemptIndex, byExecutionKey };
}

function resolveCurrentWorkerNonLiveEvidence(
  item: Pick<ChatWorkItem, 'item_id' | 'current_execution_ref'>,
  matchedPresence: ChatWorkMatchedPresenceIndex,
): 'confirmed' | 'missing' | 'degraded' {
  const executionRef = cleanOptionalString(item.current_execution_ref);
  if (executionRef === null) {
    return 'missing';
  }
  const joinKey = chatWorkExecutionJoinKey(item.item_id, executionRef);
  if (matchedPresence.attemptIndex.conflictingExecutions.has(joinKey)) {
    return 'degraded';
  }
  const matching = matchedPresence.byExecutionKey.get(joinKey);
  if (matching === undefined || matching.length === 0) {
    return 'missing';
  }
  if (
    matching.length === 1 &&
    isExplicitNonLiveChatWorkWorkerPresence(matching[0]!)
  ) {
    return 'confirmed';
  }
  return 'degraded';
}

function hasOmittedChatWorkItems(liveness: ChatWorkLiveness): boolean {
  return !(
    Number.isFinite(liveness.bounds.itemsOmitted) &&
    liveness.bounds.itemsOmitted === 0
  );
}

export function hasObservedCurrentDoingWorkers(
  liveness: ChatWorkLiveness,
): boolean {
  if (liveness.identity === null) {
    return !hasOmittedChatWorkItems(liveness) && !liveness.items.some(
      (item) =>
        item.kind === 'worker' &&
        item.status === 'doing' &&
        cleanOptionalString(item.current_execution_ref) !== null,
    );
  }
  const expectedBindingId = liveness.identity.binding_id;
  const scopedDoingItems = reconcileChatWorkItems(liveness.items).items.filter(
    (item) => item.binding_id === expectedBindingId && item.status === 'doing',
  );
  // Totals from the same binding prove coverage of Doing items when the
  // bounded page omits work in other statuses.
  if (
    hasOmittedChatWorkItems(liveness) &&
    (!liveness.workAvailable || liveness.statusCounts?.doing !== scopedDoingItems.length)
  ) {
    return false;
  }
  const doingWorkerItems = scopedDoingItems.filter(
    (item) => item.kind === 'worker' && cleanOptionalString(item.current_execution_ref) !== null,
  );
  if (doingWorkerItems.length === 0) {
    return (
      liveness.workAvailable ||
      (liveness.bounds.presenceOmitted === 0 &&
        liveness.bounds.executionsOmitted === 0)
    );
  }
  if (!liveness.workAvailable) {
    return false;
  }
  const observedWorkingItemIds = new Set(
    liveness.agents.flatMap((agent) =>
      agent.working && agent.role === 'worker' && agent.itemId !== null
        ? [agent.itemId]
        : [],
    ),
  );
  const matchedPresence = buildChatWorkMatchedPresenceIndex(liveness);
  for (const item of doingWorkerItems) {
    if (
      !observedWorkingItemIds.has(item.item_id) &&
      resolveCurrentWorkerNonLiveEvidence(item, matchedPresence) !== 'confirmed'
    ) {
      return false;
    }
  }
  return true;
}

function hasConfirmedTerminalWorkerPresence(liveness: ChatWorkLiveness): boolean {
  if (
    !liveness.workAvailable ||
    liveness.identity === null ||
    liveness.coworker.samplePresent ||
    hasOmittedChatWorkItems(liveness)
  ) {
    return false;
  }
  const expectedBindingId = liveness.identity.binding_id;
  const workerItems: ChatWorkItem[] = [];
  for (const item of reconcileChatWorkItems(liveness.items).items) {
    if (item.binding_id !== expectedBindingId || item.kind !== 'worker') {
      continue;
    }
    if (item.status === 'doing' || item.status === 'blocked') {
      workerItems.push(item);
    }
  }
  if (workerItems.length === 0) {
    return false;
  }
  const matchedPresence = buildChatWorkMatchedPresenceIndex(liveness);
  let confirmedTerminalCount = 0;
  for (const item of workerItems) {
    const evidence = resolveCurrentWorkerNonLiveEvidence(item, matchedPresence);
    if (item.status === 'doing') {
      if (evidence !== 'confirmed') {
        return false;
      }
      confirmedTerminalCount += 1;
      continue;
    }
    if (evidence === 'confirmed') {
      confirmedTerminalCount += 1;
    } else if (evidence === 'degraded') {
      return false;
    }
  }
  return confirmedTerminalCount > 0;
}

/**
 * Resolves concise sidebar chat status text and tone without conflating an
 * absent, stale, disconnected, or unknown observation with a current explicit
 * idle or terminal sample. Absent evidence stays neutral (`Status unavailable`)
 * and never emits a human-attention warning or fabricates `No live agent`.
 */
export function resolveSidebarChatStatus(
  liveness: ChatWorkLiveness | null | undefined,
  options: SidebarChatStatusOptions = {},
): SidebarChatStatusView {
  if (
    liveness === null ||
    liveness === undefined ||
    options.suppressed === true
  ) {
    return {
      kind: 'unknown',
      label: 'Status unavailable',
      tone: 'neutral',
    };
  }
  if (liveness.waitingForHuman) {
    return {
      kind: 'waiting',
      label: 'Waiting for you in Codex',
      tone: 'attention',
    };
  }
  if (liveness.isWorking) {
    return {
      kind: 'working',
      label: 'Working',
      tone: 'working',
    };
  }
  const hasConfirmedIdleNativeSample =
    liveness.statusLabel !== null &&
    liveness.coworker.samplePresent &&
    liveness.coworker.availability === 'available' &&
    liveness.coworker.freshness === 'fresh' &&
    liveness.coworker.activity === 'idle';
  if (
    hasConfirmedIdleNativeSample &&
    hasObservedCurrentDoingWorkers(liveness)
  ) {
    return {
      kind: 'idle',
      label: 'Idle',
      tone: 'neutral',
    };
  }
  if (hasConfirmedTerminalWorkerPresence(liveness)) {
    return {
      kind: 'terminal',
      label: 'No live agent',
      tone: 'neutral',
    };
  }
  return {
    kind: 'unknown',
    label: 'Status unavailable',
    tone: 'neutral',
  };
}

export interface SidebarChatActorView {
  kind: 'single_agent' | 'multiple_agents';
  role: 'coworker' | 'worker' | null;
  roleLabel: 'Coworker' | 'Worker' | null;
  observedModel: string | null;
  observedModelRaw: string | null;
  workingAgentCount: number;
  label: string;
}

/**
 * Resolves the active actor and verified observed model shown beside `Working`
 * in the sidebar. Never substitutes configured Coworker selection or a Worker's
 * requested model for observed execution telemetry.
 */
export function resolveSidebarChatActor(
  liveness: ChatWorkLiveness | null | undefined,
  options: SidebarChatStatusOptions = {},
): SidebarChatActorView | null {
  const status = resolveSidebarChatStatus(liveness, options);
  if (status.kind !== 'working' || liveness === null || liveness === undefined) {
    return null;
  }
  const liveAgents = liveness.agents.filter((agent) => agent.working);
  if (liveAgents.length === 0) {
    return null;
  }
  if (liveAgents.length === 1) {
    const agent = liveAgents[0]!;
    const observedModelRaw = cleanOptionalString(agent.observedModelRaw ?? null);
    const observedModel = cleanOptionalString(agent.observedModel ?? null);
    return {
      kind: 'single_agent',
      role: agent.role,
      roleLabel: agent.roleLabel,
      observedModel,
      observedModelRaw,
      workingAgentCount: 1,
      label:
        observedModel !== null
          ? `${agent.roleLabel} · ${observedModel}`
          : agent.roleLabel,
    };
  }
  return {
    kind: 'multiple_agents',
    role: null,
    roleLabel: null,
    observedModel: null,
    observedModelRaw: null,
    workingAgentCount: liveAgents.length,
    label: `${liveAgents.length} agents`,
  };
}

export interface SidebarNavCounterView {
  count: number;
  label: string;
  ariaLabel: string;
  tone: 'working' | 'attention';
}

export function formatSidebarWorkingCounter(
  workingAgentCount: number,
): SidebarNavCounterView | null {
  const count = Number.isFinite(workingAgentCount)
    ? Math.max(0, Math.trunc(workingAgentCount))
    : 0;
  if (count <= 0) {
    return null;
  }
  const label = count === 1 ? '1 working agent' : `${count} working agents`;
  return {
    count,
    label,
    ariaLabel: label,
    tone: 'working',
  };
}

export function formatSidebarWaitingCounter(
  waitingChatCount: number,
): SidebarNavCounterView | null {
  const count = Number.isFinite(waitingChatCount)
    ? Math.max(0, Math.trunc(waitingChatCount))
    : 0;
  if (count <= 0) {
    return null;
  }
  return {
    count,
    label: count === 1 ? '1 waiting chat' : `${count} waiting chats`,
    ariaLabel:
      count === 1 ? '1 chat waiting for you' : `${count} chats waiting for you`,
    tone: 'attention',
  };
}

export function formatSidebarLifecycleWaitingLabel(
  lifecycle: 'active' | 'archived',
  waitingChatCount: number,
): string | null {
  const count = Number.isFinite(waitingChatCount)
    ? Math.max(0, Math.trunc(waitingChatCount))
    : 0;
  if (count <= 0) {
    return null;
  }
  const unit = count === 1 ? 'chat' : 'chats';
  return `${count} ${lifecycle} ${unit} waiting for you`;
}

export function formatSidebarLifecycleWorkingLabel(
  lifecycle: 'active' | 'archived',
  workingAgentCount: number,
): string | null {
  const count = Number.isFinite(workingAgentCount)
    ? Math.max(0, Math.trunc(workingAgentCount))
    : 0;
  if (count <= 0) {
    return null;
  }
  const unit = count === 1 ? 'working agent' : 'working agents';
  const viewName = lifecycle === 'archived' ? 'Archive' : 'Active';
  return `${count} ${unit} in ${viewName}`;
}

function compareStringsUtf8(left: string, right: string): number {
  if (left === right) {
    return 0;
  }
  const leftBytes = UTF8_ENCODER.encode(left);
  const rightBytes = UTF8_ENCODER.encode(right);
  const minLen = Math.min(leftBytes.byteLength, rightBytes.byteLength);
  for (let idx = 0; idx < minLen; idx += 1) {
    const diff = (leftBytes[idx] ?? 0) - (rightBytes[idx] ?? 0);
    if (diff !== 0) {
      return diff;
    }
  }
  return leftBytes.byteLength - rightBytes.byteLength;
}

/**
 * Deterministic contract comparator matching `workspace-contract.ts`:
 * 1. `recorded_at_ms === null` sorts first (`0`), timestamped entries after (`1`)
 * 2. `recorded_at_ms` ascending
 * 3. `source_seq` ascending
 * 4. `sub_index` ascending
 * 5. UTF-8 byte order on `scope.source_id`, `source_kind`, `source_record_id`, `item_id`
 *
 * Ascending order places older items at the head and appends newer items at the bottom.
 */
export function compareWorkspaceMessageItems(
  left: WorkspaceMessageItem,
  right: WorkspaceMessageItem,
): number {
  const leftHasTs = left.source_order.recorded_at_ms !== null ? 1 : 0;
  const rightHasTs = right.source_order.recorded_at_ms !== null ? 1 : 0;
  if (leftHasTs !== rightHasTs) {
    return leftHasTs - rightHasTs;
  }
  const leftTs = left.source_order.recorded_at_ms ?? 0;
  const rightTs = right.source_order.recorded_at_ms ?? 0;
  if (leftTs !== rightTs) {
    return leftTs - rightTs;
  }
  if (left.source_order.source_seq !== right.source_order.source_seq) {
    return left.source_order.source_seq - right.source_order.source_seq;
  }
  if (left.source_order.sub_index !== right.source_order.sub_index) {
    return left.source_order.sub_index - right.source_order.sub_index;
  }
  const sourceCmp = compareStringsUtf8(left.scope.source_id, right.scope.source_id);
  if (sourceCmp !== 0) {
    return sourceCmp;
  }
  const kindCmp = compareStringsUtf8(left.source_kind, right.source_kind);
  if (kindCmp !== 0) {
    return kindCmp;
  }
  const recordCmp = compareStringsUtf8(left.source_record_id, right.source_record_id);
  if (recordCmp !== 0) {
    return recordCmp;
  }
  return compareStringsUtf8(left.item_id, right.item_id);
}

/**
 * Deduplicates items by stable `item_id` (retaining the latest payload when the
 * same `item_id` appears multiple times) and orders them deterministically so
 * new records append at the bottom.
 */
export function orderWorkspaceMessageItems(
  items: readonly WorkspaceMessageItem[],
): WorkspaceMessageItem[] {
  const byId = new Map<string, WorkspaceMessageItem>();
  for (const item of items) {
    if (typeof item.item_id !== 'string' || item.item_id.trim().length === 0) {
      continue;
    }
    byId.set(item.item_id, item);
  }
  return Array.from(byId.values()).sort(compareWorkspaceMessageItems);
}

function isChatSummary(
  value: WorkspaceChatSummary | WorkspaceChatIdentity,
): value is WorkspaceChatSummary {
  return 'identity' in value && typeof value.identity === 'object' && value.identity !== null;
}

/**
 * Resolves a canonical per-chat scroll state key. Never uses mutable display
 * labels (`thread_label`), `job_id`, or `sessionId` as chat identity.
 */
export function resolveMessageScrollChatKey(
  target: WorkspaceChatSummary | WorkspaceChatIdentity | string | null | undefined,
): string {
  if (target === null || target === undefined) {
    return '__none__';
  }
  if (typeof target === 'string') {
    const trimmed = target.trim();
    return trimmed.length > 0 ? `key:${trimmed}` : '__unscoped__';
  }
  const identity = isChatSummary(target) ? target.identity : target;
  const canonical = formatWorkspaceChatIdentityKey(identity);
  if (canonical !== null) {
    return canonical;
  }
  return [
    'wchat:fallback',
    identity.source_id,
    identity.binding_id,
    identity.thread_uuid,
    identity.canonical_project_scope,
  ].join('\u0000');
}

export interface MessageViewportMetrics {
  readonly scrollTop: number;
  readonly clientHeight: number;
  readonly scrollHeight: number;
}

export interface ContentOffsetMessageItem {
  readonly itemId: string;
  /** Item top offset relative to scrollable content origin (`0` at content top). */
  readonly offsetTopPx: number;
  /** Item border-box height in pixels. */
  readonly heightPx: number;
}

export interface MeasuredMessageItem {
  readonly itemId: string;
  /**
   * Pixel offset of the item's top edge relative to the scrollport's inner top edge.
   * Negative when the item starts above the visible viewport; `0` when aligned with
   * the top edge; positive when starting below top padding or a preceding gap.
   */
  readonly relativeTopPx: number;
  /** Rendered border-box height in pixels. */
  readonly heightPx: number;
}

export interface MessageScrollAnchor {
  readonly itemId: string;
  readonly offsetPx: number;
}

export type MessageScrollMode = 'follow' | 'reading';

export interface MessageScrollState {
  readonly chatKey: string;
  readonly initialized: boolean;
  readonly mode: MessageScrollMode;
  readonly anchor: MessageScrollAnchor | null;
  readonly orderedItemIds: readonly string[];
  readonly seenItemIds: ReadonlySet<string>;
  readonly unseenItemIds: ReadonlySet<string>;
  readonly pendingNewCount: number;
}

export type MessageScrollAction =
  | { readonly kind: 'none' }
  | { readonly kind: 'scroll_to_bottom' }
  | {
      readonly kind: 'preserve_anchor';
      readonly anchor: MessageScrollAnchor;
      readonly anchorWasTrimmed: boolean;
    };

export interface MessageScrollSyncResult {
  readonly state: MessageScrollState;
  readonly orderedItems: readonly WorkspaceMessageItem[];
  readonly action: MessageScrollAction;
}

export type MessageScrollResizeAction =
  | { readonly kind: 'none' }
  | { readonly kind: 'scroll_to_bottom'; readonly targetScrollTop: number }
  | {
      readonly kind: 'restore_anchor';
      readonly anchor: MessageScrollAnchor;
      readonly targetScrollTop: number;
    };

export interface MessageScrollResizeDecision {
  readonly state: MessageScrollState;
  readonly action: MessageScrollResizeAction;
}

function sanitizeMetric(value: number): number {
  return Number.isFinite(value) ? value : 0;
}

export function maxScrollTopPx(metrics: MessageViewportMetrics): number {
  const clientHeight = Math.max(0, sanitizeMetric(metrics.clientHeight));
  const scrollHeight = Math.max(0, sanitizeMetric(metrics.scrollHeight));
  return Math.max(0, scrollHeight - clientHeight);
}

export function distanceFromBottomPx(metrics: MessageViewportMetrics): number {
  const scrollTop = Math.max(0, sanitizeMetric(metrics.scrollTop));
  return Math.max(0, maxScrollTopPx(metrics) - scrollTop);
}

export function isNearBottom(
  metrics: MessageViewportMetrics,
  thresholdPx: number = DEFAULT_BOTTOM_FOLLOW_THRESHOLD_PX,
): boolean {
  const safeThreshold =
    Number.isFinite(thresholdPx) && thresholdPx >= 0
      ? thresholdPx
      : DEFAULT_BOTTOM_FOLLOW_THRESHOLD_PX;
  return distanceFromBottomPx(metrics) <= safeThreshold;
}

/**
 * Converts content-origin offsets (`offsetTop`, `height`) and `scrollTop` into
 * viewport-relative measurements matching `getBoundingClientRect()` geometry.
 */
export function measureItemsFromContentOffsets(
  items: readonly ContentOffsetMessageItem[],
  scrollTopPx: number,
): MeasuredMessageItem[] {
  const safeScrollTop = Math.max(0, sanitizeMetric(scrollTopPx));
  return items.map((item) => ({
    itemId: item.itemId,
    relativeTopPx: sanitizeMetric(item.offsetTopPx) - safeScrollTop,
    heightPx: Math.max(0, sanitizeMetric(item.heightPx)),
  }));
}

/**
 * Measures rendered message item elements inside a real DOM scroll container.
 * Uses `getBoundingClientRect()` relative to the scrollport's inner top border
 * edge (`scrollerRect.top + scroller.clientTop`) so sticky headers, padding,
 * gaps, or positioned wrappers never skew offsets.
 */
export function measureDomMessageViewport(
  scroller: HTMLElement,
  itemSelector: string = '[data-message-item-id]',
): { metrics: MessageViewportMetrics; items: MeasuredMessageItem[] } {
  const metrics: MessageViewportMetrics = {
    scrollTop: scroller.scrollTop,
    clientHeight: scroller.clientHeight,
    scrollHeight: scroller.scrollHeight,
  };
  const scrollerRect = scroller.getBoundingClientRect();
  const innerTopPx = scrollerRect.top + (scroller.clientTop || 0);
  const nodeList = scroller.querySelectorAll<HTMLElement>(itemSelector);
  const items: MeasuredMessageItem[] = [];
  for (const element of nodeList) {
    const itemId =
      element.getAttribute('data-message-item-id') ?? element.getAttribute('data-item-id');
    if (!itemId) {
      continue;
    }
    const rect = element.getBoundingClientRect();
    items.push({
      itemId,
      relativeTopPx: rect.top - innerTopPx,
      heightPx: rect.height,
    });
  }
  return { metrics, items };
}

/**
 * Captures the first message intersecting the visible viewport, along with its
 * exact pixel offset from the viewport top edge.
 */
export function captureFirstVisibleMessageAnchor(
  measuredItems: readonly MeasuredMessageItem[],
): MessageScrollAnchor | null {
  if (measuredItems.length === 0) {
    return null;
  }
  for (const item of measuredItems) {
    const isVisible =
      item.heightPx > 0
        ? item.relativeTopPx + item.heightPx > VISIBILITY_EPSILON_PX
        : item.relativeTopPx >= 0;
    if (isVisible) {
      return {
        itemId: item.itemId,
        offsetPx: item.relativeTopPx,
      };
    }
  }
  for (const item of measuredItems) {
    if (item.relativeTopPx + item.heightPx > 0) {
      return {
        itemId: item.itemId,
        offsetPx: item.relativeTopPx,
      };
    }
  }
  const last = measuredItems[measuredItems.length - 1]!;
  return {
    itemId: last.itemId,
    offsetPx: last.relativeTopPx,
  };
}

/**
 * Computes the clamped `scrollTop` that places the anchored item back at
 * `targetOffsetPx` from the scrollport top edge.
 */
export function computeAnchorScrollTop(
  metrics: MessageViewportMetrics,
  currentAnchorRelativeTopPx: number,
  targetOffsetPx: number,
): number {
  const currentScrollTop = Math.max(0, sanitizeMetric(metrics.scrollTop));
  const deltaPx = sanitizeMetric(currentAnchorRelativeTopPx) - sanitizeMetric(targetOffsetPx);
  const unclamped = currentScrollTop + deltaPx;
  const maxTop = maxScrollTopPx(metrics);
  return Math.min(maxTop, Math.max(0, unclamped));
}

function boundSeenSet(
  seen: Set<string>,
  protectedIds: readonly string[],
  maxSize: number = MAX_TRACKED_SEEN_MESSAGE_IDS,
): Set<string> {
  if (seen.size <= maxSize) {
    return seen;
  }
  const protectedSet = new Set(protectedIds);
  const excess = seen.size - maxSize;
  let removed = 0;
  const trimmed = new Set<string>();
  for (const id of seen) {
    if (removed < excess && !protectedSet.has(id)) {
      removed += 1;
      continue;
    }
    trimmed.add(id);
  }
  return trimmed;
}

export function createMessageScrollState(chatKey: string): MessageScrollState {
  return {
    chatKey,
    initialized: false,
    mode: 'follow',
    anchor: null,
    orderedItemIds: [],
    seenItemIds: new Set<string>(),
    unseenItemIds: new Set<string>(),
    pendingNewCount: 0,
  };
}

function resolveSurvivingAnchor(
  previousAnchor: MessageScrollAnchor | null,
  previousOrderedIds: readonly string[],
  nextOrderedIds: readonly string[],
  nextIdSet: ReadonlySet<string>,
): { anchor: MessageScrollAnchor | null; trimmed: boolean } {
  if (nextOrderedIds.length === 0) {
    return { anchor: null, trimmed: false };
  }
  if (previousAnchor !== null && nextIdSet.has(previousAnchor.itemId)) {
    return { anchor: previousAnchor, trimmed: false };
  }
  if (previousAnchor !== null) {
    const prevIdx = previousOrderedIds.indexOf(previousAnchor.itemId);
    if (prevIdx >= 0) {
      for (let idx = prevIdx + 1; idx < previousOrderedIds.length; idx += 1) {
        const candidateId = previousOrderedIds[idx]!;
        if (nextIdSet.has(candidateId)) {
          return {
            anchor: { itemId: candidateId, offsetPx: 0 },
            trimmed: true,
          };
        }
      }
      for (let idx = prevIdx - 1; idx >= 0; idx -= 1) {
        const candidateId = previousOrderedIds[idx]!;
        if (nextIdSet.has(candidateId)) {
          return {
            anchor: { itemId: candidateId, offsetPx: 0 },
            trimmed: true,
          };
        }
      }
    }
  }
  return {
    anchor: { itemId: nextOrderedIds[0]!, offsetPx: 0 },
    trimmed: previousAnchor !== null,
  };
}

interface OrderedScrollSyncResult {
  readonly state: MessageScrollState;
  readonly action: MessageScrollAction;
}

/**
 * Shared anchor-preserving reducer for an already-ordered stable item-id list.
 * Message records and chat-work event views both use this implementation so
 * append, head-trimming, follow/reading, and new-event behavior stay identical.
 */
function syncOrderedScrollItemIds(
  state: MessageScrollState,
  nextOrderedIds: readonly string[],
): OrderedScrollSyncResult {
  const nextIdSet = new Set(nextOrderedIds);

  if (!state.initialized || state.mode === 'follow') {
    const nextSeen = new Set(state.seenItemIds);
    for (const id of state.unseenItemIds) {
      nextSeen.add(id);
    }
    for (const id of nextOrderedIds) {
      nextSeen.add(id);
    }
    const boundedSeen = boundSeenSet(nextSeen, nextOrderedIds);
    const nextState: MessageScrollState = {
      chatKey: state.chatKey,
      initialized: true,
      mode: 'follow',
      anchor: null,
      orderedItemIds: nextOrderedIds,
      seenItemIds: boundedSeen,
      unseenItemIds: new Set<string>(),
      pendingNewCount: 0,
    };
    return {
      state: nextState,
      action: nextOrderedIds.length > 0 ? { kind: 'scroll_to_bottom' } : { kind: 'none' },
    };
  }

  // `reading` mode: user scrolled up to inspect older records.
  const nextUnseen = new Set<string>();
  for (const existingUnseen of state.unseenItemIds) {
    if (nextIdSet.has(existingUnseen)) {
      nextUnseen.add(existingUnseen);
    }
  }
  for (const id of nextOrderedIds) {
    if (!state.seenItemIds.has(id) && !nextUnseen.has(id)) {
      nextUnseen.add(id);
    }
  }

  const boundedSeen = boundSeenSet(new Set(state.seenItemIds), nextOrderedIds);
  const { anchor: resolvedAnchor, trimmed } = resolveSurvivingAnchor(
    state.anchor,
    state.orderedItemIds,
    nextOrderedIds,
    nextIdSet,
  );

  const nextState: MessageScrollState = {
    chatKey: state.chatKey,
    initialized: true,
    mode: 'reading',
    anchor: resolvedAnchor,
    orderedItemIds: nextOrderedIds,
    seenItemIds: boundedSeen,
    unseenItemIds: nextUnseen,
    pendingNewCount: nextUnseen.size,
  };

  return {
    state: nextState,
    action:
      resolvedAnchor !== null
        ? {
            kind: 'preserve_anchor',
            anchor: resolvedAnchor,
            anchorWasTrimmed: trimmed,
          }
        : { kind: 'none' },
  };
}

/**
 * Reconciles incoming `WorkspaceMessageItem` records with the chat's current
 * scroll state:
 * - Orders items deterministically and deduplicates by `item_id`.
 * - In `follow` mode (including initial chat load), keeps viewport pinned to
 *   the bottom and marks all items as seen (`pendingNewCount === 0`).
 * - In `reading` mode, preserves the active anchor (falling back cleanly if
 *   head-trimming evicted the anchored item) and counts ONLY genuinely unseen
 *   `item_id`s toward `pendingNewCount`. Updating an already-known `item_id`
 *   never triggers `new-events`.
 */
export function syncMessageScrollItems(
  state: MessageScrollState,
  items: readonly WorkspaceMessageItem[],
): MessageScrollSyncResult {
  const orderedItems = orderWorkspaceMessageItems(items);
  const sync = syncOrderedScrollItemIds(
    state,
    orderedItems.map((item) => item.item_id),
  );
  return {
    state: sync.state,
    orderedItems,
    action: sync.action,
  };
}

export interface ChatWorkEventScrollSyncResult {
  readonly state: MessageScrollState;
  readonly action: MessageScrollAction;
}

/**
 * Reconciles the minimal chat-work stream's chronological event views with the
 * same tested message anchor reducer. `eventId` is the stable visible identity;
 * appends and head-trimming never replace it with a viewport `scrollTop`.
 */
export function syncChatWorkEventScroll(
  state: MessageScrollState,
  events: readonly Pick<ChatWorkEventView, 'eventId'>[],
): ChatWorkEventScrollSyncResult {
  const seenIds = new Set<string>();
  const orderedEventIds: string[] = [];
  for (const event of events) {
    const eventId = event.eventId;
    if (typeof eventId !== 'string' || eventId.trim().length === 0 || seenIds.has(eventId)) {
      continue;
    }
    seenIds.add(eventId);
    orderedEventIds.push(eventId);
  }
  return syncOrderedScrollItemIds(state, orderedEventIds);
}

/**
 * Updates scroll mode and first-visible-item anchor from a user scroll event.
 * - Within `thresholdPx` of the bottom: engages `follow`, clears anchor, and
 *   acknowledges any pending `new-events` items as seen.
 * - Above `thresholdPx`: engages `reading` and records the first visible item's
 *   `item_id` and exact pixel offset from the viewport top.
 */
export function handleMessageViewportScroll(
  state: MessageScrollState,
  metrics: MessageViewportMetrics,
  measuredItems: readonly MeasuredMessageItem[],
  thresholdPx: number = DEFAULT_BOTTOM_FOLLOW_THRESHOLD_PX,
): MessageScrollState {
  if (isNearBottom(metrics, thresholdPx)) {
    const nextSeen = new Set(state.seenItemIds);
    for (const id of state.unseenItemIds) {
      nextSeen.add(id);
    }
    for (const id of state.orderedItemIds) {
      nextSeen.add(id);
    }
    for (const item of measuredItems) {
      nextSeen.add(item.itemId);
    }
    return {
      chatKey: state.chatKey,
      initialized: true,
      mode: 'follow',
      anchor: null,
      orderedItemIds: state.orderedItemIds,
      seenItemIds: boundSeenSet(nextSeen, state.orderedItemIds),
      unseenItemIds: new Set<string>(),
      pendingNewCount: 0,
    };
  }

  const capturedAnchor = captureFirstVisibleMessageAnchor(measuredItems) ?? state.anchor;
  const nextSeen = new Set(state.seenItemIds);
  if (!state.initialized) {
    for (const id of state.orderedItemIds) {
      nextSeen.add(id);
    }
    for (const item of measuredItems) {
      nextSeen.add(item.itemId);
    }
  }

  return {
    chatKey: state.chatKey,
    initialized: true,
    mode: 'reading',
    anchor: capturedAnchor,
    orderedItemIds: state.orderedItemIds,
    seenItemIds: boundSeenSet(nextSeen, state.orderedItemIds),
    unseenItemIds: state.unseenItemIds,
    pendingNewCount: state.unseenItemIds.size,
  };
}

/**
 * Computes the deterministic scroll adjustment when the scrollport or message
 * content resizes without user scrolling:
 * - In `follow` mode: stays pinned to the new `maxScrollTopPx`.
 * - In `reading` mode: preserves the anchored item's exact `offsetPx` relative
 *   to the viewport top edge without altering `anchor.offsetPx`.
 */
export function resolveMessageViewportResize(
  state: MessageScrollState,
  metrics: MessageViewportMetrics,
  measuredItems: readonly MeasuredMessageItem[],
): MessageScrollResizeDecision {
  if (state.mode === 'follow') {
    if (measuredItems.length === 0 && state.orderedItemIds.length === 0) {
      return { state, action: { kind: 'none' } };
    }
    return {
      state,
      action: {
        kind: 'scroll_to_bottom',
        targetScrollTop: maxScrollTopPx(metrics),
      },
    };
  }

  const activeAnchor = state.anchor ?? captureFirstVisibleMessageAnchor(measuredItems);
  if (activeAnchor === null) {
    return { state, action: { kind: 'none' } };
  }

  const nextState =
    state.anchor === null
      ? {
          ...state,
          anchor: activeAnchor,
        }
      : state;

  const measuredAnchor = measuredItems.find((item) => item.itemId === activeAnchor.itemId);
  if (!measuredAnchor) {
    return { state: nextState, action: { kind: 'none' } };
  }

  const targetScrollTop = computeAnchorScrollTop(
    metrics,
    measuredAnchor.relativeTopPx,
    activeAnchor.offsetPx,
  );
  return {
    state: nextState,
    action: {
      kind: 'restore_anchor',
      anchor: activeAnchor,
      targetScrollTop,
    },
  };
}

/**
 * Explicit user action triggered by the single controlled `new-events` button:
 * marks all current items as seen, clears `pendingNewCount`, re-engages
 * `follow` mode, and instructs the viewport to scroll to the end.
 */
export function jumpToLatestMessages(state: MessageScrollState): {
  readonly state: MessageScrollState;
  readonly action: { readonly kind: 'scroll_to_bottom' };
} {
  const nextSeen = new Set(state.seenItemIds);
  for (const id of state.unseenItemIds) {
    nextSeen.add(id);
  }
  for (const id of state.orderedItemIds) {
    nextSeen.add(id);
  }
  return {
    state: {
      chatKey: state.chatKey,
      initialized: true,
      mode: 'follow',
      anchor: null,
      orderedItemIds: state.orderedItemIds,
      seenItemIds: boundSeenSet(nextSeen, state.orderedItemIds),
      unseenItemIds: new Set<string>(),
      pendingNewCount: 0,
    },
    action: { kind: 'scroll_to_bottom' },
  };
}

// ---------------------------------------------------------------------------
// Isolated Per-Chat Scroll State Store
// ---------------------------------------------------------------------------

export interface MessageScrollStore {
  readonly activeChatKey: string;
  readonly byChatKey: ReadonlyMap<string, MessageScrollState>;
}

export function createMessageScrollStore(
  initialChat?: WorkspaceChatSummary | WorkspaceChatIdentity | string | null,
): MessageScrollStore {
  const activeChatKey = resolveMessageScrollChatKey(initialChat);
  const byChatKey = new Map<string, MessageScrollState>();
  byChatKey.set(activeChatKey, createMessageScrollState(activeChatKey));
  return {
    activeChatKey,
    byChatKey,
  };
}

export function getActiveChatScrollState(store: MessageScrollStore): MessageScrollState {
  return (
    store.byChatKey.get(store.activeChatKey) ?? createMessageScrollState(store.activeChatKey)
  );
}

export function getChatScrollState(
  store: MessageScrollStore,
  target: WorkspaceChatSummary | WorkspaceChatIdentity | string | null | undefined,
): MessageScrollState {
  const key = resolveMessageScrollChatKey(target);
  return store.byChatKey.get(key) ?? createMessageScrollState(key);
}

/**
 * Switches the active chat without mixing scroll mode, anchors, or seen/unseen
 * `item_id` sets across chats. Returning to an earlier chat restores its own
 * isolated state.
 */
export function switchMessageScrollChat(
  store: MessageScrollStore,
  nextChat: WorkspaceChatSummary | WorkspaceChatIdentity | string | null | undefined,
): MessageScrollStore {
  const nextKey = resolveMessageScrollChatKey(nextChat);
  if (nextKey === store.activeChatKey && store.byChatKey.has(nextKey)) {
    return store;
  }
  const nextMap = new Map(store.byChatKey);
  if (!nextMap.has(nextKey)) {
    nextMap.set(nextKey, createMessageScrollState(nextKey));
  }
  return {
    activeChatKey: nextKey,
    byChatKey: nextMap,
  };
}

export function setChatScrollState(
  store: MessageScrollStore,
  chatState: MessageScrollState,
): MessageScrollStore {
  const nextMap = new Map(store.byChatKey);
  nextMap.set(chatState.chatKey, chatState);
  return {
    activeChatKey: store.activeChatKey,
    byChatKey: nextMap,
  };
}

// ---------------------------------------------------------------------------
// Strict Four-Part Chat Isolation & Job-Scope Intersection Helpers
// ---------------------------------------------------------------------------

function isUsableJobId(jobId: string | null | undefined): jobId is string {
  return (
    typeof jobId === 'string' &&
    jobId.length > 0 &&
    jobId.trim() === jobId &&
    jobId !== 'unknown'
  );
}

function resolveUnambiguousSourceProjectScope(
  sourceId: string,
  observation?: Pick<ObservationSnapshot, 'sources' | 'jobs'> | null,
  jobHistories?: readonly WorkspaceJobHistory[] | null,
): string | null {
  if (!observation) {
    return null;
  }
  const matchingSources = observation.sources.filter((src) => src.id === sourceId);
  if (matchingSources.length !== 1) {
    return null;
  }
  const rawPath = matchingSources[0]?.project_path ?? null;
  if (!isValidCanonicalProjectScope(rawPath)) {
    return null;
  }

  for (const job of observation.jobs) {
    if (
      job.source_id === sourceId &&
      job.project_path !== null &&
      job.project_path !== rawPath
    ) {
      return null;
    }
  }

  if (jobHistories) {
    for (const history of jobHistories) {
      if (
        history.job.source_id === sourceId &&
        history.job.chat_identity !== null &&
        history.job.chat_identity.canonical_project_scope !== rawPath
      ) {
        return null;
      }
    }
  }

  return rawPath;
}

function doesJobHistoryConflictWithChat(
  history: WorkspaceJobHistory,
  chat: WorkspaceChatSummary,
): boolean {
  if (history.job.source_id !== chat.identity.source_id) {
    return true;
  }
  if (history.job.binding_id !== null && history.job.binding_id !== chat.identity.binding_id) {
    return true;
  }
  if (history.runs.some((run) => run.binding_id !== chat.identity.binding_id)) {
    return true;
  }
  if (
    history.job.chat_identity !== null &&
    (!isValidWorkspaceChatIdentity(history.job.chat_identity) ||
      !workspaceChatIdentitiesEqual(history.job.chat_identity, chat.identity))
  ) {
    return true;
  }
  return false;
}

function doesObservationJobConflictWithChat(
  job: ObservationJob,
  chat: WorkspaceChatSummary,
): boolean {
  if (job.source_id !== chat.identity.source_id) {
    return true;
  }
  if (job.binding_id !== null && job.binding_id !== chat.identity.binding_id) {
    return true;
  }
  if (job.thread_uuid !== null && job.thread_uuid !== chat.identity.thread_uuid) {
    return true;
  }
  if (job.project_path !== null && job.project_path !== chat.identity.canonical_project_scope) {
    return true;
  }
  return false;
}

/**
 * Collects verified per-chat `job_id`s on `chat.identity.source_id` backed by an
 * exact four-part `WorkspaceChatIdentity` and free of conflicting sibling records.
 */
export function resolveVerifiedChatJobIds(
  chat: WorkspaceChatSummary | null | undefined,
  jobHistories?: readonly WorkspaceJobHistory[] | null,
  observation?: Pick<ObservationSnapshot, 'sources' | 'jobs'> | null,
): ReadonlySet<string> {
  if (!chat || !isValidWorkspaceChatIdentity(chat.identity)) {
    return new Set<string>();
  }

  const verified = new Set<string>();
  const conflicted = new Set<string>();

  if (jobHistories) {
    for (const history of jobHistories) {
      if (history.job.source_id !== chat.identity.source_id) {
        continue;
      }
      const jobId = history.job.job_id;
      if (!isUsableJobId(jobId)) {
        continue;
      }
      if (doesJobHistoryConflictWithChat(history, chat)) {
        conflicted.add(jobId);
        continue;
      }
      if (history.job.chat_identity !== null) {
        verified.add(jobId);
      }
    }
  }

  if (observation) {
    let unambiguousSourcePath: string | null | undefined;
    for (const obsJob of observation.jobs) {
      if (obsJob.source_id !== chat.identity.source_id) {
        continue;
      }
      if (!isUsableJobId(obsJob.id)) {
        continue;
      }
      if (doesObservationJobConflictWithChat(obsJob, chat)) {
        conflicted.add(obsJob.id);
        continue;
      }
      if (obsJob.project_path === null && unambiguousSourcePath === undefined) {
        unambiguousSourcePath = resolveUnambiguousSourceProjectScope(
          chat.identity.source_id,
          observation,
          jobHistories,
        );
      }
      const resolvedScopePath = obsJob.project_path ?? unambiguousSourcePath ?? null;
      if (
        obsJob.binding_id !== null &&
        obsJob.thread_uuid !== null &&
        resolvedScopePath !== null
      ) {
        const candidateIdentity = {
          source_id: obsJob.source_id,
          binding_id: obsJob.binding_id,
          thread_uuid: obsJob.thread_uuid,
          canonical_project_scope: resolvedScopePath,
        };
        if (
          isValidWorkspaceChatIdentity(candidateIdentity) &&
          workspaceChatIdentitiesEqual(candidateIdentity, chat.identity)
        ) {
          verified.add(obsJob.id);
        }
      }
    }
  }

  for (const id of conflicted) {
    verified.delete(id);
  }
  return verified;
}

/**
 * Determines whether a `WorkspaceJobHistory` belongs to a selected `chat`.
 * Requires an exact four-part `WorkspaceChatIdentity` (or a verified per-chat
 * known job mapping with all available fields agreeing). Never infers ownership
 * from `source_id`/`binding_id` alone or absence of sibling jobs.
 */
export function doesJobBelongToChat(
  history: WorkspaceJobHistory,
  chat: WorkspaceChatSummary,
  knownChatJobIds?: ReadonlySet<string>,
): boolean {
  if (!isValidWorkspaceChatIdentity(chat.identity)) {
    return false;
  }
  if (doesJobHistoryConflictWithChat(history, chat)) {
    return false;
  }
  if (history.job.chat_identity !== null) {
    return true;
  }
  if (
    knownChatJobIds &&
    isUsableJobId(history.job.job_id) &&
    knownChatJobIds.has(history.job.job_id)
  ) {
    return true;
  }
  return false;
}

export function filterJobsForChat(
  jobHistories: readonly WorkspaceJobHistory[],
  chat: WorkspaceChatSummary | null,
  knownChatJobIds?: ReadonlySet<string>,
): WorkspaceJobHistory[] {
  if (!chat) {
    return [...jobHistories];
  }
  if (!isValidWorkspaceChatIdentity(chat.identity)) {
    return [];
  }

  const conflictedIds = new Set<string>();
  for (const entry of jobHistories) {
    if (
      entry.job.source_id === chat.identity.source_id &&
      isUsableJobId(entry.job.job_id) &&
      doesJobHistoryConflictWithChat(entry, chat)
    ) {
      conflictedIds.add(entry.job.job_id);
    }
  }

  const safeKnownIds = knownChatJobIds
    ? new Set(Array.from(knownChatJobIds).filter((id) => !conflictedIds.has(id)))
    : undefined;

  return jobHistories.filter(
    (history) =>
      !conflictedIds.has(history.job.job_id) &&
      doesJobBelongToChat(history, chat, safeKnownIds),
  );
}

function doesMessageConflictWithChat(
  item: WorkspaceMessageItem,
  chat: WorkspaceChatSummary,
): boolean {
  const { scope } = item;
  if (scope.source_id !== chat.identity.source_id) {
    return true;
  }
  if (scope.binding_id !== null && scope.binding_id !== chat.identity.binding_id) {
    return true;
  }
  if (scope.thread_uuid !== null && scope.thread_uuid !== chat.identity.thread_uuid) {
    return true;
  }
  if (
    scope.canonical_project_scope !== null &&
    scope.canonical_project_scope !== chat.identity.canonical_project_scope
  ) {
    return true;
  }
  if (
    scope.chat_identity !== null &&
    (!isValidWorkspaceChatIdentity(scope.chat_identity) ||
      !workspaceChatIdentitiesEqual(scope.chat_identity, chat.identity))
  ) {
    return true;
  }
  return false;
}

/**
 * Determines whether a `WorkspaceMessageItem` belongs to a selected `chat`.
 * Requires an exact four-part `WorkspaceChatIdentity` or a genuine verified
 * per-chat known job mapping with all available scope fields agreeing.
 */
export function doesMessageBelongToChat(
  item: WorkspaceMessageItem,
  chat: WorkspaceChatSummary,
  knownChatJobIds?: ReadonlySet<string>,
): boolean {
  if (!isValidWorkspaceChatIdentity(chat.identity)) {
    return false;
  }
  if (doesMessageConflictWithChat(item, chat)) {
    return false;
  }
  const { scope } = item;
  if (scope.chat_identity !== null) {
    return true;
  }
  if (
    scope.binding_id !== null &&
    scope.thread_uuid !== null &&
    scope.canonical_project_scope !== null
  ) {
    const candidateIdentity = {
      source_id: scope.source_id,
      binding_id: scope.binding_id,
      thread_uuid: scope.thread_uuid,
      canonical_project_scope: scope.canonical_project_scope,
    };
    return (
      isValidWorkspaceChatIdentity(candidateIdentity) &&
      workspaceChatIdentitiesEqual(candidateIdentity, chat.identity)
    );
  }
  if (
    knownChatJobIds &&
    isUsableJobId(scope.job_id) &&
    knownChatJobIds.has(scope.job_id)
  ) {
    return true;
  }
  return false;
}

export function filterMessagesForChat(
  items: readonly WorkspaceMessageItem[],
  chat: WorkspaceChatSummary | null,
  knownChatJobIds?: ReadonlySet<string>,
): WorkspaceMessageItem[] {
  if (!chat) {
    return [...items];
  }
  if (!isValidWorkspaceChatIdentity(chat.identity)) {
    return [];
  }

  const conflictedJobIds = new Set<string>();
  for (const entry of items) {
    if (
      entry.scope.source_id === chat.identity.source_id &&
      isUsableJobId(entry.scope.job_id) &&
      doesMessageConflictWithChat(entry, chat)
    ) {
      conflictedJobIds.add(entry.scope.job_id);
    }
  }

  const safeKnownIds = knownChatJobIds
    ? new Set(Array.from(knownChatJobIds).filter((id) => !conflictedJobIds.has(id)))
    : undefined;

  return items.filter(
    (item) =>
      (!isUsableJobId(item.scope.job_id) || !conflictedJobIds.has(item.scope.job_id)) &&
      doesMessageBelongToChat(item, chat, safeKnownIds),
  );
}

export interface ObservationChatMatchContext {
  readonly knownChatJobIds?: ReadonlySet<string>;
  readonly observation?: Pick<ObservationSnapshot, 'sources' | 'jobs'> | null;
  readonly jobHistories?: readonly WorkspaceJobHistory[] | null;
}

/**
 * Determines whether an `ObservationRequest` belongs to a selected `chat`.
 * Never infers ownership from absence of sibling requests, partial binding/thread
 * fields, or display labels (`thread_label`, `project_label`).
 */
export function doesObservationRequestMatchChat(
  request: ObservationRequest,
  chat: WorkspaceChatSummary,
  context?: ObservationChatMatchContext,
): boolean {
  if (!isValidWorkspaceChatIdentity(chat.identity)) {
    return false;
  }
  if (request.source_id !== chat.identity.source_id) {
    return false;
  }
  if (request.binding_id !== null && request.binding_id !== chat.identity.binding_id) {
    return false;
  }
  if (request.thread_uuid !== null && request.thread_uuid !== chat.identity.thread_uuid) {
    return false;
  }

  let requestProjectScope: string | null = null;
  if (request.project_path !== undefined && request.project_path !== null) {
    if (!isValidCanonicalProjectScope(request.project_path)) {
      return false;
    }
    if (request.project_path !== chat.identity.canonical_project_scope) {
      return false;
    }
    requestProjectScope = request.project_path;
  }

  const jobId = isUsableJobId(request.job_id) ? request.job_id : null;
  let linkedObsJob: ObservationJob | null = null;

  if (jobId !== null && context?.observation) {
    const matchingObsJobs = context.observation.jobs.filter(
      (candidate) => candidate.source_id === request.source_id && candidate.id === jobId,
    );
    for (const candidate of matchingObsJobs) {
      if (doesObservationJobConflictWithChat(candidate, chat)) {
        return false;
      }
    }
    if (matchingObsJobs.length === 1) {
      linkedObsJob = matchingObsJobs[0] ?? null;
    }
  }

  if (jobId !== null && context?.jobHistories) {
    for (const history of context.jobHistories) {
      if (
        history.job.source_id === request.source_id &&
        history.job.job_id === jobId &&
        doesJobHistoryConflictWithChat(history, chat)
      ) {
        return false;
      }
    }
  }

  if (jobId !== null) {
    const derivedVerified = resolveVerifiedChatJobIds(
      chat,
      context?.jobHistories,
      context?.observation,
    );
    if (derivedVerified.has(jobId) || context?.knownChatJobIds?.has(jobId)) {
      return true;
    }
  }

  const effectiveBindingId = request.binding_id ?? linkedObsJob?.binding_id ?? null;
  const effectiveThreadUuid = request.thread_uuid ?? linkedObsJob?.thread_uuid ?? null;
  const fallbackSourceScope =
    requestProjectScope === null && (linkedObsJob?.project_path ?? null) === null
      ? resolveUnambiguousSourceProjectScope(
          request.source_id,
          context?.observation,
          context?.jobHistories,
        )
      : null;
  const effectiveProjectScope =
    requestProjectScope ?? linkedObsJob?.project_path ?? fallbackSourceScope;

  if (
    effectiveBindingId !== null &&
    effectiveThreadUuid !== null &&
    effectiveProjectScope !== null
  ) {
    const candidateIdentity = {
      source_id: request.source_id,
      binding_id: effectiveBindingId,
      thread_uuid: effectiveThreadUuid,
      canonical_project_scope: effectiveProjectScope,
    };
    return (
      isValidWorkspaceChatIdentity(candidateIdentity) &&
      workspaceChatIdentitiesEqual(candidateIdentity, chat.identity)
    );
  }

  return false;
}

/**
 * Intersects optional job scope (`ActivityFeedScope`) with selected-chat scope.
 * When `chat` is selected, a job filter never bypasses chat isolation; when
 * `chat` is `null`, global scope retains honest unscoped records.
 */
export function filterObservationRequestsForActivity(
  requests: readonly ObservationRequest[],
  options: {
    readonly chat?: WorkspaceChatSummary | null;
    readonly jobScope?: ActivityFeedScope | null;
    readonly knownChatJobIds?: ReadonlySet<string>;
    readonly observation?: Pick<ObservationSnapshot, 'sources' | 'jobs'> | null;
    readonly jobHistories?: readonly WorkspaceJobHistory[] | null;
  },
): ObservationRequest[] {
  const { chat = null, jobScope = null, knownChatJobIds, observation, jobHistories } = options;

  const jobFiltered = jobScope
    ? requests.filter(
        (req) => req.source_id === jobScope.source_id && req.job_id === jobScope.job_id,
      )
    : [...requests];

  if (!chat) {
    return jobFiltered;
  }

  const context: ObservationChatMatchContext = {
    knownChatJobIds,
    observation,
    jobHistories,
  };

  return jobFiltered.filter((req) => doesObservationRequestMatchChat(req, chat, context));
}
