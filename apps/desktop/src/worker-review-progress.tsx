import { invoke } from '@tauri-apps/api/core';
import { useEffect, useState } from 'react';
import type { WorkspaceChatIdentity } from './app-contract.ts';
import type { ChatWorkExecutionSummaryView } from './message-scroll.ts';

type Milestones = {
  terminal_ack_at_ms?: number | null;
  ack_verified_at_ms: number | null;
  evidence_ready_at_ms: number | null;
  reported_test_finished_at_ms?: number | null;
  decision_requested_at_ms: number | null;
};

function clockTime(value: number | null | undefined, previous?: number | null) {
  if (!Number.isSafeInteger(value) || !value || value <= 0) return 'Not recorded';
  const date = new Date(value);
  if (!Number.isFinite(date.valueOf())) return 'Not recorded';
  const elapsed = typeof previous === 'number' && previous > 0 && Number.isSafeInteger(previous) && value >= previous
    ? ` (+${((value - previous) / 1000).toLocaleString(undefined, { maximumFractionDigits: 3 })} s)` : '';
  return <><time dateTime={date.toISOString()}>{date.toLocaleTimeString()}</time>{elapsed}</>;
}

export function WorkerReviewProgress({ chat, execution, scope, snapshotAt }: {
  chat: WorkspaceChatIdentity;
  execution: ChatWorkExecutionSummaryView;
  scope: { approvalId: string; taskId: string };
  snapshotAt: number | null;
}) {
  const [open, setOpen] = useState(false);
  const [timing, setTiming] = useState<Milestones | null>(null);
  const { source_id, binding_id, thread_uuid, canonical_project_scope } = chat;
  const { executionRef, itemId, statusKey } = execution;
  const { approvalId, taskId } = scope;
  const refresh = statusKey === 'checking' ? snapshotAt : null;
  useEffect(() => {
    if (!open) return;
    let current = true;
    invoke<Milestones | null>('desktop_review_timing', {
      sourceId: source_id,
      key: {
        binding_id, thread_id: thread_uuid, project_root: canonical_project_scope,
        item_id: itemId, execution_ref: executionRef, approval_id: approvalId, task_id: taskId,
      },
    }).then(result => { if (current) setTiming(result); })
      .catch(() => { if (current) setTiming(null); });
    return () => { current = false; };
  }, [open, refresh, source_id, binding_id, thread_uuid, canonical_project_scope,
    itemId, executionRef, approvalId, taskId]);

  const ackTime = timing?.terminal_ack_at_ms ?? timing?.ack_verified_at_ms;
  return (
    <details className="tl-cw-review-progress" onToggle={event => setOpen(event.currentTarget.open)}>
      <summary>{statusKey === 'checking' ? 'Coworker · Check delivery' : 'Review timings'}</summary>
      {open && <dl>
        <dt>Worker finished</dt><dd>{clockTime(execution.finishedAtMs)}</dd>
        <dt>{timing?.terminal_ack_at_ms ? 'Terminal ACK recorded' : 'Terminal ACK verified'}</dt><dd>{clockTime(ackTime, execution.finishedAtMs)}</dd>
        <dt>Delivery evidence ready</dt><dd>{clockTime(timing?.evidence_ready_at_ms, ackTime)}</dd>
        <dt>Test finished (Coworker report)</dt><dd>{clockTime(timing?.reported_test_finished_at_ms, ackTime)}</dd>
        <dt>Acceptance requested</dt><dd>{clockTime(timing?.decision_requested_at_ms, timing?.reported_test_finished_at_ms)}</dd>
        <dt>Done recorded</dt><dd>{clockTime(execution.completedAtMs, timing?.decision_requested_at_ms)}</dd>
      </dl>}
    </details>
  );
}
