import { Badge, Button, Card, Flex, Text } from '@radix-ui/themes';
import { invoke } from '@tauri-apps/api/core';
import { useEffect, useState } from 'react';

import { hasTauriRuntime } from './ipc.ts';

type StoreCapacity = { directory: string } & (
  | { format: 'empty' | 'indexed_sqlite' | 'unknown' }
  | {
      format: 'legacy_json';
      logical_bytes: number;
      record_count: number;
      conversion_bytes: number;
      conversion_records: number;
      nearing_conversion: boolean;
    }
);

export interface StoreCapacityReport {
  plans: StoreCapacity;
  approvals: StoreCapacity;
}

type StoreCapacityState = StoreCapacityReport | 'loading' | 'unavailable';

const number = new Intl.NumberFormat('en-US');

function StoreCapacityRow({
  title,
  operation,
  records,
  store,
}: {
  title: string;
  operation: string;
  records: string;
  store: StoreCapacity;
}) {
  const usage = store.format === 'legacy_json'
    ? `${number.format(store.record_count)} of ${number.format(store.conversion_records)} ${records}, ` +
      `${number.format(store.logical_bytes)} of ${number.format(store.conversion_bytes)} bytes.`
    : {
        empty: 'No ledger yet.',
        indexed_sqlite: 'Indexed storage detected.',
        unknown: 'Capacity could not be verified.',
      }[store.format];

  return (
    <div role="group" aria-label={title}>
      <Flex gap="2" align="center" wrap="wrap">
        <Text size="2" weight="medium">{title}</Text>
        {store.format === 'legacy_json' && store.nearing_conversion ? (
          <Badge color="amber">Near conversion</Badge>
        ) : null}
      </Flex>
      <Text as="div" size="1" color="gray" style={{ overflowWrap: 'anywhere' }}>
        <code>{store.directory}</code>
      </Text>
      <Text as="div" size="1" color="gray">
        {operation}. {usage}
      </Text>
    </div>
  );
}

export function StoreCapacityCard({ active }: { active: boolean }) {
  const nativeAvailable = hasTauriRuntime();
  const [state, setState] = useState<StoreCapacityState>('loading');
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    if (!active || !nativeAvailable) return;
    let disposed = false;
    setState('loading');
    void invoke<StoreCapacityReport>('desktop_store_capacity').then(
      (report) => {
        if (!disposed) setState(report);
      },
      () => {
        if (!disposed) setState('unavailable');
      },
    );
    return () => { disposed = true; };
  }, [active, nativeAvailable, revision]);

  if (!nativeAvailable) return null;

  return (
    <Card size="2" className="tl-settings-card" role="group" aria-label="Local store capacity">
      <Flex align="center" justify="between" gap="2" wrap="wrap">
        <Text size="2" weight="medium">Local store capacity</Text>
        <Button
          size="1"
          variant="soft"
          aria-disabled={state === 'loading'}
          onClick={() => {
            if (state !== 'loading') setRevision((current) => current + 1);
          }}
        >
          Recheck storage
        </Button>
      </Flex>
      <Text size="1" color="gray">
        The first write beyond either legacy limit automatically converts that store to indexed SQLite.
      </Text>
      <Flex direction="column" gap="3" aria-live="polite">
        {typeof state === 'string' ? (
          <Text size="1" color="gray">
            {state === 'loading' ? 'Checking store capacity…' : 'Store capacity could not be verified.'}
          </Text>
        ) : (
          <>
            <StoreCapacityRow title="Plan store" operation="Plan publication" records="plans" store={state.plans} />
            <StoreCapacityRow title="Approval store" operation="Approval recording" records="approvals" store={state.approvals} />
          </>
        )}
      </Flex>
    </Card>
  );
}
