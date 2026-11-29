import { expect, test } from '@playwright/test';

import type { StoreCapacityReport } from '../src/store-capacity.tsx';
import {
  expectNoHorizontalOverflow,
  installWorkspaceTauriFixture,
  sidebar,
} from './fixtures/workspace.ts';

const plansDir = `/private/desktop/${'isolated-fixture-'.repeat(7)}plans`;
const approvalsDir = '/private/desktop/authority';
const legacyLimits = { conversion_records: 256, conversion_bytes: 1_048_576 };
const capacityReports: StoreCapacityReport[] = [
  {
    plans: {
      ...legacyLimits, directory: plansDir, format: 'legacy_json',
      logical_bytes: 60_000, record_count: 205, nearing_conversion: true,
    },
    approvals: {
      ...legacyLimits, directory: approvalsDir, format: 'legacy_json',
      logical_bytes: 838_860, record_count: 193, nearing_conversion: false,
    },
  },
  {
    plans: { directory: plansDir, format: 'indexed_sqlite' },
    approvals: {
      ...legacyLimits, directory: approvalsDir, format: 'legacy_json',
      logical_bytes: 838_861, record_count: 193, nearing_conversion: true,
    },
  },
  {
    plans: { directory: plansDir, format: 'empty' },
    approvals: { directory: approvalsDir, format: 'unknown' },
  },
];

for (const width of [1040, 360]) {
  test(`Settings shows per-store legacy capacity before writes at width ${width}`, async ({ page }) => {
    await page.setViewportSize({ width, height: 650 });
    const controller = await installWorkspaceTauriFixture(page, {
      storeCapacityReports: capacityReports,
    });
    await page.goto('/');

    const reads = async () => (await controller.getInvocations()).filter(
      (call) => call.cmd === 'desktop_store_capacity',
    );
    expect(await reads()).toEqual([]);
    if (width <= 760) {
      await page.getByRole('button', { name: 'Open navigation drawer' }).click();
    }
    const navigation = width <= 760 ? page.locator('#tl-navigation-drawer') : sidebar(page);
    await navigation.getByRole('button', { name: 'Settings', exact: true }).click();

    const card = page.getByRole('group', { name: 'Local store capacity' });
    const plan = card.getByRole('group', { name: 'Plan store' });
    const approval = card.getByRole('group', { name: 'Approval store' });
    await expect(plan.getByText(plansDir)).toBeVisible();
    await expect(approval.getByText(approvalsDir)).toBeVisible();
    await expect(card.getByText(/first write beyond either legacy limit automatically converts/)).toBeVisible();
    await expect(plan.getByText(/Plan publication.*205 of 256 plans/)).toBeVisible();
    await expect(plan.getByText('Near conversion')).toBeVisible();
    await expect(approval.getByText('Near conversion')).toHaveCount(0);
    await expectNoHorizontalOverflow(page, 'Store capacity in Settings');
    expect(await card.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(true);

    const recheck = card.getByRole('button', { name: 'Recheck storage' });
    await recheck.focus();
    await page.keyboard.press('Enter');
    await expect(plan.getByText(/Indexed storage detected/)).toBeVisible();
    await expect(plan.getByText('Near conversion')).toHaveCount(0);
    await expect(approval.getByText(/Approval recording.*838,861 of 1,048,576 bytes/)).toBeVisible();
    await expect(approval.getByText('Near conversion')).toBeVisible();
    await expect(recheck).toBeFocused();

    await page.keyboard.press('Enter');
    await expect(plan.getByText(/No ledger yet/)).toBeVisible();
    await expect(approval.getByText(/Capacity could not be verified/)).toBeVisible();
    await expect(card.getByText('Near conversion')).toHaveCount(0);
    expect((await reads()).map((call) => call.args)).toEqual([{}, {}, {}]);
    expect((await controller.getInvocations()).filter(
      (call) => call.cmd === 'desktop_plan_change' || call.cmd === 'desktop_approve_plan',
    )).toEqual([]);
  });
}
