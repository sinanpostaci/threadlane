import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { expect, test } from '@playwright/test';

import { parseWorkspaceSnapshot } from '../src/workspace-contract.ts';
import {
  buildDefaultCodexSetupFixture,
  buildDefaultRegistryFixture,
  buildMinimalChatWorkspaceSnapshot,
  installWorkspaceTauriFixture,
  openBacklog,
  selectChat,
  sidebar,
  triggerWorkspaceRefresh,
} from './fixtures/workspace.ts';

const firstRequest = 'Use $threadlane to track a task in this chat: check the project README.';

test('first use follows native desktop controls from an empty profile and chat list', async ({ page }) => {
  const repoRoot = process.env.THREADLANE_ACCEPTANCE_REPO_ROOT ?? resolve(import.meta.dirname, '../../..');
  const guidePath = process.env.THREADLANE_FIRST_USE_DOC ?? resolve(repoRoot, 'docs/FIRST-USE.md');
  const onboarding = readFileSync(guidePath, 'utf8').replace(/\s+/g, ' ');
  for (const label of [
    'Settings', 'Codex integration', 'Recheck', 'Apply setup', 'Open a Codex project chat',
    'Projects → Active', 'Backlog', 'Tools', 'Choose models', 'Refresh model catalog',
    'Add selected models', 'Profiles', 'New profile', 'Profile name', 'Worker defaults',
    'Default model', 'Reasoning effort', 'Create profile', 'Set default', 'Single-Worker ready',
  ]) {
    expect(onboarding).toContain(`**${label}**`);
  }
  expect(onboarding).toContain(firstRequest);

  const pairedWorkspace = buildMinimalChatWorkspaceSnapshot();
  const registered = buildDefaultCodexSetupFixture();
  const guideHash = 'a'.repeat(64);
  const registry = buildDefaultRegistryFixture();
  const setupReply = {
    ...registered,
    bundled_guide: {
      package_version: '0.1.0',
      source_revision: 'c'.repeat(40),
      guide_version: '2026-11-19.v5',
      guide_sha256: guideHash,
      quickstart_sha256: 'b'.repeat(64),
    },
  };
  const model = {
    id: 'first-worker-model',
    tool_id: 'tool-codex',
    label: 'First Worker model',
    model_arg: 'fixture-worker-model',
    efforts: ['medium', 'high'],
    allow_no_effort: false,
  };
  const catalog = {
    tool_id: 'tool-codex',
    availability: 'found' as const,
    version: 'fixture',
    auth_status: 'authenticated' as const,
    message: 'Fixture models found.',
    models: [model],
  };
  const controller = await installWorkspaceTauriFixture(page, {
    workspaceSnapshot: parseWorkspaceSnapshot({
      ...pairedWorkspace,
      observation: { ...pairedWorkspace.observation, jobs: [], requests: [] },
      chats: [],
      native_samples: [],
      job_histories: [],
      chat_work: [],
      messages: { ...pairedWorkspace.messages, items: [] },
    }),
    registrySnapshot: { ...registry, models: [], profiles: [], default_profile_id: null },
    codexSetup: {
      ...registered,
      state: 'not_registered',
      registered: false,
      skill_setup: null,
      message: 'Register the Threadlane MCP server and skill.',
    },
    codexSetupApplyReply: setupReply,
    toolProbeReplies: { 'tool-codex': [catalog, catalog] },
  });

  await page.goto('/');
  await sidebar(page).getByRole('button', { name: 'Settings', exact: true }).click();
  const integration = page.locator('#tl-settings-codex-integration');
  await integration.getByRole('button', { name: 'Recheck', exact: true }).click();
  await integration.getByRole('button', { name: 'Apply setup', exact: true }).click();
  await expect(integration).toContainText('The bundled Threadlane skill is installed.');
  await integration.getByText('Package and guide identity', { exact: true }).click();
  await expect(integration.getByText(guideHash, { exact: true })).toBeVisible();
  await expect(integration).toContainText('An open chat can still be using an earlier package.');

  const expectedRevision = process.env.THREADLANE_EXPECT_SOURCE_REVISION;
  if (expectedRevision) {
    await expect(page.getByLabel('Desktop build', { exact: true }).getByTitle(expectedRevision)).toBeVisible();
    test.info().annotations.push({ type: 'threadlane_source_revision', description: expectedRevision });
  }

  // The actual Codex chat creation is outside the desktop; provide the resulting IPC snapshot.
  await sidebar(page).getByRole('button', { name: 'Projects', exact: true }).click();
  await sidebar(page).getByRole('button', { name: 'Active 0', exact: true }).click();
  const empty = page.getByRole('log', { name: 'Chat activity stream' }).getByRole('status');
  await expect(empty).toContainText('Open a Codex project chat');
  await expect(empty).toContainText(firstRequest);
  await controller.setWorkspaceSnapshot(pairedWorkspace);
  await triggerWorkspaceRefresh(page);
  await selectChat(page, 'Workspace UI Contract');
  await expect(await openBacklog(page)).toBeVisible();
  await page.keyboard.press('Escape');

  await sidebar(page).getByRole('button', { name: 'Tools', exact: true }).click();
  const tools = page.getByRole('region', { name: 'Tools', exact: true });
  await tools.getByRole('button', { name: 'Choose models', exact: true }).first().click();
  const picker = tools.getByRole('region', { name: 'Choose models for Codex CLI' });
  await picker.getByRole('button', { name: 'Refresh model catalog', exact: true }).click();
  await picker.getByRole('checkbox', { name: 'Select First Worker model for import' }).check();
  await picker.getByRole('button', { name: /Add selected models/ }).click();
  await expect.poll(async () => (await controller.getRegistrySnapshot()).models).toHaveLength(1);

  await sidebar(page).getByRole('button', { name: 'Profiles', exact: true }).click();
  await expect(page.getByText('No profiles saved yet')).toBeVisible();
  await page.getByRole('button', { name: 'New profile', exact: true }).click();
  await page.getByLabel('Profile name').fill('First Worker');
  await expect(page.getByText('Worker defaults', { exact: true })).toBeVisible();
  await page.getByRole('combobox', { name: 'Default model' }).click();
  await page.getByRole('option', { name: 'First Worker model' }).click();
  await page.getByRole('combobox', { name: 'Reasoning effort' }).click();
  await page.getByRole('option', { name: 'high', exact: true }).click();
  await page.getByRole('button', { name: 'Create profile', exact: true }).click();
  await page.getByRole('button', { name: 'Set First Worker as default', exact: true }).click();
  const saved = await controller.getRegistrySnapshot();
  expect(saved.default_profile_id).toBe(saved.profiles[0]?.id);
  expect(saved.profiles[0]?.assignments).toEqual([
    { role: 'coder', difficulty: null, choice: { model_id: saved.models[0]?.id, effort: 'high' } },
  ]);
  await expect(page.getByRole('region', { name: 'Profile readiness' })).toContainText('Single-Worker ready');
});
