// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// DS Bot writes DSH v4 sessions. Its human and group messages are bot relays,
// so the provider admits them as retrievable rows while the kickoff relay stays
// meta. Fixtures are sanitized real DS Bot output (see tests/fixtures/dsbot).

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { cpSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { createDsbotProvider } from '../packages/core/src/providers/dsbot.ts';
import { createDeepseekProvider } from '../packages/core/src/providers/deepseek.ts';
import { canonicalDshTreeSessionId, dshProjectScope } from '../packages/core/src/providers/deepseek-identity.ts';
import { assertHarnessConformance } from './harness-conformance.mjs';
import { makeTempDir } from './temp-dirs.mjs';

const FIXTURES = fileURLToPath(new URL('./fixtures/dsbot/sessions', import.meta.url));
const CWD = '/dsbot-fixture-workspace';

function drain(gen) {
  const values = [];
  let step = gen.next();
  while (!step.done) { values.push(step.value); step = gen.next(); }
  return values;
}

function discover(provider) {
  return provider.discover({ lastCursor: () => null });
}

function unitFor(provider, nativeId) {
  const unit = discover(provider).find(candidate => candidate.meta.rootRawId === nativeId);
  assert.ok(unit, `unit ${nativeId} is discovered`);
  return unit;
}

function messages(provider, nativeId) {
  return drain(provider.parse(unitFor(provider, nativeId), null))
    .filter(record => record.kind === 'message');
}

test('discover() enumerates the DS Bot layout and watches the configured root', () => {
  const provider = createDsbotProvider({ rootDir: FIXTURES });
  assert.equal(provider.name, 'dsbot');
  assert.equal(provider.descriptor.id, 'dsbot');
  assert.equal(provider.descriptor.name, 'DS Bot');
  assert.deepEqual(provider.watchTargets(provider.descriptor.defaultRoot), [{ kind: 'tree', path: FIXTURES }]);
  assert.equal(createDsbotProvider().descriptor.defaultRoot, join(homedir(), '.ds-bot', 'sessions'));

  const units = discover(provider);
  assert.deepEqual(units.map(unit => unit.meta.rootRawId).sort(),
    ['session-dsbot-group', 'session-dsbot-main', 'session-dsbot-peer']);
  for (const unit of units) {
    assert.equal(unit.project, '-dsbot-fixture-workspace');
    assert.ok(unit.key.endsWith('session.v4.jsonl'), unit.key);
    assert.match(unit.sessionId, /^dsbot:session-dsbot-/);
  }
});

test('identity namespaces DS Bot sessions separately from the DeepSeek Harness', () => {
  const provider = createDsbotProvider({ rootDir: FIXTURES });
  const unit = unitFor(provider, 'session-dsbot-main');
  assert.equal(unit.sessionId,
    canonicalDshTreeSessionId('dsbot', 'session-dsbot-main', dshProjectScope('dsbot-cwd-v1', CWD)));

  const dsh = createDeepseekProvider({ rootDir: FIXTURES });
  const dshUnit = unitFor(dsh, 'session-dsbot-main');
  assert.match(dshUnit.sessionId, /^deepseek:session-dsbot-main:/);
  assert.notEqual(dshUnit.sessionId, unit.sessionId);
});

test('DS Bot relays are retrievable, while the kickoff relay stays meta', () => {
  const provider = createDsbotProvider({ rootDir: FIXTURES });
  const find = (nativeId, text) => {
    const message = messages(provider, nativeId).find(record => record.text === text);
    assert.ok(message, `${text} is projected`);
    return message;
  };

  for (const [nativeId, text] of [
    ['session-dsbot-main', 'Human prompt'],
    ['session-dsbot-group', 'Group message'],
    ['session-dsbot-peer', 'Peer request'],
  ]) {
    const message = find(nativeId, text);
    assert.equal(message.is_meta, 0, `${text} is retrievable`);
    assert.equal(message.harness_kind, null, `${text} is conversation, not harness context`);
  }

  const kickoff = find('session-dsbot-main', '[Bot team setup]');
  assert.equal(kickoff.is_meta, 1);
  assert.equal(kickoff.harness_kind, 'reminder');

  // The DeepSeek Harness keeps every producer other than kind:"user" as context.
  const dsh = createDeepseekProvider({ rootDir: FIXTURES });
  const dshRelay = messages(dsh, 'session-dsbot-group').find(record => record.text === 'Group message');
  assert.ok(dshRelay);
  assert.equal(dshRelay.is_meta, 1);
  assert.equal(dshRelay.harness_kind, 'reminder');
});

test('raw() resolves DS Bot uuids and rejects another provider namespace', () => {
  const provider = createDsbotProvider({ rootDir: FIXTURES });
  const group = unitFor(provider, 'session-dsbot-group');
  const relay = messages(provider, 'session-dsbot-group').find(record => record.text === 'Group message');
  const raw = provider.raw({ source: 'dsbot', messageUuid: relay.uuid, session: { jsonl_path: group.key }, agentId: null });
  assert.equal(raw?.messageText, 'Group message');

  const main = unitFor(provider, 'session-dsbot-main');
  const reply = messages(provider, 'session-dsbot-main')
    .find(record => record.content_type === 'text' && record.text === 'Assistant reply');
  const replyRaw = provider.raw({ source: 'dsbot', messageUuid: reply.uuid, session: { jsonl_path: main.key }, agentId: null });
  assert.equal(replyRaw?.messageText, 'Assistant reply');

  assert.equal(provider.raw({ source: 'dsbot', messageUuid: 'deepseek:bogus', session: null, agentId: null }), null);
});

test('DS Bot and the DeepSeek Harness coexist without id collisions', () => {
  const dsbotRoot = makeTempDir('obelisk-dsbot-coexist-');
  const dshRoot = makeTempDir('obelisk-dsh-coexist-');
  cpSync(FIXTURES, dsbotRoot, { recursive: true });
  cpSync(FIXTURES, dshRoot, { recursive: true });

  const dsbot = createDsbotProvider({ rootDir: dsbotRoot });
  const dsh = createDeepseekProvider({ rootDir: dshRoot });
  const ids = (provider) => {
    const sessions = new Set();
    const uuids = new Set();
    for (const unit of discover(provider)) {
      sessions.add(unit.sessionId);
      for (const record of drain(provider.parse(unit, null))) {
        if (record.kind === 'message') uuids.add(record.uuid);
        if (record.kind === 'session') assert.equal(record.source, provider.name);
      }
    }
    return { sessions, uuids };
  };

  const a = ids(dsbot);
  const b = ids(dsh);
  assert.equal(a.sessions.size, 3);
  assert.equal(b.sessions.size, 3);
  for (const id of a.sessions) assert.match(id, /^dsbot:/);
  for (const id of b.sessions) assert.match(id, /^deepseek:/);
  assert.deepEqual([...a.sessions].filter(id => b.sessions.has(id)), []);
  assert.deepEqual([...a.uuids].filter(uuid => b.uuids.has(uuid)), []);
});

test('a complete DS Bot parse satisfies the harness conformance contract', () => {
  const provider = createDsbotProvider({ rootDir: FIXTURES });
  for (const unit of discover(provider)) {
    assertHarnessConformance(drain(provider.parse(unit, null)));
  }
});
