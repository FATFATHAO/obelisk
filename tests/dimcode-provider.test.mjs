// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// DimAgent stores are built from the real format-53 schema
// (fixtures/dimcode/schema.sql) with one sanitised real session
// (fixtures/dimcode/real-store-rows.json). The shapes that session does not
// contain — a withdrawn input, an image-only submission, a notification, a
// member session, a non-main line, a compaction — are added as explicitly
// synthetic rows and named in the test that reads them.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

import { getTextLimit } from '../packages/core/src/parsing.ts';
import { persist } from '../packages/core/src/persist.ts';
import {
  createDimcodeProvider,
  defaultDimcodeRoots,
  dimcodeSessionId,
} from '../packages/core/src/providers/dimcode.ts';
import { assembleSessionDetail } from '../packages/core/src/session-detail.ts';
import { assembleUsf, publishedUsf, validateUsf } from '../packages/core/src/usf.ts';
import { assertHarnessConformance } from './harness-conformance.mjs';
import { makeTempDir } from './temp-dirs.mjs';

const SCHEMA = readFileSync(new URL('./fixtures/dimcode/schema.sql', import.meta.url), 'utf8');
const ROWS = JSON.parse(readFileSync(new URL('./fixtures/dimcode/real-store-rows.json', import.meta.url), 'utf8'));
const INDEX_SCHEMA = readFileSync(new URL('../packages/core/src/schema.sql', import.meta.url), 'utf8');
const RAW_SESSION = ROWS.agent_sessions[0].session_id;
const T0 = ROWS.agent_sessions[0].created_at_ms;
const STORE_TABLES = [
  'agent_store_format',
  'agent_sessions',
  'session_catalog',
  'session_metadata',
  'timeline_branches',
  'timeline_events',
  'timeline_output_ids',
];

const openStore = path => new DatabaseSync(path, { readOnly: true });
const iso = ms => new Date(ms).toISOString();

/** The latest event timestamp the fixture holds, which bounds `ended_at`. */
const FIXTURE_ENDED_AT = Math.max(...ROWS.timeline_events.flatMap((row) => {
  const body = JSON.parse(row.body);
  if (body.encoding === 'output') return body.records.map(record => record.event.create_at);
  return [body.record.event.create_at];
}));

function insertRows(db, table, rows) {
  for (const row of rows) {
    const keys = Object.keys(row);
    db.prepare(`INSERT INTO ${table} (${keys.join(', ')}) VALUES (${keys.map(() => '?').join(', ')})`).run(...keys.map(key => row[key]));
  }
}

function buildDatabase(path, schema = SCHEMA) {
  const db = new DatabaseSync(path);
  db.exec('PRAGMA journal_mode = WAL');
  db.exec(schema);
  return db;
}

function seedRoot(root, schema = SCHEMA) {
  const rust = join(root, 'rust');
  mkdirSync(rust, { recursive: true });
  const dbPath = join(rust, 'dimcode.sqlite');
  const db = buildDatabase(dbPath, schema);
  for (const table of STORE_TABLES) {
    if (db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(table)) {
      insertRows(db, table, ROWS[table]);
    }
  }
  return { root, dbPath, db };
}

function seedStore({ schema = SCHEMA } = {}) {
  const home = makeTempDir('obelisk-dimcode-');
  return { home, ...seedRoot(home, schema) };
}

function collect(provider, ctx = {}) {
  const issues = [];
  const skipped = [];
  const retained = [];
  const units = provider.discover({
    lastCursor: () => null,
    indexedSessions: () => [],
    reportIncompleteInventory: issue => issues.push(issue),
    reportSkippedArtifact: issue => skipped.push(issue),
    retainSession: id => retained.push(id),
    ...ctx,
  });
  return { units, issues, skipped, retained };
}

function parseAll(provider, unit, cursor = null) {
  const records = [];
  const iterator = provider.parse(unit, cursor);
  let step = iterator.next();
  while (!step.done) {
    records.push(step.value);
    step = iterator.next();
  }
  return { records, cursor: step.value };
}

/** Add one synthetic session header and its `main` head. */
function addSession(db, id, { cwd = '/fixture/other', title = 'fixture title', lead = null, createdAt = T0 + 1_000_000, preview = null } = {}) {
  insertRows(db, 'agent_sessions', [{
    session_id: id,
    config: JSON.stringify({ cwd, model: { modelId: 'fixture/model' } }),
    created_at_ms: createdAt,
    leader_session_id: lead,
    origin: lead === null ? 'client' : 'internal',
  }]);
  insertRows(db, 'session_catalog', [{ session_id: id, updated_at_ms: createdAt, preview, cwd }]);
  if (title !== null) {
    insertRows(db, 'session_metadata', [{ session_id: id, revision: 1, title, title_source: 'auto' }]);
  }
  insertRows(db, 'timeline_branches', [{ session_id: id, branch_id: 'main', info: '{"id":"main"}', sequence: 0 }]);
}

function setHead(db, id, sequence, updatedAt) {
  db.prepare('UPDATE timeline_branches SET sequence = ? WHERE session_id = ? AND branch_id = ?').run(sequence, id, 'main');
  if (updatedAt !== undefined) db.prepare('UPDATE session_catalog SET updated_at_ms = ? WHERE session_id = ?').run(updatedAt, id);
}

function putEvent(db, id, sequence, at, type, name, data, { branch = 'main' } = {}) {
  const eventId = randomUUID();
  const body = JSON.stringify({
    encoding: 'event',
    record: { event: { id: eventId, sequence, create_at: at, type, name, data }, refs: null, trace: null, batch_end: sequence },
  });
  db.prepare('INSERT INTO timeline_events (session_id, branch_id, sequence, last_sequence, kind, body, event_id, context_render, context_state) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0)')
    .run(id, branch, sequence, sequence, `${type}/${name}`, body, eventId);
  return eventId;
}

/** One streamed-output row holding `deltas`, each delta its own event sequence. */
function putOutput(db, id, sequence, at, name, requestId, deltas) {
  const records = deltas.map((delta, index) => ({
    event: {
      id: randomUUID(),
      sequence: sequence + index,
      create_at: at + index,
      type: 'step',
      name,
      data: { delta },
    },
    refs: null,
    trace: null,
    batch_end: sequence + index,
  }));
  const body = JSON.stringify({ encoding: 'output', turn_id: 'turn-1', request_id: requestId, started_at: at, records });
  db.prepare('INSERT INTO timeline_events (session_id, branch_id, sequence, last_sequence, kind, body, event_id, context_render, context_state) VALUES (?, ?, ?, ?, ?, ?, NULL, 0, 0)')
    .run(id, 'main', sequence, sequence + deltas.length - 1, `step/${name}`, body);
  return records.map(record => record.event.id);
}

function putUsage(db, id, sequence, at, requestId, usage) {
  putEvent(db, id, sequence, at, 'model', 'usage', { turn_id: 'turn-1', request_id: requestId, usage });
}

function putCall(db, id, sequence, at, requestId, calls) {
  putEvent(db, id, sequence, at, 'step', 'tool-call', { turn_id: 'turn-1', request_id: requestId, calls });
}

function putResult(db, id, sequence, at, requestId, results) {
  putEvent(db, id, sequence, at, 'step', 'tool-result', { turn_id: 'turn-1', request_id: requestId, results });
}

function sessionProvider(root) {
  return createDimcodeProvider({ rootDir: root, openDatabase: openStore });
}

function sessionIdOf(dbPath) {
  return dimcodeSessionId(dbPath, RAW_SESSION);
}

// ---- default root ---------------------------------------------------------

test('the automatic root set follows DimAgent\'s channel homes on every platform', () => {
  const none = () => false;
  assert.deepEqual(defaultDimcodeRoots({ homeDir: '/home/me', platform: 'linux', env: {}, exists: none }), [
    join('/home/me', '.dimcode'),
    join('/home/me', '.dimcode-alpha'),
    join('/home/me', '.dimcode-nightly'),
  ]);
  assert.deepEqual(defaultDimcodeRoots({ homeDir: '/Users/me', platform: 'darwin', env: {}, exists: none }), [
    join('/Users/me', '.dimcode'),
    join('/Users/me', '.dimcode-alpha'),
    join('/Users/me', '.dimcode-nightly'),
  ]);
  assert.deepEqual(defaultDimcodeRoots({ homeDir: 'C:\\Users\\me', platform: 'win32', env: {}, exists: none }), [
    'C:\\Users\\me\\.dimcode',
    'C:\\Users\\me\\.dimcode-alpha',
    'C:\\Users\\me\\.dimcode-nightly',
  ]);
  // Only the channel homes this machine has are used, in channel order.
  assert.deepEqual(defaultDimcodeRoots({
    homeDir: '/home/me', platform: 'linux', env: {},
    exists: path => path.endsWith('.dimcode-alpha'),
  }), [join('/home/me', '.dimcode-alpha')]);
  assert.deepEqual(defaultDimcodeRoots({
    homeDir: '/home/me', platform: 'linux', env: {},
    exists: path => path.endsWith('.dimcode') || path.endsWith('.dimcode-nightly'),
  }), [join('/home/me', '.dimcode'), join('/home/me', '.dimcode-nightly')]);
  // `DIMCODE_HOME` names one home and replaces the channel set.
  assert.deepEqual(defaultDimcodeRoots({ homeDir: '/home/me', platform: 'linux', env: { DIMCODE_HOME: '/data/dim' } }), ['/data/dim']);
  // A relative override is not a product home: the channel set wins.
  assert.deepEqual(defaultDimcodeRoots({ homeDir: '/home/me', platform: 'linux', env: { DIMCODE_HOME: 'relative' }, exists: none }), [
    join('/home/me', '.dimcode'),
    join('/home/me', '.dimcode-alpha'),
    join('/home/me', '.dimcode-nightly'),
  ]);
});

// ---- discovery ------------------------------------------------------------

test('the automatic root set indexes an alpha-only install and every installed channel home', () => {
  const home = makeTempDir('obelisk-dimcode-channels-');
  const alphaRoot = join(home, '.dimcode-alpha');
  const alpha = seedRoot(alphaRoot);
  alpha.db.close();
  const alphaStore = join(alphaRoot, 'rust', 'dimcode.sqlite');

  const originalHome = process.env.DIMCODE_HOME;
  delete process.env.DIMCODE_HOME;
  try {
    const provider = createDimcodeProvider({ homeDir: home, openDatabase: openStore });
    const { units, issues } = collect(provider);
    assert.deepEqual(issues, [], 'the missing channel homes are quiet, not incomplete');
    assert.equal(units.length, 1);
    assert.equal(units[0].key, `${alphaStore}#dimcode:${RAW_SESSION}`);
    assert.equal(units[0].sessionId, dimcodeSessionId(alphaStore, RAW_SESSION));
    assert.equal(provider.descriptor.defaultRoot, alphaRoot, 'the installed channel is the one named');
    assert.deepEqual(provider.watchTargets(provider.descriptor.defaultRoot), [
      { kind: 'file', path: alphaStore },
      { kind: 'file', path: `${alphaStore}-wal` },
    ]);

    // A second channel home appears: both are read and watched.
    const releaseRoot = join(home, '.dimcode');
    mkdirSync(releaseRoot, { recursive: true });
    const both = createDimcodeProvider({ homeDir: home, openDatabase: openStore });
    assert.equal(both.descriptor.defaultRoot, releaseRoot, 'channel order names release first');
    assert.deepEqual(both.watchTargets(both.descriptor.defaultRoot), [releaseRoot, alphaRoot].flatMap(root => {
      const store = join(root, 'rust', 'dimcode.sqlite');
      return [{ kind: 'file', path: store }, { kind: 'file', path: `${store}-wal` }];
    }), 'every installed channel home is watched');
    assert.equal(collect(both).units.length, 1, 'the empty release home adds no session');

    // An explicit root reads exactly that home.
    const explicit = createDimcodeProvider({ rootDir: releaseRoot, homeDir: home, openDatabase: openStore });
    assert.deepEqual(collect(explicit).units, []);
    const releaseStore = join(releaseRoot, 'rust', 'dimcode.sqlite');
    assert.deepEqual(explicit.watchTargets(explicit.descriptor.defaultRoot), [
      { kind: 'file', path: releaseStore },
      { kind: 'file', path: `${releaseStore}-wal` },
    ]);

    // A caller-supplied set narrows the automatic one without naming a single root.
    const narrowed = createDimcodeProvider({ sourceRoots: [alphaRoot], homeDir: home, openDatabase: openStore });
    assert.equal(collect(narrowed).units.length, 1);
    assert.deepEqual(narrowed.watchTargets(narrowed.descriptor.defaultRoot), [
      { kind: 'file', path: alphaStore },
      { kind: 'file', path: `${alphaStore}-wal` },
    ]);
  } finally {
    if (originalHome === undefined) delete process.env.DIMCODE_HOME;
    else process.env.DIMCODE_HOME = originalHome;
  }
});

test('discover() enumerates the store and watches the database and its WAL', () => {
  const { root, dbPath, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    assert.deepEqual(provider.watchTargets(root), [
      { kind: 'file', path: dbPath },
      { kind: 'file', path: `${dbPath}-wal` },
    ]);
    const { units, issues } = collect(provider);
    assert.deepEqual(issues, []);
    assert.equal(units.length, 1);
    const unit = units[0];
    assert.equal(unit.key, `${dbPath}#dimcode:${RAW_SESSION}`);
    assert.equal(unit.sessionId, sessionIdOf(dbPath));
    assert.equal(unit.project, '-fixture-workspace');
    assert.deepEqual(unit.retractSessionIds, [unit.sessionId]);
    assert.equal(unit.meta.dbPath, dbPath);
    assert.match(unit.meta.watermark, /^\d+:\d+:dimcode-v1:[0-9a-f]{24}$/);
    // The numeric prefix is the catalog activity time, so the app's hot-file
    // hint never stats the virtual `dbPath#id` key.
    assert.equal(Number(unit.meta.watermark.split(':')[0]), ROWS.session_catalog[0].updated_at_ms);
    assert.deepEqual(provider.watchHints(unit.key), [dbPath, `${dbPath}-wal`]);
    assert.deepEqual(provider.watchHints(`${dbPath}#dimcode:someone-else`), [dbPath, `${dbPath}-wal`]);
    assert.deepEqual(provider.watchHints('/other/store#dimcode:session'), []);
    assert.deepEqual(provider.watchHints('hermes-unit:session'), []);
  } finally {
    db.close();
  }
});

test('an unchanged store schedules nothing; an append, or the tail rewrite of an open batch, does', () => {
  const { root, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const lastCursor = collect(provider).units.length === 1
      ? key => (key === unit.key ? unit.meta.watermark : null)
      : () => null;
    assert.deepEqual(collect(provider, { lastCursor }).units, [], 'an unchanged session is not scheduled');
    assert.deepEqual(collect(provider, { lastCursor: () => 'not-a-dimcode-cursor' }).units.length, 1,
      'an unknown cursor replays the session');

    // An idle store with a changed cursor is not deletion evidence: the census
    // is intact, so nothing is tombstoned either.
    const { units: idle } = collect(provider, { lastCursor: () => '0:0:dimcode-v1:bogus' });
    assert.equal(idle.length, 1);
    assert.equal(idle[0].meta.tombstone, undefined);

    // An ordinary append advances the branch head in the same commit.
    putOutput(db, RAW_SESSION, 166, T0 + 200_000, 'text', 'request-new', ['appended']);
    setHead(db, RAW_SESSION, 166, T0 + 200_000);
    assert.equal(collect(provider).units.length, 1);

    // A streamed-output continuation rewrites the tail event's body and
    // `last_sequence` without adding a sequence; the head moves with it.
    putOutput(db, RAW_SESSION, 167, T0 + 201_000, 'text', 'request-tail', ['one']);
    setHead(db, RAW_SESSION, 167, T0 + 201_000);
    const [rewritten] = collect(provider).units;
    const before = rewritten.meta.watermark;
    db.prepare('UPDATE timeline_events SET last_sequence = ? WHERE session_id = ? AND branch_id = ? AND sequence = ?').run(168, RAW_SESSION, 'main', 167);
    setHead(db, RAW_SESSION, 168, T0 + 202_000);
    const [after] = collect(provider).units;
    assert.notEqual(after.meta.watermark, before, 'the watermark follows the branch head');
  } finally {
    db.close();
  }
});

test('deleting a session tombstones it from a complete census; an absent or incomplete census tombstones nothing', () => {
  const seed = seedStore();
  const provider = sessionProvider(seed.root);
  const [unit] = collect(provider).units;
  const indexedSessions = () => [{ sessionId: unit.sessionId, jsonlPath: unit.key }];

  // The session row is gone but the census is complete: retract it.
  seed.db.exec('PRAGMA foreign_keys = OFF');
  seed.db.prepare('DELETE FROM agent_sessions WHERE session_id = ?').run(RAW_SESSION);
  seed.db.close();
  const { units } = collect(provider, { indexedSessions });
  assert.equal(units.length, 1);
  assert.equal(units[0].meta.tombstone, true);
  assert.deepEqual(units[0].retractSessionIds, [unit.sessionId]);
  // A tombstone must carry a non-null cursor or the delete replays forever.
  const parsed = parseAll(provider, units[0], null);
  assert.deepEqual(parsed.records, []);
  assert.equal(typeof parsed.cursor, 'string');
  assert.ok(parsed.cursor.includes('dimcode-v1'));

  // The store file is gone: no inventory, so the previous snapshot is kept.
  rmSync(seed.dbPath, { force: true });
  rmSync(`${seed.dbPath}-wal`, { force: true });
  const missing = collect(provider, { indexedSessions });
  assert.deepEqual(missing.units, []);
  assert.equal(missing.issues.length, 1, 'a previously indexed store that disappeared is an inventory issue');
});

test('a missing reader, an unreadable store, or a dropped column is incomplete inventory, never a tombstone', () => {
  const { root, db } = seedStore();
  const provider = sessionProvider(root);
  const [unit] = collect(provider).units;
  const indexedSessions = () => [{ sessionId: unit.sessionId, jsonlPath: unit.key }];
  db.close();

  const noReader = collect(createDimcodeProvider({ rootDir: root }), { indexedSessions });
  assert.deepEqual(noReader.units, []);
  assert.equal(noReader.issues.length, 1);
  assert.match(noReader.issues[0].error, /opener/);

  const noTable = seedStore();
  noTable.db.exec('DROP TABLE session_metadata');
  noTable.db.close();
  const broken = collect(sessionProvider(noTable.root), { indexedSessions });
  assert.deepEqual(broken.units, []);
  assert.equal(broken.issues.length, 1);
  assert.match(broken.issues[0].error, /session_metadata/);

  const denied = seedStore();
  denied.db.close();
  chmodSync(denied.root, 0o000);
  try {
    const result = collect(sessionProvider(denied.root));
    assert.deepEqual(result.units, []);
    assert.equal(result.issues.length, 1);
  } finally {
    chmodSync(denied.root, 0o755);
  }
});

test('a newer store version with the projected shape is read; the shape, not the number, decides', () => {
  const { root, db, dbPath } = seedStore();
  try {
    db.exec('DROP TABLE agent_store_format');
    db.exec('CREATE TABLE agent_store_format (version INTEGER NOT NULL PRIMARY KEY)');
    db.prepare('INSERT INTO agent_store_format (version) VALUES (?)').run(54);
    const provider = sessionProvider(root);
    const { units, issues } = collect(provider);
    assert.deepEqual(issues, []);
    assert.equal(units.length, 1);
    const { records } = parseAll(provider, units[0]);
    assert.ok(records.some(record => record.kind === 'session' && record.id === sessionIdOf(dbPath)));
  } finally {
    db.close();
  }
});

// ---- projection -----------------------------------------------------------

test('parse() projects one session from the event log: human, injected, thinking, tools, usage', () => {
  const { root, dbPath, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const { records, cursor } = parseAll(provider, unit);
    assert.match(cursor, /^1795777083796:165:dimcode-v1:/);

    const session = records.find(record => record.kind === 'session');
    assert.equal(session.id, sessionIdOf(dbPath));
    assert.equal(session.title, 'fixture title');
    assert.equal(session.project, '-fixture-workspace');
    assert.equal(session.started_at, iso(ROWS.agent_sessions[0].created_at_ms));
    assert.equal(session.ended_at, iso(FIXTURE_ENDED_AT));
    assert.equal(session.git_branch, null);
    assert.equal(session.version, null);
    assert.equal(session.countMode, 'total');
    assert.equal(session.source, 'dimcode');
    assert.equal(session.jsonl_path, unit.key);
    assert.equal(session.started_by, undefined);

    const messages = records.filter(record => record.kind === 'message');
    assert.equal(messages.length, 27);
    const human = messages.filter(message => message.is_meta === 0 && message.role === 'user');
    assert.equal(human.length, 1);
    assert.match(human[0].text, /^fixture-\d+$/);
    assert.equal(human[0].content_type, 'text');
    assert.equal(human[0].harness_kind, null);
    assert.equal(human[0].cwd, '/fixture/workspace');

    // Every runtime injection is a named harness message kept out of retrieval.
    const injected = messages.filter(message => message.is_meta === 1);
    assert.equal(injected.length, 9);
    for (const message of injected) {
      assert.equal(message.harness_kind, 'reminder');
      assert.equal(message.role, 'user');
      assert.ok(message.text.startsWith('<dim-'));
    }

    const thinking = messages.filter(message => message.content_type === 'thinking');
    assert.equal(thinking.length, 7);
    for (const message of thinking) {
      assert.equal(message.role, 'assistant');
      assert.ok(message.uuid.endsWith(':thinking'));
      assert.equal(message.parent_uuid, message.uuid.slice(0, -':thinking'.length));
      assert.equal(message.model, 'fixture/model');
    }

    const assistants = messages.filter(message => message.role === 'assistant' && message.content_type !== 'thinking');
    assert.equal(assistants.length, 10);
    assert.equal(assistants.filter(message => message.content_type === 'text').length, 3);
    assert.equal(assistants.filter(message => message.content_type === 'tool_use').length, 7);
    // promptTokens already includes cacheReadTokens in DimAgent's accounting.
    const first = assistants.find(message => message.uuid.endsWith(':message:af752b51-9011-48bb-bbb5-bda45d22f1fd'));
    assert.equal(first.input_tokens, 14418);
    assert.equal(first.output_tokens, 96);

    const calls = records.filter(record => record.kind === 'tool_call');
    const results = records.filter(record => record.kind === 'tool_result');
    assert.equal(calls.length, 9);
    assert.equal(results.length, 9);
    for (const call of calls) {
      assert.ok(messages.some(message => message.uuid === call.message_uuid), 'a call hangs off a projected message');
      assert.ok(results.some(result => result.tool_use_id === call.id), 'every call is answered once');
    }
    assert.deepEqual([...new Set(calls.map(call => call.name))].sort(), ['exec', 'read']);
    assert.ok(calls.filter(call => call.name === 'read').every(call => call.file_path === '/fixture/workspace/file.txt'),
      'file tools carry the path their input names');
    assert.ok(calls.filter(call => call.name === 'exec').every(call => call.file_path === null));
    assert.equal(session.message_count, messages.filter(message => message.visibility === 'visible').length);
  } finally {
    db.close();
  }
});

test('streamed deltas assemble in record order inside one output row', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-deltas';
    addSession(db, id, { cwd: '/fixture/deltas' });
    putOutput(db, id, 1, T0, 'text', 'request-deltas', ['one', 'two', 'three']);
    setHead(db, id, 3, T0 + 3);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const assistant = parseAll(provider, unit).records.find(record => record.kind === 'message' && record.role === 'assistant');
    assert.equal(assistant.text, 'onetwothree');
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a store without timeline_output_ids still projects its deltas in sequence order', () => {
  // The ordering table is optional: an older format lays streamed output out
  // in physical sequence, and the projection must not depend on the join.
  const { root, db } = seedStore({ schema: SCHEMA.replace(/CREATE TABLE timeline_output_ids[\s\S]*?;\n/, '') });
  try {
    db.close();
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const records = parseAll(provider, unit).records;
    const assistantText = records.filter(record => record.kind === 'message' && record.content_type === 'text').map(record => record.text);
    assert.ok(assistantText.length > 0);
    assert.ok(assistantText.every(text => text.length > 0));
    assert.equal(records.filter(record => record.kind === 'message' && record.content_type === 'thinking').length, 7);
  } finally {
    // nothing to close: the store was closed above
  }
});

test('the canonical transcript assembles identically before and after a SQLite round-trip (ADR-0007)', () => {
  const { root, db } = seedStore();
  const indexHome = makeTempDir('obelisk-dimcode-index-');
  const index = buildDatabase(join(indexHome, 'index.sqlite'), INDEX_SCHEMA);
  try {
    db.close();
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const direct = assembleSessionDetail([...parseAll(provider, unit).records]);
    persist(index, unit, provider.parse(unit, null));
    const persisted = assembleSessionDetail({
      session: index.prepare('SELECT * FROM sessions WHERE id = ?').get(unit.sessionId),
      messages: index.prepare('SELECT * FROM messages WHERE session_id = ? ORDER BY timestamp, uuid').all(unit.sessionId),
      toolCalls: index.prepare('SELECT * FROM tool_calls WHERE session_id = ? ORDER BY rowid').all(unit.sessionId),
      toolResults: index.prepare('SELECT * FROM tool_results WHERE session_id = ?').all(unit.sessionId),
      summaries: index.prepare('SELECT * FROM summaries WHERE session_id = ?').all(unit.sessionId),
    });
    assert.deepEqual(persisted, direct);
    assert.equal(direct.session.id, unit.sessionId);
    assert.ok(direct.messages.some(message => message._thinking), 'reasoning folds into its response');
    assert.ok(direct.messages.some(message => (message.tool_calls ?? []).some(call => call.result !== null)));
    assert.ok(direct.messages.every(message => message.type === 'user' || message.type === 'assistant'));
  } finally {
    index.close();
  }
});

test('harness conformance and USF assembly hold for a real session', () => {
  const { root, db } = seedStore();
  try {
    db.close();
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const { records } = parseAll(provider, unit);
    assertHarnessConformance(records);
    const usf = assembleUsf(records);
    assert.equal(usf.sessions.length, 1);
    const session = usf.sessions[0].session;
    assert.equal(session.harness.name, 'dimcode');
    assert.equal(session.started_by, undefined);
    assert.deepEqual(validateUsf(session), []);
    assert.deepEqual(validateUsf(publishedUsf(session), { profile: 'published' }), []);
    assert.ok(session.turns[0].steps.some(step => step.by === 'human'));
    assert.ok(session.turns[0].steps.some(step => step.by === 'harness' && step.kind === 'reminder'));
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a request with no text keeps its usage, and a failed tool result keeps its error bit', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-usage';
    addSession(db, id, { cwd: '/fixture/usage' });
    putUsage(db, id, 1, T0, 'request-only-usage', {
      promptTokens: 120.4, completionTokens: 7.6, totalTokens: 128, cacheReadTokens: 40, reasoningTokens: 0,
    });
    putCall(db, id, 2, T0 + 1, 'request-call', [{ id: 'call-1', name: 'exec', input: { command: 'false' } }]);
    putResult(db, id, 3, T0 + 2, 'request-call', [{ call_id: 'call-1', result: { content: 'exited 1', isError: true } }]);
    setHead(db, id, 3, T0 + 2);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, unit).records;
    const usageOnly = records.find(record => record.kind === 'message' && record.content_type === 'unknown');
    assert.equal(usageOnly.text, null, 'a model call with no text is still a row');
    assert.equal(usageOnly.input_tokens, 120);
    assert.equal(usageOnly.output_tokens, 8);
    assert.equal(usageOnly.model, 'fixture/model', 'the session model is the fallback when no model/call is recorded');
    const result = records.find(record => record.kind === 'tool_result');
    assert.equal(result.is_error, 1);
    assert.equal(result.content, 'exited 1');
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a later tool result replaces an earlier progress result for the same call', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-result-replace';
    addSession(db, id, { cwd: '/fixture/results' });
    putCall(db, id, 1, T0, 'request-results', [{ id: 'call-9', name: 'exec', input: { command: 'sleep 1' } }]);
    putResult(db, id, 2, T0 + 1, 'request-results', [{ call_id: 'call-9', result: { content: 'Command still running after 30000ms.', structuredContent: { status: 'running' } } }]);
    putResult(db, id, 3, T0 + 2, 'request-results', [{ call_id: 'call-9', result: { content: 'done', structuredContent: { status: 'completed' } } }]);
    setHead(db, id, 3, T0 + 2);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, unit).records;
    const results = records.filter(record => record.kind === 'tool_result');
    assert.equal(results.length, 1);
    assert.equal(results[0].content, 'done');
    assert.equal(results[0].is_error, 0);
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a notification block is harness content; an image-only submission keeps a row with no text', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-shapes';
    addSession(db, id, { cwd: '/fixture/shapes' });
    putEvent(db, id, 1, T0, 'input', 'message', {
      blocks: [{ type: 'raw', text: '<dim-notification source="exec" task="exec-1">\nBackground command finished.\n</dim-notification>' }],
      mode: 'append',
    });
    putEvent(db, id, 2, T0 + 1, 'input', 'message', { submission_id: 'submission-image', user: { content: [{ type: 'image', source: { type: 'file', path: 'image' } }] }, mode: 'queue' });
    setHead(db, id, 2, T0 + 1);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, unit).records;
    const [notification, image] = records.filter(record => record.kind === 'message');
    assert.equal(notification.harness_kind, 'notification');
    assert.equal(notification.is_meta, 1);
    assert.equal(image.text, null);
    assert.equal(image.content_type, 'unknown');
    assert.equal(image.is_meta, 0);
    assert.equal(records.filter(record => record.kind === 'message').length, 2, 'neither row is dropped');
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a withdrawn submission is inactive, a deleted one is hidden, and both keep their evidence', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-withdraw';
    addSession(db, id, { cwd: '/fixture/withdraw' });
    const withdrawn = putEvent(db, id, 1, T0, 'input', 'message', { user: { content: [{ type: 'text', text: 'withdraw me' }] }, mode: 'queue' });
    const deleted = putEvent(db, id, 2, T0 + 1, 'input', 'message', { user: { content: [{ type: 'text', text: 'delete me' }] }, mode: 'queue' });
    const kept = putEvent(db, id, 3, T0 + 2, 'input', 'message', { user: { content: [{ type: 'text', text: 'keep me' }] }, mode: 'queue' });
    putEvent(db, id, 4, T0 + 3, 'input', 'withdraw', { input_id: withdrawn });
    putEvent(db, id, 5, T0 + 4, 'input', 'deleted', { input_id: deleted });
    setHead(db, id, 5, T0 + 4);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, unit).records;
    const byText = new Map(records.filter(record => record.kind === 'message').map(record => [record.text, record]));
    assert.equal(byText.get('withdraw me').visibility, 'inactive');
    assert.equal(byText.get('delete me').visibility, 'hidden');
    assert.equal(byText.get('keep me').visibility, 'visible');
    void kept;
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a member session is a session an agent started, not a human submission', () => {
  const { root, db } = seedStore();
  try {
    const leader = 'synthetic-leader';
    const member = 'synthetic-member';
    addSession(db, leader, { cwd: '/fixture/team' });
    addSession(db, member, { cwd: '/fixture/team', lead: leader });
    putEvent(db, member, 1, T0, 'input', 'message', { user: { content: [{ type: 'text', text: 'search the docs' }] }, mode: 'queue' });
    putOutput(db, member, 2, T0 + 1, 'text', 'request-member', ['done']);
    setHead(db, member, 3, T0 + 2);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${member}`));
    const { records } = parseAll(provider, unit);
    const session = records.find(record => record.kind === 'session');
    assert.equal(session.started_by, 'agent');
    const human = records.find(record => record.kind === 'message' && record.role === 'user');
    assert.equal(human.harness_kind, null, 'the task is still the agent harness speaking through a user row');
    assert.equal(human.is_meta, 0);

    // The assembler derives the task structurally from `started_by`; the
    // published form must validate with no human step.
    assertHarnessConformance(records);
    const usf = assembleUsf(records).sessions[0].session;
    assert.equal(usf.started_by, 'agent');
    assert.deepEqual(validateUsf(publishedUsf(usf), { profile: 'published' }), []);
    assert.ok(usf.turns.every(turn => turn.steps.every(step => step.by !== 'human')));
  } finally {
    // nothing to close: the store was closed above
  }
});

test('only the main line is projected; a session with no events still keeps its header', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-branch';
    addSession(db, id, { cwd: '/fixture/branch', title: null, preview: 'preview fallback' });
    putEvent(db, id, 1, T0, 'input', 'message', { user: { content: [{ type: 'text', text: 'main line' }] }, mode: 'queue' });
    // A second line is a fork of the same session; v1 indexes `main` only.
    db.prepare('INSERT INTO timeline_branches (session_id, branch_id, info, sequence) VALUES (?, ?, ?, ?)').run(id, 'line-2', '{"id":"line-2"}', 1);
    db.prepare('INSERT INTO timeline_events (session_id, branch_id, sequence, last_sequence, kind, body, event_id, context_render, context_state) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0)')
      .run(id, 'line-2', 1, 1, 'input/message', JSON.stringify({
        encoding: 'event',
        record: { event: { id: randomUUID(), sequence: 1, create_at: T0, type: 'input', name: 'message', data: { user: { content: [{ type: 'text', text: 'other line' }] } } }, refs: null, trace: null, batch_end: 1 },
      }), null);
    setHead(db, id, 1, T0 + 1);
    const empty = 'synthetic-empty';
    addSession(db, empty, { cwd: '/fixture/empty' });
    db.close();

    const provider = sessionProvider(root);
    const units = collect(provider).units;
    const branchUnit = units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, branchUnit).records;
    const texts = records.filter(record => record.kind === 'message').map(record => record.text);
    assert.deepEqual(texts, ['main line']);
    const session = records.find(record => record.kind === 'session');
    assert.equal(session.title, 'preview fallback', 'title falls back to the catalog preview');
    assert.equal(session.message_count, 1);

    const emptyUnit = units.find(candidate => candidate.key.endsWith(`#dimcode:${empty}`));
    const emptyRecords = parseAll(provider, emptyUnit).records;
    assert.deepEqual(emptyRecords.map(record => record.kind), ['session']);
    assert.equal(emptyRecords[0].message_count, 0);
    assert.equal(emptyRecords[0].started_at, iso(T0 + 1_000_000));
    assert.equal(emptyRecords[0].ended_at, iso(T0 + 1_000_000));
  } finally {
    // nothing to close: the store was closed above
  }
});

test('unknown event kinds are ignored without losing the session', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-unknown';
    addSession(db, id, { cwd: '/fixture/unknown' });
    putEvent(db, id, 1, T0, 'future', 'thing', { payload: 'not understood' });
    setHead(db, id, 1, T0);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const records = parseAll(provider, unit).records;
    assert.deepEqual(records.map(record => record.kind), ['session']);
    assert.equal(records[0].message_count, 0);
  } finally {
    // nothing to close: the store was closed above
  }
});

// ---- reads ----------------------------------------------------------------

test('a parallel write between discovery and parse abandons the unit instead of publishing a torn read', () => {
  const { root, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    putOutput(db, RAW_SESSION, 166, T0 + 300_000, 'text', 'request-race', ['raced']);
    setHead(db, RAW_SESSION, 166, T0 + 300_000);
    const torn = parseAll(provider, unit, null);
    assert.deepEqual(torn.records, [], 'the unit emits nothing when the store moved');
    assert.equal(torn.cursor, null, 'the previously stored cursor (none) is kept');

    // The next scan sees the new watermark and replays the whole session.
    const [next] = collect(provider).units;
    const fresh = parseAll(provider, next);
    assert.equal(fresh.cursor, next.meta.watermark);
    assert.ok(fresh.records.some(record => record.kind === 'message' && record.text === 'raced'));
  } finally {
    db.close();
  }
});

test('raw() returns the full text for an injected block, a submission, and a streamed response', () => {
  const { root, dbPath, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    const [unit] = collect(provider).units;
    const { records } = parseAll(provider, unit);
    const session = { id: unit.sessionId, jsonl_path: unit.key };
    const lookup = messageUuid => provider.raw({ source: 'dimcode', messageUuid, session, agentId: null });

    const injected = records.find(record => record.kind === 'message' && record.is_meta === 1);
    const injectedRaw = lookup(injected.uuid);
    assert.ok(injectedRaw.messageText.startsWith('<dim-rule'));
    assert.equal(injectedRaw.text, injectedRaw.messageText);

    const human = records.find(record => record.kind === 'message' && record.is_meta === 0 && record.role === 'user');
    assert.ok(lookup(human.uuid).messageText.includes('fixture-'));

    const assistant = records.find(record => record.kind === 'message' && record.content_type === 'text');
    assert.ok(lookup(assistant.uuid).messageText.length > 0);
    const thinking = records.find(record => record.kind === 'message' && record.content_type === 'thinking');
    assert.ok(lookup(thinking.uuid).messageText.length > 0);

    assert.equal(lookup('claude:not-mine'), null);
    assert.equal(lookup(`${dimcodeSessionId('/other/store.db', RAW_SESSION)}:message:af752b51-9011-48bb-bbb5-bda45d22f1fd`), null);
    assert.equal(provider.raw({ source: 'claude', messageUuid: human.uuid, session, agentId: null }), null);
    void dbPath;
  } finally {
    db.close();
  }
});

test('raw() is not limited by the indexed text cap', () => {
  const { root, db } = seedStore();
  try {
    const id = 'synthetic-long';
    addSession(db, id, { cwd: '/fixture/long' });
    const long = 'x'.repeat(getTextLimit() + 500);
    putOutput(db, id, 1, T0, 'text', 'request-long', [long]);
    setHead(db, id, 1, T0);
    db.close();

    const provider = sessionProvider(root);
    const unit = collect(provider).units.find(candidate => candidate.key.endsWith(`#dimcode:${id}`));
    const { records } = parseAll(provider, unit);
    const assistant = records.find(record => record.kind === 'message' && record.role === 'assistant');
    assert.equal(assistant.text.length, getTextLimit(), 'the indexed row is bounded');
    const raw = provider.raw({ source: 'dimcode', messageUuid: assistant.uuid, session: { id: unit.sessionId, jsonl_path: unit.key }, agentId: null });
    assert.equal(raw.messageText.length, long.length);
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a configured root may name the database file itself', () => {
  const { root, dbPath, db } = seedStore();
  try {
    db.close();
    const provider = sessionProvider(dbPath);
    assert.deepEqual(provider.watchTargets(dbPath), [
      { kind: 'file', path: dbPath },
      { kind: 'file', path: `${dbPath}-wal` },
    ]);
    const { units } = collect(provider);
    assert.equal(units.length, 1);
    assert.equal(units[0].key, `${dbPath}#dimcode:${RAW_SESSION}`);
    void root;
  } finally {
    // nothing to close: the store was closed above
  }
});

test('a store hint wakes the provider; an unrelated hint never does', () => {
  const { root, dbPath, db } = seedStore();
  try {
    const provider = sessionProvider(root);
    assert.equal(collect(provider, { changedPaths: ['/elsewhere/file.jsonl'] }).units.length, 0);
    assert.equal(collect(provider, { changedPaths: [dbPath] }).units.length, 1);
    assert.equal(collect(provider, { changedPaths: [`${dbPath}-wal`] }).units.length, 1);
    assert.equal(collect(provider, { changedPaths: [join(root, 'rust')] }).units.length, 1);
  } finally {
    db.close();
  }
});