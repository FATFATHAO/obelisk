// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// The app path: buildIndex receives the DimAgent root and opens the store with
// its injected better-sqlite3-shaped handle, and the CLI finds the session
// through the public query surface. Stores are built from the real format-53
// schema (fixtures/dimcode/schema.sql) with the sanitised real session
// (fixtures/dimcode/real-store-rows.json).

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

import { buildIndex } from '../app/src/main/indexer.ts';
import { dimcodeSessionId } from '../packages/core/src/providers/dimcode.ts';
import { runCli } from './cli-test-helpers.mjs';
import { makeTempDir } from './temp-dirs.mjs';

const SCHEMA = readFileSync(new URL('./fixtures/dimcode/schema.sql', import.meta.url), 'utf8');
const ROWS = JSON.parse(readFileSync(new URL('./fixtures/dimcode/real-store-rows.json', import.meta.url), 'utf8'));
const RAW_SESSION = ROWS.agent_sessions[0].session_id;
const TABLES = [
  'agent_store_format',
  'agent_sessions',
  'session_catalog',
  'session_metadata',
  'timeline_branches',
  'timeline_events',
  'timeline_output_ids',
];

class TestDatabase {
  constructor(path) { this.db = new DatabaseSync(path); }
  pragma(statement) { this.db.exec(`PRAGMA ${statement}`); }
  exec(sql) { return this.db.exec(sql); }
  prepare(sql) { return this.db.prepare(sql); }
  close() { return this.db.close(); }
}

function seedRoot(root) {
  const rust = join(root, 'rust');
  mkdirSync(rust, { recursive: true });
  const dbPath = join(rust, 'dimcode.sqlite');
  const db = new DatabaseSync(dbPath);
  db.exec('PRAGMA journal_mode = WAL');
  db.exec(SCHEMA);
  for (const table of TABLES) {
    for (const row of ROWS[table]) {
      const keys = Object.keys(row);
      db.prepare(`INSERT INTO ${table} (${keys.join(', ')}) VALUES (${keys.map(() => '?').join(', ')})`).run(...keys.map(key => row[key]));
    }
  }
  return { root, dbPath, db };
}

function build(home, options = {}) {
  return buildIndex({
    claudeDir: join(home, '.claude'),
    providerRoots: { dimcode: join(home, '.dimcode') },
    dbPath: join(home, '.obelisk', 'obelisk.sqlite'),
    DatabaseImpl: TestDatabase,
    ...options,
  });
}

function clearDebounce(home) {
  const db = new DatabaseSync(join(home, '.obelisk', 'obelisk.sqlite'));
  db.prepare("DELETE FROM index_state WHERE jsonl_path = '__last_build__'").run();
  db.close();
}

function indexRows(home, sql, ...args) {
  const db = new DatabaseSync(join(home, '.obelisk', 'obelisk.sqlite'), { readOnly: true });
  try { return db.prepare(sql).all(...args).map(row => ({ ...row })); } finally { db.close(); }
}

const humanText = () => {
  for (const row of ROWS.timeline_events) {
    const body = JSON.parse(row.body);
    const event = body.encoding === 'output' ? body.records[0].event : body.record.event;
    if (event.type === 'input' && event.name === 'message' && event.data.user) {
      return event.data.user.content.find(part => part.type === 'text').text;
    }
  }
  throw new Error('the fixture holds no human submission');
};

test('the app indexes the DimAgent store and finds its messages', () => {
  const home = makeTempDir('obelisk-dimcode-app-');
  const { dbPath, db } = seedRoot(join(home, '.dimcode'));
  db.close();
  const sid = dimcodeSessionId(dbPath, RAW_SESSION);

  const first = build(home);
  assert.equal(first.complete, true, JSON.stringify(first.inventoryIssues));
  assert.deepEqual(first.affectedSessionIds, [sid]);
  assert.deepEqual(indexRows(home, 'SELECT id, source, message_count, title FROM sessions'), [
    { id: sid, source: 'dimcode', message_count: 27, title: ROWS.session_metadata[0].title },
  ]);
  assert.equal(indexRows(home, 'SELECT COUNT(*) AS n FROM messages WHERE session_id = ?', sid)[0].n, 27);
  assert.equal(indexRows(home, 'SELECT COUNT(*) AS n FROM tool_calls WHERE session_id = ?', sid)[0].n, 9);
  assert.equal(indexRows(home, 'SELECT COUNT(*) AS n FROM tool_results WHERE session_id = ?', sid)[0].n, 9);

  clearDebounce(home);
  assert.deepEqual(build(home).affectedSessionIds, [], 'an unchanged store schedules nothing');

  // One new submission replays that session only.
  const store = new DatabaseSync(dbPath);
  store.exec('PRAGMA foreign_keys = OFF');
  const sequence = ROWS.timeline_branches[0].sequence + 1;
  store.prepare('INSERT INTO timeline_events (session_id, branch_id, sequence, last_sequence, kind, body, event_id, context_render, context_state) VALUES (?, ?, ?, ?, ?, ?, ?, 0, 0)')
    .run(RAW_SESSION, 'main', sequence, sequence, 'input/message', JSON.stringify({
      encoding: 'event',
      record: {
        event: {
          id: 'fixture-appended-submission',
          sequence,
          create_at: 1795777100000,
          type: 'input',
          name: 'message',
          data: { submission_id: 'fixture-submission', user: { content: [{ type: 'text', text: 'a later question' }] }, mode: 'queue' },
        },
        refs: null, trace: null, batch_end: sequence,
      },
    }), 'fixture-appended-submission');
  store.prepare('UPDATE timeline_branches SET sequence = ? WHERE session_id = ? AND branch_id = ?').run(sequence, RAW_SESSION, 'main');
  store.prepare('UPDATE session_catalog SET updated_at_ms = ? WHERE session_id = ?').run(1795777100000, RAW_SESSION);
  store.close();

  clearDebounce(home);
  assert.deepEqual(build(home).affectedSessionIds, [sid]);
  assert.equal(indexRows(home, 'SELECT COUNT(*) AS n FROM messages WHERE session_id = ?', sid)[0].n, 28);
});

test('the CLI indexes the default DimAgent store and search() returns its hits', () => {
  const home = makeTempDir('obelisk-dimcode-cli-');
  const { dbPath, db } = seedRoot(join(home, '.dimcode'));
  db.close();
  const text = humanText();
  assert.ok(text.length > 0);
  const query = join(home, 'q.mjs');
  writeFileSync(query, `return {
    hits: search(${JSON.stringify(text)}, { source: 'dimcode', limit: 5 }).map(hit => hit.session.id),
    sessions: sessions({ source: 'dimcode' }).map(row => row.id),
  };`);
  const result = runCli(['--query', query], { home });
  assert.equal(result.status, 0, result.stderr || result.stdout);
  const out = JSON.parse(result.stdout);
  const sid = dimcodeSessionId(dbPath, RAW_SESSION);
  assert.deepEqual(out.sessions, [sid]);
  assert.deepEqual(out.hits, [sid]);
});

test('an alpha-only install is indexed without configuration, by the app and the CLI', () => {
  const home = makeTempDir('obelisk-dimcode-alpha-');
  const alphaRoot = join(home, '.dimcode-alpha');
  const { dbPath, db } = seedRoot(alphaRoot);
  db.close();
  const sid = dimcodeSessionId(dbPath, RAW_SESSION);

  // No configured root: the app falls back to the channel homes under HOME.
  const built = buildIndex({
    claudeDir: join(home, '.claude'),
    dbPath: join(home, '.obelisk', 'obelisk.sqlite'),
    DatabaseImpl: TestDatabase,
  });
  assert.equal(built.complete, true, JSON.stringify(built.inventoryIssues));
  assert.deepEqual(built.affectedSessionIds, [sid]);

  // And the CLI, with no DIMCODE_HOME, reaches the alpha home through HOME.
  const query = join(home, 'alpha.mjs');
  writeFileSync(query, "return sessions({ source: 'dimcode' }).map(row => row.id);");
  const result = runCli(['--query', query], { home });
  assert.equal(result.status, 0, result.stderr || result.stdout);
  assert.deepEqual(JSON.parse(result.stdout), [sid]);
});