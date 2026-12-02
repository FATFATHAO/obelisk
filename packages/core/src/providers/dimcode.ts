// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// DimAgent (`dimcode`) session source.
//
// DimAgent persists every session into one SQLite store per product home:
// `<home>/rust/dimcode.sqlite`, WAL mode, where `<home>` is `$DIMCODE_HOME` or a
// channel home: `~/.dimcode` on Linux/macOS or `%USERPROFILE%\.dimcode` on
// Windows, with `~/.dimcode-alpha` and `~/.dimcode-nightly` for the alpha and
// nightly channels. A machine may hold several channel homes at once; every
// installed one is read unless a root is configured.
//
// The transcript is one append-only event log, not per-message rows:
//
//   timeline_events(session_id, branch_id, sequence, last_sequence, kind, body, event_id, …)
//
// `body` has two encodings. `{"encoding":"event","record":{"event":…}}` carries
// everything except streamed model output; `{"encoding":"output","turn_id",
// "request_id","records":[{"event":…}]}` carries `step/text` and
// `step/thinking` as `data.delta` fragments. The deltas of one request are
// assembled in `timeline_output_ids.logical_sequence` order — the physical
// sequence can differ, so ordering by `sequence` alone scrambles text.
//
// Change detection is a per-session watermark over small tables only:
// `timeline_branches.sequence` (the branch head, advanced in the same commit
// that inserts the events), `session_catalog.updated_at_ms`, and
// `session_metadata.revision`. Discovery therefore costs O(sessions), not
// O(events), which is what keeps a pre-query refresh cheap on a large store
// (the Hermes lesson in #253). There is deliberately no store-level file gate:
// a gate sampled inside one file-timestamp tick can certify a store that was
// rewritten in that tick (#323/#324), and a metadata scan this cheap does not
// need one.
//
// The store is read, never written, and `dimcode export` is not a read path —
// it forks the session. Every connection is opened read-only, used for one
// snapshot, and closed. The opener is injected because Core runs under both
// `node:sqlite` (CLI) and better-sqlite3 (Electron); without one the adapter
// fails closed as an incomplete inventory instead of throwing.

import { createHash } from 'node:crypto';
import { existsSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { isAbsolute, join, normalize, sep, win32 } from 'node:path';

import { normalizeObservedCwd, projectSlugFromPath, trunc, truncJson } from '../parsing.ts';
import type { SqliteDb, SqliteRow } from '../sqlite-types.ts';
import type {
  Cursor,
  DiscoverContext,
  HarnessKind,
  IndexUnit,
  MessageRecord,
  MessageVisibility,
  ProviderAdapter,
  RawLookup,
  RawRecord,
  SessionRecord,
  ToolCallRecord,
  ToolResultRecord,
  TranscriptRecord,
  WatchTarget,
} from './types.ts';

const name = 'dimcode';
const DIMCODE_CANONICAL_TRANSCRIPT_MARKER = '__dimcode_canonical_transcript_v1__';

const CURSOR_TAG = 'dimcode-v1';
const TOMBSTONE_CURSOR = `0:0:${CURSOR_TAG}:tombstone`;
const HOME_DIRECTORY = '.dimcode';
// Upstream gives each channel its own product home (`default_home()` in dim-cli:
// release, alpha and nightly), and they may be installed side by side. The
// automatic root set covers all three; an explicit root selects one.
const CHANNEL_HOMES = [HOME_DIRECTORY, `${HOME_DIRECTORY}-alpha`, `${HOME_DIRECTORY}-nightly`] as const;
const NATIVE_DIRECTORY = 'rust';
const STORE_FILE = 'dimcode.sqlite';
const UNIT_SEPARATOR = '#dimcode:';
const ROOT_BRANCH = 'main';

/** Columns the projection reads. A store without them cannot be projected at any version. */
const REQUIRED_COLUMNS: Readonly<Record<string, readonly string[]>> = {
  agent_store_format: ['version'],
  agent_sessions: ['session_id', 'config', 'created_at_ms', 'leader_session_id', 'origin'],
  session_catalog: ['session_id', 'updated_at_ms', 'preview', 'cwd'],
  session_metadata: ['session_id', 'revision', 'title'],
  timeline_branches: ['session_id', 'branch_id', 'sequence'],
  timeline_events: ['session_id', 'branch_id', 'sequence', 'last_sequence', 'kind', 'body', 'event_id'],
};

const FILE_TOOLS = new Set(['read', 'write', 'edit']);

export type DimcodeDatabaseOpener = (path: string) => SqliteDb;

type Json = Record<string, any>;

interface DimcodeUnitMeta {
  dbPath: string;
  rawSessionId: string;
  /** The cursor discovery computed for this snapshot; parse must reproduce it. */
  watermark: string;
  tombstone?: boolean;
}

interface SessionHeader {
  rawSessionId: string;
  createdAtMs: number | null;
  origin: string | null;
  leaderSessionId: string | null;
  cwd: string | null;
  updatedAtMs: number | null;
  preview: string | null;
  revision: number | null;
  title: string | null;
  /** The session's configured model, used when a request has no `model/call`. */
  modelId: string | null;
  branches: { branchId: string; head: number }[];
}

function isObject(value: unknown): value is Json {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function str(value: unknown): string | null {
  return typeof value === 'string' && value.length > 0 ? value : null;
}

function num(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function parseJson(text: unknown): Json | null {
  if (typeof text !== 'string' || text.length === 0) return null;
  try {
    const value: unknown = JSON.parse(text);
    return isObject(value) ? value : null;
  } catch {
    return null;
  }
}

function isoFromMs(value: unknown): string | null {
  const ms = num(value);
  return ms !== null && ms > 0 ? new Date(ms).toISOString() : null;
}

function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** @internal Exported for tests. */
export function defaultDimcodeRoots({
  homeDir = homedir(), platform = process.platform, env = process.env, exists = existsSync,
}: {
  homeDir?: string;
  platform?: NodeJS.Platform;
  env?: NodeJS.ProcessEnv;
  /** Existence probe for the channel homes; tests inject it. */
  exists?: (path: string) => boolean;
} = {}): string[] {
  const fromEnv = env['DIMCODE_HOME'];
  if (typeof fromEnv === 'string' && fromEnv.trim().length > 0 && isAbsolute(fromEnv.trim())) {
    return [normalize(fromEnv.trim())];
  }
  const joinHome = platform === 'win32' ? win32.join : join;
  const candidates = CHANNEL_HOMES.map(directory => joinHome(homeDir, directory));
  // Prefer the homes this machine actually has, so the descriptor and the
  // watched paths name a real home. A fresh machine watches every candidate so
  // the first channel install is picked up.
  const present = candidates.filter(root => exists(root));
  return present.length > 0 ? present : candidates;
}

/** The database a configured root names: the product home, or a database file itself. */
function storePathFor(root: string): string {
  return root.toLowerCase().endsWith('.sqlite') ? normalize(root) : join(root, NATIVE_DIRECTORY, STORE_FILE);
}

function expandRoot(rootDir: string, homeDir: string): string {
  const trimmed = rootDir.trim();
  if (trimmed === '~') return homeDir;
  if (trimmed.startsWith('~/') || trimmed.startsWith('~\\')) return join(homeDir, trimmed.slice(2));
  return normalize(trimmed);
}

/** @internal Exported for tests. */
export function dimcodeSessionId(dbPath: string, rawSessionId: string): string {
  const database = sha256(dbPath).slice(0, 12);
  return `${name}:${database}:${rawSessionId}`;
}

function sessionPath(dbPath: string, rawSessionId: string): string {
  return `${dbPath}${UNIT_SEPARATOR}${encodeURIComponent(rawSessionId)}`;
}

function parseSessionPath(path: string): { dbPath: string; rawSessionId: string } | null {
  const at = path.lastIndexOf(UNIT_SEPARATOR);
  if (at <= 0) return null;
  const rawSessionId = path.slice(at + UNIT_SEPARATOR.length);
  if (rawSessionId.length === 0) return null;
  try {
    return { dbPath: path.slice(0, at), rawSessionId: decodeURIComponent(rawSessionId) };
  } catch {
    return null;
  }
}

// Message and tool ids are namespaced by the session so a rebuild or a home
// copy cannot collide (ADR-0007 identity, the Devin precedent).
function userMessageUuid(sessionId: string, eventId: string): string {
  return `${sessionId}:user:${encodeURIComponent(eventId)}`;
}

function injectedMessageUuid(sessionId: string, eventId: string): string {
  return `${sessionId}:injected:${encodeURIComponent(eventId)}`;
}

function assistantMessageUuid(sessionId: string, requestId: string): string {
  return `${sessionId}:message:${encodeURIComponent(requestId)}`;
}

function thinkingMessageUuid(sessionId: string, requestId: string): string {
  return `${assistantMessageUuid(sessionId, requestId)}:thinking`;
}

function toolCallId(sessionId: string, rawCallId: string): string {
  return `${sessionId}:tool:${encodeURIComponent(rawCallId)}`;
}

// ---- store reads ----------------------------------------------------------

const HEADER_COLUMNS = [
  's.session_id AS raw_session_id',
  's.config AS config',
  's.created_at_ms AS created_at_ms',
  's.origin AS origin',
  's.leader_session_id AS leader_session_id',
  'c.cwd AS cwd',
  'c.updated_at_ms AS updated_at_ms',
  'c.preview AS preview',
  'm.revision AS revision',
  'm.title AS title',
  'b.branch_id AS branch_id',
  'b.sequence AS branch_sequence',
].join(', ');

const HEADER_FROM = 'FROM agent_sessions s '
  + 'LEFT JOIN session_catalog c ON c.session_id = s.session_id '
  + 'LEFT JOIN session_metadata m ON m.session_id = s.session_id '
  + 'LEFT JOIN timeline_branches b ON b.session_id = s.session_id';

function sessionModelId(config: unknown): string | null {
  const parsed = parseJson(config);
  const model = parsed !== null && isObject(parsed['model']) ? parsed['model'] as Json : null;
  return model === null ? null : str(model['modelId']);
}

/** Group the header rows (one per session/branch pair) into per-session headers. */
function groupHeaders(rows: readonly SqliteRow[]): Map<string, SessionHeader> {
  const sessions = new Map<string, SessionHeader>();
  for (const row of rows) {
    const rawSessionId = String(row['raw_session_id']);
    let header = sessions.get(rawSessionId);
    if (header === undefined) {
      header = {
        rawSessionId,
        createdAtMs: num(row['created_at_ms']),
        origin: str(row['origin']),
        leaderSessionId: str(row['leader_session_id']),
        cwd: str(row['cwd']),
        updatedAtMs: num(row['updated_at_ms']),
        preview: str(row['preview']),
        revision: num(row['revision']),
        title: str(row['title']),
        modelId: sessionModelId(row['config']),
        branches: [],
      };
      sessions.set(rawSessionId, header);
    }
    const branchId = str(row['branch_id']);
    if (branchId !== null) header.branches.push({ branchId, head: num(row['branch_sequence']) ?? 0 });
  }
  return sessions;
}

/**
 * The cursor for one session snapshot. Every projected field is inside the
 * digest, so discovery and parse hash byte-identical inputs. The numeric
 * prefix is the catalog activity time, which keeps persist's mtime column and
 * the app's hot-file hints meaningful for a virtual unit key.
 */
function watermarkOf(header: SessionHeader): string {
  const branches = [...header.branches].sort((left, right) => (
    left.branchId < right.branchId ? -1 : left.branchId > right.branchId ? 1 : 0
  ));
  const head = branches.reduce((latest, branch) => Math.max(latest, branch.head), 0);
  const digest = sha256(JSON.stringify([
    header.rawSessionId, header.createdAtMs, header.origin, header.leaderSessionId,
    header.cwd, header.updatedAtMs, header.preview, header.revision, header.title, header.modelId,
    branches.map(branch => [branch.branchId, branch.head]),
  ])).slice(0, 24);
  return `${header.updatedAtMs ?? 0}:${head}:${CURSOR_TAG}:${digest}`;
}

function shapeError(db: SqliteDb): string | null {
  for (const [table, columns] of Object.entries(REQUIRED_COLUMNS)) {
    const present = new Set(db.prepare(`PRAGMA table_info(${table})`).all().map(row => String(row['name'])));
    if (present.size === 0) return `DimAgent store has no ${table} table`;
    const missing = columns.filter(column => !present.has(column));
    if (missing.length > 0) return `DimAgent store ${table} lacks ${missing.join(', ')}`;
  }
  return null;
}

function hasTable(db: SqliteDb, table: string): boolean {
  return db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(table) !== undefined;
}

function storeVersion(db: SqliteDb): string | null {
  const row = db.prepare('SELECT version FROM agent_store_format LIMIT 1').get();
  const version = row === undefined ? null : num(row['version']);
  return version === null ? null : String(version);
}

function openStore(dbPath: string, opener: DimcodeDatabaseOpener): SqliteDb | null {
  try {
    return opener(dbPath);
  } catch {
    return null;
  }
}

function storeState(dbPath: string): 'present' | 'missing' | 'inaccessible' {
  try {
    statSync(dbPath);
    return 'present';
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    return code === 'ENOENT' || code === 'ENOTDIR' ? 'missing' : 'inaccessible';
  }
}

// ---- discovery ------------------------------------------------------------

function discoverAt(
  dbPath: string,
  ctx: DiscoverContext,
  opener: DimcodeDatabaseOpener | undefined,
): IndexUnit[] {
  if (ctx.changedPaths !== undefined) {
    // A hint is a routing signal, never deletion evidence. A store-level hint
    // cannot name a session, so a match still runs the full watermark scan.
    const store = normalize(dbPath);
    const touched = ctx.changedPaths.some((changed) => {
      const path = isAbsolute(changed) ? normalize(changed) : store;
      return path === store || path === `${store}-wal` || store.startsWith(`${path}${sep}`);
    });
    if (!touched) return [];
  }
  const indexed = (ctx.indexedSessions?.() ?? []).filter(session => (
    parseSessionPath(session.jsonlPath)?.dbPath === dbPath
  ));
  const report = (error: string) => ctx.reportIncompleteInventory?.({ path: dbPath, error });

  const state = storeState(dbPath);
  if (state !== 'present') {
    // Absence or denied access is not proof of deletion: never tombstone from it.
    if (state === 'inaccessible' || indexed.length > 0) {
      report(state === 'missing' ? 'DimAgent store is unavailable' : 'DimAgent store is not accessible');
    }
    return [];
  }
  if (opener === undefined) {
    report('No read-only DimAgent store opener is configured');
    return [];
  }
  const db = openStore(dbPath, opener);
  if (db === null) {
    report('DimAgent store is busy or unreadable');
    return [];
  }
  let rows: SqliteRow[];
  try {
    const shape = shapeError(db);
    if (shape !== null) {
      const version = storeVersion(db);
      report(version === null ? shape : `${shape} (store format v${version})`);
      return [];
    }
    db.exec('BEGIN');
    try {
      rows = db.prepare(`SELECT ${HEADER_COLUMNS} ${HEADER_FROM} ORDER BY s.session_id, b.branch_id`).all();
    } finally {
      db.exec('COMMIT');
    }
  } catch (error) {
    report(errorText(error));
    return [];
  } finally {
    db.close();
  }

  const sessions = groupHeaders(rows);
  const units: IndexUnit[] = [];
  const live = new Set<string>();
  for (const header of sessions.values()) {
    const sessionId = dimcodeSessionId(dbPath, header.rawSessionId);
    const key = sessionPath(dbPath, header.rawSessionId);
    const watermark = watermarkOf(header);
    live.add(sessionId);
    if (ctx.lastCursor(key) === watermark) continue;
    units.push({
      key,
      sessionId,
      project: projectSlugFromPath(normalizeObservedCwd(header.cwd)) ?? undefined,
      // One unit replaces the whole session, so rows that the store dropped
      // (deleted messages) cannot survive a replay.
      retractSessionIds: [sessionId],
      meta: { dbPath, rawSessionId: header.rawSessionId, watermark } satisfies DimcodeUnitMeta,
    });
  }
  // The census above enumerated every session in the store. Only then is a
  // missing session evidence of deletion.
  for (const session of indexed) {
    if (live.has(session.sessionId)) continue;
    units.push({
      key: session.jsonlPath,
      sessionId: session.sessionId,
      retractSessionIds: [session.sessionId],
      meta: { dbPath, rawSessionId: '', watermark: TOMBSTONE_CURSOR, tombstone: true } satisfies DimcodeUnitMeta,
    });
  }
  return units;
}

// ---- projection -----------------------------------------------------------

interface WireRecord {
  kind: string;
  event: Json;
  /** Logical position inside the timeline, when `timeline_output_ids` records one. */
  logical: number;
  /** Request id a streamed-output row carries at the row level (not in the event). */
  requestId: string | null;
}

interface DeltaFact {
  kind: 'text' | 'thinking';
  sequence: number;
  logical: number;
  at: number;
  text: string;
}

interface CallFact {
  rawCallId: string;
  name: string;
  input: unknown;
  at: number;
}

interface ResultFact {
  rawCallId: string;
  content: string;
  isError: 0 | 1;
}

interface RequestFacts {
  requestId: string;
  model: string | null;
  deltas: DeltaFact[];
  calls: CallFact[];
  usage: { inputTokens: number | null; outputTokens: number | null } | null;
  firstSequence: number;
  firstAt: number;
}

interface SessionSnapshot {
  header: SessionHeader;
  records: WireRecord[];
  cursor: string;
}

function readWireRecords(db: SqliteDb, rawSessionId: string): WireRecord[] {
  const rows = db.prepare(
    'SELECT sequence, kind, body FROM timeline_events WHERE session_id = ? AND branch_id = ? ORDER BY sequence',
  ).all(rawSessionId, ROOT_BRANCH);
  const logical = new Map<string, number>();
  if (hasTable(db, 'timeline_output_ids')) {
    for (const row of db.prepare('SELECT event_id, logical_sequence FROM timeline_output_ids WHERE session_id = ?').all(rawSessionId)) {
      const eventId = str(row['event_id']);
      const logicalSequence = num(row['logical_sequence']);
      if (eventId !== null && logicalSequence !== null) logical.set(eventId, logicalSequence);
    }
  }
  const records: WireRecord[] = [];
  for (const row of rows) {
    const kind = String(row['kind']);
    const body = parseJson(row['body']);
    if (body === null) continue;
    if (body['encoding'] === 'output' && Array.isArray(body['records'])) {
      const requestId = str(body['request_id']);
      for (const entry of body['records'] as unknown[]) {
        const event = isObject(entry) && isObject((entry as Json)['event']) ? (entry as Json)['event'] as Json : null;
        if (event === null || typeof event['sequence'] !== 'number') continue;
        const eventId = str(event['id']);
        records.push({
          kind,
          event,
          logical: (eventId !== null ? logical.get(eventId) : null) ?? (event['sequence'] as number),
          requestId,
        });
      }
      continue;
    }
    const event = isObject(body['record']) && isObject((body['record'] as Json)['event'])
      ? (body['record'] as Json)['event'] as Json
      : null;
    if (event === null || typeof event['sequence'] !== 'number') continue;
    const eventId = str(event['id']);
    records.push({
      kind,
      event,
      logical: (eventId !== null ? logical.get(eventId) : null) ?? (event['sequence'] as number),
      requestId: null,
    });
  }
  return records;
}

function readHeader(db: SqliteDb, rawSessionId: string): SessionHeader | null {
  const rows = db.prepare(`SELECT ${HEADER_COLUMNS} ${HEADER_FROM} WHERE s.session_id = ? ORDER BY b.branch_id`).all(rawSessionId);
  return groupHeaders(rows).get(rawSessionId) ?? null;
}

/** One session's whole main-branch timeline, read inside one transaction. */
function readSnapshot(db: SqliteDb, rawSessionId: string): SessionSnapshot | null {
  db.exec('BEGIN');
  try {
    const header = readHeader(db, rawSessionId);
    if (header === null) return null;
    return { header, records: readWireRecords(db, rawSessionId), cursor: watermarkOf(header) };
  } finally {
    db.exec('COMMIT');
  }
}

function textBlocks(value: unknown): string | null {
  if (!Array.isArray(value)) return null;
  const parts: string[] = [];
  for (const block of value) {
    if (!isObject(block)) continue;
    if (block['type'] === 'text' && typeof block['text'] === 'string' && block['text'].length > 0) {
      parts.push(block['text']);
    }
  }
  return parts.length > 0 ? parts.join('\n\n') : null;
}

function injectedText(blocks: unknown): { text: string | null; key: string | null } {
  if (!Array.isArray(blocks)) return { text: null, key: null };
  const parts: string[] = [];
  let key: string | null = null;
  for (const block of blocks) {
    if (!isObject(block)) continue;
    key ??= str(block['key']);
    if (typeof block['text'] === 'string' && block['text'].length > 0) parts.push(block['text']);
  }
  return { text: parts.length > 0 ? parts.join('\n\n') : null, key };
}

const HARNESS_PREFIXES: readonly [string, HarnessKind][] = [
  ['<dim-rule', 'reminder'],
  ['<dim-state', 'reminder'],
  ['<dim-goal', 'reminder'],
  ['<dim-skill', 'skill'],
  ['<dim-summary', 'compaction'],
  ['<dim-notification', 'notification'],
  ['<dim-agent-report', 'notification'],
  ['<dim-agent-message', 'notification'],
  ['<dim-agent-approval', 'notification'],
  ['<dim-scheduler', 'notification'],
  ['<dim-event', 'notification'],
  ['<dim-digest', 'other'],
];

/**
 * What kind of harness content an injected block is. The `key` a state block
 * carries is structural; the tag prefixes are written by DimAgent itself, so
 * nothing here reads the prose inside the block.
 */
function harnessKindOf(text: string | null, key: string | null): HarnessKind {
  if (key !== null && key.startsWith('state:')) return 'reminder';
  const head = text?.trimStart() ?? '';
  for (const [prefix, kind] of HARNESS_PREFIXES) {
    if (head.startsWith(prefix)) return kind;
  }
  return 'other';
}

function toolResultText(result: Json): string {
  const content = result['content'];
  if (typeof content === 'string') return content;
  const blocks = textBlocks(content);
  if (blocks !== null) return blocks;
  return typeof result['error'] === 'string' ? result['error'] : '';
}

function toolFilePath(toolName: string, input: unknown): string | null {
  if (!FILE_TOOLS.has(toolName) || !isObject(input)) return null;
  return str(input['path']);
}

function deltaText(data: Json): string {
  const delta = data['delta'];
  return typeof delta === 'string' ? delta : typeof data['text'] === 'string' ? data['text'] : '';
}

/** Assemble one request's deltas in logical order as a single text. */
function assembleDeltas(deltas: readonly DeltaFact[]): string | null {
  if (deltas.length === 0) return null;
  const ordered = [...deltas].sort((left, right) => (
    left.logical !== right.logical ? left.logical - right.logical : left.sequence - right.sequence
  ));
  const text = ordered.map(delta => delta.text).join('');
  return text.length > 0 ? text : null;
}

function* projectSession(
  header: SessionHeader,
  records: readonly WireRecord[],
  sessionId: string,
  jsonlPath: string,
): Generator<TranscriptRecord> {
  const cwd = normalizeObservedCwd(header.cwd);
  const human: { event: Json; sequence: number }[] = [];
  const injected: { event: Json; sequence: number }[] = [];
  const requests = new Map<string, RequestFacts>();
  const models = new Map<string, string>();
  const callsById = new Map<string, CallFact>();
  const results = new Map<string, ResultFact>();
  const withdrawn = new Set<string>();
  const deleted = new Set<string>();
  let endedAtMs = header.createdAtMs;

  const requestFor = (requestId: string, sequence: number, at: number): RequestFacts => {
    let facts = requests.get(requestId);
    if (facts === undefined) {
      facts = {
        requestId, model: null, deltas: [], calls: [], usage: null,
        firstSequence: sequence, firstAt: at,
      };
      requests.set(requestId, facts);
    }
    if (sequence < facts.firstSequence) {
      facts.firstSequence = sequence;
      facts.firstAt = at;
    }
    return facts;
  };

  for (const record of records) {
    const event = record.event;
    const data = isObject(event['data']) ? event['data'] as Json : {};
    const sequence = event['sequence'] as number;
    const at = num(event['create_at']) ?? 0;
    if (at > (endedAtMs ?? 0)) endedAtMs = at;
    switch (record.kind) {
      case 'input/message': {
        if (isObject(data['user'])) human.push({ event, sequence });
        else if (Array.isArray(data['blocks'])) injected.push({ event, sequence });
        break;
      }
      case 'input/withdraw': {
        const id = str(data['input_id']);
        if (id !== null) withdrawn.add(id);
        break;
      }
      case 'input/deleted': {
        const id = str(data['input_id']);
        if (id !== null) deleted.add(id);
        break;
      }
      case 'model/call': {
        const requestId = str(data['request_id']);
        const request = isObject(data['request']) ? data['request'] as Json : null;
        const modelId = request === null ? null : str(request['modelId']);
        if (requestId !== null && modelId !== null) models.set(requestId, modelId);
        break;
      }
      case 'model/usage': {
        const requestId = str(data['request_id']);
        const usage = isObject(data['usage']) ? data['usage'] as Json : null;
        if (requestId === null || usage === null) break;
        requestFor(requestId, sequence, at).usage = {
          // DimAgent's promptTokens already includes cacheReadTokens.
          inputTokens: num(usage['promptTokens']) === null ? null : Math.round(num(usage['promptTokens'])!),
          outputTokens: num(usage['completionTokens']) === null ? null : Math.round(num(usage['completionTokens'])!),
        };
        break;
      }
      case 'step/text':
      case 'step/thinking': {
        const requestId = str(data['request_id']) ?? record.requestId;
        if (requestId === null) break;
        const facts = requestFor(requestId, sequence, at);
        facts.deltas.push({
          kind: record.kind === 'step/text' ? 'text' : 'thinking',
          sequence, logical: record.logical, at, text: deltaText(data),
        });
        break;
      }
      case 'step/tool-call': {
        const requestId = str(data['request_id']) ?? record.requestId;
        if (requestId === null || !Array.isArray(data['calls'])) break;
        const facts = requestFor(requestId, sequence, at);
        for (const call of data['calls'] as unknown[]) {
          if (!isObject(call)) continue;
          const rawCallId = str(call['id']);
          const toolName = str(call['name']);
          if (rawCallId === null || toolName === null || callsById.has(rawCallId)) continue;
          const fact: CallFact = {
            rawCallId, name: toolName, input: call['input'] ?? {}, at,
          };
          callsById.set(rawCallId, fact);
          facts.calls.push(fact);
        }
        break;
      }
      case 'step/tool-result': {
        if (!Array.isArray(data['results'])) break;
        for (const entry of data['results'] as unknown[]) {
          if (!isObject(entry)) continue;
          const rawCallId = str(entry['call_id']);
          const result = isObject(entry['result']) ? entry['result'] as Json : null;
          if (rawCallId === null || result === null) continue;
          // A call can receive a progress result (`status: running`) and then its
          // final one; DimAgent's own projection keeps the latest result, so a
          // later result replaces an earlier one instead of being dropped.
          results.delete(rawCallId);
          results.set(rawCallId, {
            rawCallId,
            content: toolResultText(result),
            isError: result['isError'] === true ? 1 : 0,
          });
        }
        break;
      }
      default:
        break;
    }
  }

  for (const [requestId, facts] of requests) {
    facts.model = models.get(requestId) ?? header.modelId;
  }

  const base = {
    kind: 'message' as const,
    session_id: sessionId,
    is_meta: 0 as const,
    model: null,
    is_sidechain: 0 as const,
    agent_id: null,
    cwd,
    skill: null,
    source: name,
  };

  type Anchor =
    | { kind: 'input'; sequence: number; order: number; event: Json; injected: boolean }
    | { kind: 'request'; sequence: number; order: number; facts: RequestFacts };

  const anchors: Anchor[] = [];
  human.forEach((entry, index) => anchors.push({
    kind: 'input', sequence: entry.sequence, order: index, event: entry.event, injected: false,
  }));
  let order = human.length + injected.length;
  for (const entry of injected) {
    anchors.push({
      kind: 'input', sequence: entry.sequence, order: order++, event: entry.event, injected: true,
    });
  }
  for (const facts of requests.values()) {
    anchors.push({ kind: 'request', sequence: facts.firstSequence, order: order++, facts });
  }
  anchors.sort((left, right) => (
    left.sequence !== right.sequence ? left.sequence - right.sequence : left.order - right.order
  ));

  let previousUuid: string | null = null;
  let visibleMessages = 0;
  const callOwners = new Map<string, string>();

  for (const anchor of anchors) {
    if (anchor.kind === 'input') {
      const event = anchor.event;
      const data = isObject(event['data']) ? event['data'] as Json : {};
      const eventId = str(event['id']) ?? `sequence-${String(anchor.sequence).padStart(6, '0')}`;
      const timestamp = isoFromMs(event['create_at']);
      const visibility: MessageVisibility = withdrawn.has(eventId) ? 'inactive'
        : deleted.has(eventId) ? 'hidden' : 'visible';
      if (anchor.injected) {
        const { text, key } = injectedText(data['blocks']);
        const uuid = injectedMessageUuid(sessionId, eventId);
        if (visibility === 'visible') visibleMessages += 1;
        yield {
          ...base,
          uuid,
          type: 'user',
          parent_uuid: previousUuid,
          timestamp,
          role: 'user',
          text: text === null ? null : trunc(text),
          content_type: text === null ? 'unknown' : 'text',
          is_meta: 1,
          harness_kind: harnessKindOf(text, key),
          visibility,
          input_tokens: null,
          output_tokens: null,
        } satisfies MessageRecord;
        previousUuid = uuid;
        continue;
      }
      const text = textBlocks(isObject(data['user']) ? (data['user'] as Json)['content'] : null);
      const uuid = userMessageUuid(sessionId, eventId);
      if (visibility === 'visible') visibleMessages += 1;
      yield {
        ...base,
        uuid,
        type: 'user',
        parent_uuid: previousUuid,
        timestamp,
        role: 'user',
        text: text === null ? null : trunc(text),
        content_type: text === null ? 'unknown' : 'text',
        is_meta: 0,
        harness_kind: null,
        visibility,
        input_tokens: null,
        output_tokens: null,
      } satisfies MessageRecord;
      previousUuid = uuid;
      continue;
    }

    const facts = anchor.facts;
    const thinking = assembleDeltas(facts.deltas.filter(delta => delta.kind === 'thinking'));
    const text = assembleDeltas(facts.deltas.filter(delta => delta.kind === 'text'));
    const thinkingAt = facts.deltas.find(delta => delta.kind === 'thinking')?.at ?? facts.firstAt;
    const textAt = facts.deltas.find(delta => delta.kind === 'text')?.at
      ?? facts.calls[0]?.at
      ?? facts.firstAt;
    const uuid = assistantMessageUuid(sessionId, facts.requestId);
    const usage = facts.usage;
    const timestamp = isoFromMs(textAt ?? facts.firstAt);

    if (thinking !== null) {
      visibleMessages += 1;
      yield {
        ...base,
        uuid: thinkingMessageUuid(sessionId, facts.requestId),
        type: 'assistant',
        // The suffix is what session-detail.ts matches to fold reasoning into
        // its response (`${uuid}:think…`); the parent is that response.
        parent_uuid: uuid,
        timestamp: isoFromMs(thinkingAt),
        role: 'assistant',
        model: facts.model,
        text: trunc(thinking),
        content_type: 'thinking',
        is_meta: 0,
        harness_kind: null,
        visibility: 'visible',
        input_tokens: null,
        output_tokens: null,
      } satisfies MessageRecord;
    }

    const contentTypes = facts.calls.length > 0 ? 'tool_use' : 'unknown';
    visibleMessages += 1;
    yield {
      ...base,
      uuid,
      type: 'assistant',
      parent_uuid: previousUuid,
      timestamp,
      role: 'assistant',
      model: facts.model,
      text: text === null ? null : trunc(text),
      content_type: text !== null ? 'text' : contentTypes,
      is_meta: 0,
      harness_kind: null,
      visibility: 'visible',
      input_tokens: usage?.inputTokens ?? null,
      output_tokens: usage?.outputTokens ?? null,
    } satisfies MessageRecord;
    previousUuid = uuid;

    for (const call of facts.calls) {
      const id = toolCallId(sessionId, call.rawCallId);
      if (callOwners.has(call.rawCallId)) continue;
      callOwners.set(call.rawCallId, uuid);
      yield {
        kind: 'tool_call',
        id,
        message_uuid: uuid,
        session_id: sessionId,
        name: call.name,
        presentation: 'default',
        input_json: truncJson(call.input) ?? '{}',
        file_path: toolFilePath(call.name, call.input),
      } satisfies ToolCallRecord;
    }
  }

  for (const result of results.values()) {
    yield {
      kind: 'tool_result',
      tool_use_id: toolCallId(sessionId, result.rawCallId),
      // A result whose call is not in the projection keeps an empty anchor
      // rather than vanishing (the USF assembler turns it into `result`).
      message_uuid: callOwners.get(result.rawCallId) ?? '',
      session_id: sessionId,
      content: trunc(result.content),
      file_path: null,
      is_error: result.isError,
    } satisfies ToolResultRecord;
  }

  yield {
    kind: 'session',
    id: sessionId,
    title: header.title ?? header.preview,
    project: projectSlugFromPath(cwd),
    started_at: isoFromMs(header.createdAtMs),
    ended_at: isoFromMs(endedAtMs ?? header.updatedAtMs),
    git_branch: null,
    version: null,
    message_count: visibleMessages,
    countMode: 'total',
    jsonl_path: jsonlPath,
    source: name,
    // A member session is created by the agent that delegates to it; its user
    // messages are that agent's tasks, not a person's submissions.
    ...(header.leaderSessionId === null ? {} : { started_by: 'agent' as const }),
  } satisfies SessionRecord;
}

// ---- parse and raw --------------------------------------------------------

function createParse(opener: DimcodeDatabaseOpener | undefined) {
  return function* parse(unit: IndexUnit, cursor: Cursor): Generator<TranscriptRecord, Cursor> {
    const meta = unit.meta as DimcodeUnitMeta | undefined;
    if (meta?.tombstone === true) return TOMBSTONE_CURSOR;
    if (meta === undefined) throw new Error(`dimcode: unit ${unit.key} carries no source metadata`);
    if (opener === undefined) throw new Error('dimcode: no read-only DimAgent store opener is configured');
    const db = openStore(meta.dbPath, opener);
    if (db === null) throw new Error(`dimcode: store is busy or unreadable: ${meta.dbPath}`);
    let snapshot: SessionSnapshot | null;
    try {
      const shape = shapeError(db);
      if (shape !== null) throw new Error(`dimcode: ${shape}`);
      snapshot = readSnapshot(db, meta.rawSessionId);
    } finally {
      db.close();
    }
    if (snapshot === null) throw new Error(`dimcode: session vanished before parse: ${meta.rawSessionId}`);
    // Torn read: the store moved after discovery. Emit nothing and keep the
    // cursor that was already stored, so the next scan replays the session.
    if (snapshot.cursor !== meta.watermark) return cursor;
    yield* projectSession(
      snapshot.header,
      snapshot.records,
      unit.sessionId,
      sessionPath(meta.dbPath, meta.rawSessionId),
    );
    return snapshot.cursor;
  };
}

function rawDimcode(
  input: RawLookup,
  opener: DimcodeDatabaseOpener | undefined,
): RawRecord | null {
  if (input.source !== name || typeof input.session?.jsonl_path !== 'string' || opener === undefined) return null;
  const identity = parseSessionPath(input.session.jsonl_path);
  if (identity === null) return null;
  const sessionId = dimcodeSessionId(identity.dbPath, identity.rawSessionId);
  const prefix = `${sessionId}:`;
  if (!input.messageUuid.startsWith(prefix)) return null;
  const rest = input.messageUuid.slice(prefix.length);
  const separator = rest.indexOf(':');
  if (separator <= 0) return null;
  let projection = rest.slice(0, separator);
  let rawId: string;
  try {
    rawId = decodeURIComponent(rest.slice(separator + 1));
  } catch {
    return null;
  }
  // Reasoning shares its response's uuid with a `:thinking` suffix
  // (session-detail.ts folds it by that prefix).
  if (projection === 'message' && rawId.endsWith(':thinking')) {
    projection = 'thinking';
    rawId = rawId.slice(0, -':thinking'.length);
  }
  if (projection !== 'user' && projection !== 'injected' && projection !== 'message' && projection !== 'thinking') return null;
  const db = openStore(identity.dbPath, opener);
  if (db === null) return null;
  try {
    let text: string | null = null;
    if (projection === 'user' || projection === 'injected') {
      const row = db.prepare(
        "SELECT body FROM timeline_events WHERE session_id = ? AND branch_id = ? AND event_id = ?",
      ).get(identity.rawSessionId, ROOT_BRANCH, rawId);
      const body = parseJson(row?.['body']);
      const data = body === null || !isObject(body['record']) ? null : (body['record'] as Json)['event'];
      const eventData = data !== null && isObject((data as Json)['data']) ? (data as Json)['data'] as Json : null;
      if (eventData !== null) {
        text = projection === 'user'
          ? textBlocks(isObject(eventData['user']) ? (eventData['user'] as Json)['content'] : null)
          : injectedText(eventData['blocks']).text;
      }
    } else if (projection === 'message' || projection === 'thinking') {
      const rows = db.prepare(
        "SELECT body FROM timeline_events WHERE session_id = ? AND branch_id = ? AND kind = ? AND json_extract(body, '$.request_id') = ?",
      ).all(identity.rawSessionId, ROOT_BRANCH, projection === 'message' ? 'step/text' : 'step/thinking', rawId);
      const logical = new Map<string, number>();
      if (hasTable(db, 'timeline_output_ids')) {
        for (const row of db.prepare('SELECT event_id, logical_sequence FROM timeline_output_ids WHERE session_id = ?').all(identity.rawSessionId)) {
          const eventId = str(row['event_id']);
          const logicalSequence = num(row['logical_sequence']);
          if (eventId !== null && logicalSequence !== null) logical.set(eventId, logicalSequence);
        }
      }
      const parts: { order: number; text: string }[] = [];
      for (const row of rows) {
        const body = parseJson(row['body']);
        if (body === null || !Array.isArray(body['records'])) continue;
        for (const entry of body['records'] as unknown[]) {
          const event = isObject(entry) && isObject((entry as Json)['event']) ? (entry as Json)['event'] as Json : null;
          if (event === null || !isObject(event['data'])) continue;
          const sequence = typeof event['sequence'] === 'number' ? event['sequence'] as number : 0;
          const eventId = str(event['id']);
          parts.push({
            order: (eventId !== null ? logical.get(eventId) : null) ?? sequence,
            text: deltaText(event['data'] as Json),
          });
        }
      }
      const joined = parts.sort((left, right) => left.order - right.order).map(part => part.text).join('');
      text = joined.length > 0 ? joined : null;
    }
    if (text === null) return null;
    return { text, totalLength: text.length, hasMore: false, messageText: text };
  } catch {
    return null;
  } finally {
    db.close();
  }
}

// ---- adapter --------------------------------------------------------------

function samePath(left: string, right: string): boolean {
  const a = normalize(left);
  const b = normalize(right);
  return process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
}

export function createDimcodeProvider({
  rootDir,
  sourceRoots: configuredSourceRoots,
  homeDir = homedir(),
  openDatabase,
}: {
  rootDir?: string;
  /** Automatic channel homes; ignored when `rootDir` names an explicit root. */
  sourceRoots?: readonly string[];
  homeDir?: string;
  openDatabase?: DimcodeDatabaseOpener;
} = {}): ProviderAdapter {
  const usesRootSet = configuredSourceRoots !== undefined || rootDir === undefined || rootDir.trim().length === 0;
  const sourceRoots = configuredSourceRoots !== undefined
    ? [...configuredSourceRoots]
    : usesRootSet
      ? defaultDimcodeRoots({ homeDir })
      : [expandRoot(rootDir!, homeDir)];
  const descriptorRoot = sourceRoots[0]!;
  const storePaths = sourceRoots.map(storePathFor);
  const stores = new Set(storePaths);

  return {
    name,
    descriptor: {
      id: name,
      name: 'DimAgent',
      vendor: 'ArcShips',
      defaultRoot: descriptorRoot,
      // DimAgent's primary green, oklch(0.6 0.138 150).
      color: '#349651',
    },
    indexVersionMarker: DIMCODE_CANONICAL_TRANSCRIPT_MARKER,
    watchHints(key: string): readonly string[] {
      const identity = parseSessionPath(key);
      return identity !== null && stores.has(identity.dbPath) ? [identity.dbPath, `${identity.dbPath}-wal`] : [];
    },
    watchTargets(configuredRoot: string): WatchTarget[] {
      // The automatic set covers every installed channel home; an explicit root
      // (or an explicit setting) narrows it to that one root.
      const targetRoots = usesRootSet && samePath(configuredRoot, descriptorRoot)
        ? sourceRoots
        : [expandRoot(configuredRoot.trim().length > 0 ? configuredRoot : descriptorRoot, homeDir)];
      // `-shm` is deliberately absent: SQLite rewrites it on every read, so
      // declaring it would only produce events that carry no new rows.
      return targetRoots.flatMap(root => {
        const store = storePathFor(root);
        return [
          { kind: 'file' as const, path: store },
          { kind: 'file' as const, path: `${store}-wal` },
        ];
      });
    },
    discover(ctx: DiscoverContext): IndexUnit[] {
      return storePaths.flatMap(dbPath => discoverAt(dbPath, ctx, openDatabase));
    },
    parse: createParse(openDatabase),
    raw: (input: RawLookup): RawRecord | null => rawDimcode(input, openDatabase),
  };
}