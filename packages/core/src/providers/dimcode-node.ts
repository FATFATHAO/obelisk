// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

import { DatabaseSync } from 'node:sqlite';

import type { DimcodeDatabaseOpener } from './dimcode.ts';

/** CLI-side read-only DimAgent store opener; Electron injects better-sqlite3 instead. */
export const openDimcodeStoreWithNodeSqlite: DimcodeDatabaseOpener = path => new DatabaseSync(path, {
  readOnly: true,
  timeout: 500,
});