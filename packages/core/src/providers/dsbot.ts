// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// DS Bot (Fei2411) writes the same DSH v4 session files as the DeepSeek
// Harness. The shared parser already admits its bot relays as conversation,
// so this provider only adds the standalone root and its own id namespace.

import { homedir } from 'node:os';
import { join } from 'node:path';

import { createDshFamilyProvider, type DshFamilyConfig } from './deepseek.ts';
import type { ProviderAdapter } from './types.ts';

const DSBOT_FAMILY_CONFIG: DshFamilyConfig = {
  source: 'dsbot',
  displayName: 'DS Bot',
  vendor: 'Fei2411',
  color: '#4d6bfe',
  indexVersionMarker: '__dsbot_canonical_transcript_v1__',
  scopeDomain: 'dsbot-cwd-v1',
};

export function dsbotSessionsRoot({ homeDir = homedir() }: { homeDir?: string } = {}): string {
  return join(homeDir, '.ds-bot', 'sessions');
}

export function createDsbotProvider({ rootDir, homeDir = homedir() }: {
  rootDir?: string;
  homeDir?: string;
} = {}): ProviderAdapter {
  return createDshFamilyProvider({
    rootDir: rootDir ?? dsbotSessionsRoot({ homeDir }),
    config: DSBOT_FAMILY_CONFIG,
  });
}
