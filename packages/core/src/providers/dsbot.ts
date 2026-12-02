// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

// DS Bot (Fei2411) writes the same DSH v4 session files as the DeepSeek
// Harness. Its human and group messages are bot relays, so its family admits
// those rows while the DeepSeek Harness keeps them as hidden context.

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
  relayBotMessagesVisible: true,
};

export function createDsbotProvider({ rootDir = join(homedir(), '.ds-bot', 'sessions') }: {
  rootDir?: string;
} = {}): ProviderAdapter {
  return createDshFamilyProvider({ rootDir, config: DSBOT_FAMILY_CONFIG });
}
