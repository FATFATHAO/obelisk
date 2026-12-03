// Copyright (C) 2026 tommy0103 and contributors.
// SPDX-License-Identifier: AGPL-3.0-only

import { realpathSync } from 'node:fs';
import { join } from 'node:path';

import { canonicalRootPath, createClaudeProvider } from './claude.ts';
import { createCodexProvider } from './codex.ts';
import { createCodexHostAntigravityProvider } from './codexhost-antigravity.ts';
import { createCopilotProvider, type CopilotChronicleOpener } from './copilot.ts';
import { createDeepseekProvider, deepseekSessionsRoot } from './deepseek.ts';
import { createDevinProvider, type DevinDatabaseOpener } from './devin.ts';
import { createDsbotProvider, dsbotSessionsRoot } from './dsbot.ts';
import { createHermesProvider, type HermesStoreOpener } from './hermes.ts';
import { createKimiProvider } from './kimi.ts';
import { createKiroProvider, type KiroDatabaseOpener } from './kiro.ts';
import { createOmpProvider } from './omp.ts';
import { createOpencodeProvider, type OpencodeDatabaseOpener } from './opencode.ts';
import { createPiProvider } from './pi.ts';
import { createZcodeProvider, type ZcodeDatabaseOpener } from './zcode.ts';
import { createProviderRegistry, type ProviderRegistry } from './registry.ts';

export type BuiltinProviderRoots = Readonly<Record<string, string | undefined>>;

// Overlapping roots would index the same session files under two sources. The
// guard is only a safety net: distinct defaults already cover both installments.
function samePhysicalRoot(left: string, right: string): boolean {
  const resolveRoot = (path: string): string => {
    try {
      return realpathSync(path);
    } catch {
      return canonicalRootPath(path);
    }
  };
  const a = resolveRoot(left);
  const b = resolveRoot(right);
  return process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
}

export function createBuiltinProviderRegistry(
  roots: BuiltinProviderRoots = {},
  {
    homeDir,
    cwd,
    copilotUserDataRoots,
    claudeSourceRoots,
    claudeDefaultRoot,
    openCopilotChronicle,
    openHermesStore,
    openZcodeDatabase,
    openKiroDatabase,
    openOpencodeDatabase,
    openDevinDatabase,
  }: {
    homeDir?: string;
    cwd?: string;
    copilotUserDataRoots?: readonly string[];
    claudeSourceRoots?: readonly string[];
    claudeDefaultRoot?: string;
    openCopilotChronicle?: CopilotChronicleOpener;
    openHermesStore?: HermesStoreOpener;
    openZcodeDatabase?: ZcodeDatabaseOpener;
    openKiroDatabase?: KiroDatabaseOpener;
    openOpencodeDatabase?: OpencodeDatabaseOpener;
    openDevinDatabase?: DevinDatabaseOpener;
  } = {},
): ProviderRegistry {
  const fallbackClaudeDefault = homeDir ? join(homeDir, '.claude') : undefined;
  const claudeRootDir = claudeSourceRoots !== undefined
    ? (claudeDefaultRoot ?? fallbackClaudeDefault ?? roots['claude'])
    : (roots['claude'] ?? claudeDefaultRoot ?? fallbackClaudeDefault);
  const dsbotSharesDeepseekRoot = samePhysicalRoot(
    roots['dsbot'] ?? dsbotSessionsRoot({ homeDir }),
    roots['deepseek'] ?? deepseekSessionsRoot(),
  );
  return createProviderRegistry([
    createClaudeProvider({
      rootDir: claudeRootDir,
      sourceRoots: claudeSourceRoots,
    }),
    createCodexProvider({ rootDir: roots['codex'] }),
    createCodexHostAntigravityProvider({ rootDir: roots['codexhost-antigravity'] }),
    createCopilotProvider({ rootDir: roots['copilot'], userDataRoots: copilotUserDataRoots, openChronicle: openCopilotChronicle }),
    createDeepseekProvider({ rootDir: roots['deepseek'] }),
    createDevinProvider({ rootDir: roots['devin'], homeDir, openDatabase: openDevinDatabase }),
    ...(dsbotSharesDeepseekRoot ? [] : [createDsbotProvider({ rootDir: roots['dsbot'], homeDir })]),
    createHermesProvider({ rootDir: roots['hermes'], openStore: openHermesStore }),
    createKimiProvider({ rootDir: roots['kimi'] }),
    createKiroProvider({ rootDir: roots['kiro'], openDatabase: openKiroDatabase }),
    createOmpProvider({ rootDir: roots['omp'] }),
    createOpencodeProvider({ rootDir: roots['opencode'], homeDir, openDatabase: openOpencodeDatabase }),
    createPiProvider({ rootDir: roots['pi'], cwd }),
    createZcodeProvider({ rootDir: roots['zcode'], openDatabase: openZcodeDatabase }),
  ]);
}
