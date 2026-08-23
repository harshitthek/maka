
/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import type { StoredMessage } from '@maka/core/session.js';
import {
  ExternalSessionAdapter,
  ExternalSessionSummary,
  ExternalMakaSession,
  ExternalSessionQuery,
  normalizeExternalSessionQueryText,
  externalSessionMatchesQuery,
  sameExternalSessionPath,
} from '@maka/core/external-session';
import { promises as fs } from 'node:fs';
import { join, resolve, relative } from 'node:path';

export interface OpencodeSessionAdapterOptions {
  root: string;
}

export class OpencodeSessionAdapter implements ExternalSessionAdapter {
  readonly id = 'opencode';

  constructor(private readonly options: OpencodeSessionAdapterOptions = { root: '' }) {
    if (!options.root) {
      throw new Error('OpencodeSessionAdapter requires a root path');
    }
  }

  async detect(): Promise<boolean> {
    try {
      // Check for the existence of a typical opencode storage directory
      // This is a heuristic and might need refinement based on actual opencode installations
      const oldLayoutPath = join(this.options.root, 'storage', 'session', 'info');
      const newLayoutPath = join(this.options.root, 'session');
      const [oldLayoutExists, newLayoutExists] = await Promise.all([
        fs.stat(oldLayoutPath).then(stat => stat.isDirectory()).catch(() => false),
        fs.stat(newLayoutPath).then(stat => stat.isDirectory()).catch(() => false),
      ]);
      return oldLayoutExists || newLayoutExists;
    } catch (error) {
      console.error('Error detecting opencode sessions:', error);
      return false;
    }
  }

  async listSessions(query?: ExternalSessionQuery): Promise<readonly ExternalSessionSummary[]> {
    const sessions: ExternalSessionSummary[] = [];
    const rootPath = resolve(this.options.root);

    // Helper to read session info from a given path
    const readSessionInfo = async (infoPath: string, sessionId: string, projectCwd: string): Promise<ExternalSessionSummary | undefined> => {
      try {
        const content = await fs.readFile(infoPath, 'utf-8');
        const info = JSON.parse(content);
        // Basic validation and mapping
        if (info.id === sessionId && info.name) {
          const summary: ExternalSessionSummary = {
            id: sessionId,
            name: info.name,
            cwd: projectCwd, // opencode stores project-relative paths, so we use the projectCwd
            createdAt: info.time?.start,
            updatedAt: info.time?.end,
            archived: info.archived || false,
          };
          return summary;
        }
      } catch (error) {
        console.warn(`Failed to read or parse session info at ${infoPath}:`, error);
      }
      return undefined;
    };

    // Try old layout first
    const oldLayoutInfoPath = join(rootPath, 'storage', 'session', 'info');
    try {
      const sessionInfoFiles = await fs.readdir(oldLayoutInfoPath);
      for (const file of sessionInfoFiles) {
        if (file.endsWith('.json')) {
          const sessionId = file.slice(0, -5); // Remove .json
          const infoPath = join(oldLayoutInfoPath, file);
          const summary = await readSessionInfo(infoPath, sessionId, ''); // Old layout doesn't have explicit project CWD in path
          if (summary && externalSessionMatchesQuery(summary, query)) {
            sessions.push(summary);
          }
        }
      }
    } catch (error) {
      // Directory might not exist, or other read error. Continue to new layout.
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        console.warn('Error listing sessions in old opencode layout:', error);
      }
    }

    // Try new layout
    const newLayoutSessionPath = join(rootPath, 'session');
    try {
      const projectDirs = await fs.readdir(newLayoutSessionPath);
      for (const projectDir of projectDirs) {
        const projectPath = join(newLayoutSessionPath, projectDir);
        const stat = await fs.stat(projectPath);
        if (stat.isDirectory()) {
          const sessionFiles = await fs.readdir(projectPath);
          for (const file of sessionFiles) {
            if (file.endsWith('.json')) {
              const sessionId = file.slice(0, -5); // Remove .json
              const infoPath = join(projectPath, file);
              const summary = await readSessionInfo(infoPath, sessionId, projectDir); // Project directory is the CWD
              if (summary && externalSessionMatchesQuery(summary, query)) {
                sessions.push(summary);
              }
            }
          }
        }
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        console.warn('Error listing sessions in new opencode layout:', error);
      }
    }

    return sessions;
  }

  async readSession(sessionId: string): Promise<ExternalMakaSession> {
    const rootPath = resolve(this.options.root);

    // Determine layout and paths
    let sessionInfoPath: string | undefined;
    let messageDirPath: string | undefined;
    let partDirPath: string | undefined;
    let projectCwd = '';

    // Check new layout first
    const newLayoutSessionInfoPath = join(rootPath, 'session');
    try {
      const projectDirs = await fs.readdir(newLayoutSessionInfoPath);
      for (const projectDir of projectDirs) {
        const potentialInfoPath = join(newLayoutSessionInfoPath, projectDir, `${sessionId}.json`);
        try {
          await fs.access(potentialInfoPath); // Check if file exists
          sessionInfoPath = potentialInfoPath;
          messageDirPath = join(rootPath, 'message', sessionId);
          partDirPath = join(rootPath, 'part'); // Part path is relative to root, then messageId, then partId
          projectCwd = projectDir;
          break;
        } catch (e) {
          // File not found, continue searching
        }
      }
    } catch (e) {
      // Directory not found, or other error.
    }

    // If not found in new layout, check old layout
    if (!sessionInfoPath) {
      const oldLayoutInfoPath = join(rootPath, 'storage', 'session', 'info', `${sessionId}.json`);
      try {
        await fs.access(oldLayoutInfoPath);
        sessionInfoPath = oldLayoutInfoPath;
        messageDirPath = join(rootPath, 'storage', 'session', 'message', sessionId);
        partDirPath = join(rootPath, 'storage', 'session', 'part'); // Part path is relative to root, then sessionId, then messageId, then partId
        projectCwd = ''; // Old layout doesn't have explicit project CWD in path
      } catch (e) {
        // File not found
      }
    }

    if (!sessionInfoPath || !messageDirPath || !partDirPath) {
      throw new Error(`Opencode session not found: ${sessionId}`);
    }

    const sessionInfoContent = await fs.readFile(sessionInfoPath, 'utf-8');
    const sessionInfo = JSON.parse(sessionInfoContent);

    const messages: StoredMessage[] = [];
    const messageFiles = await fs.readdir(messageDirPath);

    for (const messageFile of messageFiles) {
      if (messageFile.endsWith('.json')) {
        const messageId = messageFile.slice(0, -5);
        const messagePath = join(messageDirPath, messageFile);
        const messageContent = await fs.readFile(messagePath, 'utf-8');
        const message = JSON.parse(messageContent);

        const parts: any[] = []; // Store raw parts for now
        const messagePartDirPath = join(partDirPath, sessionId, messageId);
        try {
          const partFiles = await fs.readdir(messagePartDirPath);
          for (const partFile of partFiles) {
            if (partFile.endsWith('.json')) {
              const partPath = join(messagePartDirPath, partFile);
              const partContent = await fs.readFile(partPath, 'utf-8');
              parts.push(JSON.parse(partContent));
            }
          }
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== 'ENOENT') {
            console.warn(`Error reading parts for message ${messageId}:`, e);
          }
        }

        // Map opencode message and parts to StoredMessage
        // This is a simplified mapping and needs to be refined based on actual opencode data
        // and the requirements for StoredMessage.
        const storedMessage: StoredMessage = {
          id: message.id,
          turn: message.turn, // Assuming opencode message has a 'turn' field
          speaker: message.speaker, // Assuming opencode message has a 'speaker' field
          // For now, combine all text parts into a single text content.
          // This will need more sophisticated handling for different part types.
          text: parts.filter(p => p.type === 'text').map(p => p.text).join('\n'),
          annotations: [], // No direct mapping for now
          // Assuming 'time.end' from text parts or 'step-finish' for turn_state
          // This is the part that needs verification against real data.
          // For now, we'll assume a 'recorded' state if time.end is present.
          turn_state: parts.some(p => p.time?.end || p.type === 'step-finish') ? 'recorded' : 'started',
          // If opencode provides a timestamp for the message itself, use that.
          // Otherwise, we might need to derive it from parts.
          recorded_at: message.time?.start || parts.find(p => p.time?.start)?.time.start,
        };
        messages.push(storedMessage);
      }
    }

    // Sort messages by their recorded_at or a derived order if not available
    messages.sort((a, b) => (a.recorded_at || 0) - (b.recorded_at || 0));


    return {
      sourceSessionId: sessionId,
      metadata: {
        name: sessionInfo.name,
        cwd: projectCwd,
      },
      messages,
    };
  }
}
