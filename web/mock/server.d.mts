// Type declarations for the plain-JS mock API so TypeScript tests can import it.
import type { Server } from 'node:http';

export interface MockDatasetInfo {
  nowUs: number;
  logs: unknown[];
  traces: unknown[];
  apps: Array<{ id: string; name: string; [key: string]: unknown }>;
  appServices: Map<string, string[]>;
}

export interface MockServer {
  data: MockDatasetInfo;
  server: Server;
  url: string;
  listen(port?: number, host?: string): Promise<{ port: number; url: string }>;
  close(): Promise<void>;
}

export function createMockServer(opts?: { seed?: number; nowUs?: number }): MockServer;
