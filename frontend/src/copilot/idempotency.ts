export interface BeginSubmissionResult {
  operationId: string;
  isRetry: boolean;
}

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

interface PendingEntry {
  operationId: string;
  createdAtMs: number;
}

const PENDING_OPS_STORAGE_KEY = 'aiops_copilot_pending_ops_v1';
const PENDING_OPS_TTL_MS = 15 * 60 * 1000;

function generateOperationId(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return `op-${globalThis.crypto.randomUUID()}`;
  }
  return `op-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

/**
 * Fast non-cryptographic FNV-1a dual-lane hash for local dedup keying.
 * Ensures raw user message text / PII NEVER enters browser localStorage.
 */
function hashContentFingerprint(content: string): string {
  const norm = content.trim();
  let h1 = 0x811c9dc5;
  let h2 = 0x01000193;
  for (let i = 0; i < norm.length; i += 1) {
    const code = norm.charCodeAt(i);
    h1 ^= code;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= code + i;
    h2 = Math.imul(h2, 0x85ebca6b);
  }
  return `${(h1 >>> 0).toString(16).padStart(8, '0')}${(h2 >>> 0).toString(16).padStart(8, '0')}_${norm.length}`;
}

function getDefaultStorage(): StorageLike | null {
  try {
    if (typeof window !== 'undefined' && window.localStorage) {
      return window.localStorage;
    }
  } catch {
    return null;
  }
  return null;
}

/**
 * Synchronous frontend submission deduplicator and operation_id manager.
 *
 * - Prevents same-frame double clicks synchronously (unlike React async state).
 * - Retains exact same `operation_id` across retries after network drops, timeouts,
 *   502/503/504, or HTTP 409 OPERATION_IN_PROGRESS / OPERATION_UNCERTAIN responses.
 * - Supports `rebindScope()` so `__new__` -> real `conversationId` preserves the exact
 *   same `operation_id`.
 * - Optionally persists hashed fingerprints (ZERO tokens, ZERO raw message text/PII)
 *   so browser refresh, close/reopen, and multi-tab retries reuse the same `operation_id`.
 */
export class SubmitDeduplicator {
  private locked = false;
  private activeOpId: string | null = null;
  private pendingByKey = new Map<string, PendingEntry>();
  private readonly storage: StorageLike | null;

  constructor(storage?: StorageLike | null) {
    this.storage = storage === undefined ? getDefaultStorage() : storage;
    this.loadFromStorage();
  }

  private makeKey(convScope: string, content: string): string {
    return `${convScope}::${hashContentFingerprint(content)}`;
  }

  private pruneExpired(): void {
    const now = Date.now();
    for (const [k, entry] of this.pendingByKey.entries()) {
      if (now - entry.createdAtMs > PENDING_OPS_TTL_MS) {
        this.pendingByKey.delete(k);
      }
    }
  }

  private loadFromStorage(): void {
    if (!this.storage) return;
    try {
      const raw = this.storage.getItem(PENDING_OPS_STORAGE_KEY);
      if (!raw) return;
      const parsed = JSON.parse(raw) as Record<string, PendingEntry>;
      if (!parsed || typeof parsed !== 'object') return;
      const now = Date.now();
      for (const [k, v] of Object.entries(parsed)) {
        if (
          v &&
          typeof v.operationId === 'string' &&
          typeof v.createdAtMs === 'number' &&
          now - v.createdAtMs <= PENDING_OPS_TTL_MS
        ) {
          this.pendingByKey.set(k, v);
        }
      }
    } catch {
      // Ignore corrupt storage entries safely
    }
  }

  private persistToStorage(): void {
    if (!this.storage) return;
    try {
      this.pruneExpired();
      if (this.pendingByKey.size === 0) {
        this.storage.removeItem(PENDING_OPS_STORAGE_KEY);
        return;
      }
      const obj: Record<string, PendingEntry> = {};
      for (const [k, v] of this.pendingByKey.entries()) {
        obj[k] = v;
      }
      this.storage.setItem(PENDING_OPS_STORAGE_KEY, JSON.stringify(obj));
    } catch {
      // Ignore quota/security storage errors gracefully
    }
  }

  isLocked(): boolean {
    return this.locked;
  }

  getPendingOperationId(convScope: string, content: string): string | null {
    this.loadFromStorage();
    this.pruneExpired();
    return this.pendingByKey.get(this.makeKey(convScope, content))?.operationId ?? null;
  }

  begin(convScope: string, content: string): BeginSubmissionResult | null {
    if (this.locked) {
      return null;
    }
    this.loadFromStorage();
    this.pruneExpired();
    const key = this.makeKey(convScope, content);
    const existing = this.pendingByKey.get(key);
    const operationId = existing?.operationId ?? generateOperationId();
    this.locked = true;
    this.activeOpId = operationId;
    this.pendingByKey.set(key, {
      operationId,
      createdAtMs: existing?.createdAtMs ?? Date.now(),
    });
    this.persistToStorage();
    return { operationId, isRetry: existing !== undefined };
  }

  /**
   * Rebind an in-flight/pending `__new__` operation_id to its newly created real conversationId
   * so retries after lost send responses keep the exact same idempotency key.
   */
  rebindScope(operationId: string, nextConvScope: string, content: string): void {
    const nextKey = this.makeKey(nextConvScope, content);
    let createdAtMs = Date.now();
    for (const [k, v] of this.pendingByKey.entries()) {
      if (v.operationId === operationId) {
        createdAtMs = v.createdAtMs;
        if (k !== nextKey) {
          this.pendingByKey.delete(k);
        }
      }
    }
    this.pendingByKey.set(nextKey, { operationId, createdAtMs });
    this.persistToStorage();
  }

  end(operationId: string, opts: { retainForRetry: boolean }): void {
    if (this.activeOpId === operationId) {
      this.locked = false;
      this.activeOpId = null;
    }
    if (!opts.retainForRetry) {
      for (const [key, val] of this.pendingByKey.entries()) {
        if (val.operationId === operationId) {
          this.pendingByKey.delete(key);
        }
      }
      this.persistToStorage();
    }
  }

  reset(): void {
    this.locked = false;
    this.activeOpId = null;
    this.pendingByKey.clear();
    if (this.storage) {
      try {
        this.storage.removeItem(PENDING_OPS_STORAGE_KEY);
      } catch {
        // Ignore
      }
    }
  }
}
