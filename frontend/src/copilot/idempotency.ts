export interface BeginSubmissionResult {
  operationId: string;
  isRetry: boolean;
}

export interface ExplicitCreateLease {
  createKey: string;
  isRetry: boolean;
}

export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export interface LockManagerLike {
  request<T>(name: string, callback: () => Promise<T> | T): Promise<T>;
}

export interface SubmitDeduplicatorOptions {
  /**
   * Verified actor identity scope (e.g. from `buildActorScope(actorInfo, activeRole)`).
   * - `null`: unverified identity; NEVER writes to shared `localStorage` (falls back to
   *   tab-local `sessionStorage` or memory-only).
   * - `undefined`: backwards-compatible default `'default'` for isolated unit tests.
   */
  actorScope?: string | null;
  tabId?: string;
  locks?: LockManagerLike | null;
  fallbackStorage?: StorageLike | null;
}

interface PendingEntry {
  operationId: string;
  createdAtMs: number;
  ownerTabId?: string;
}

interface ExplicitCreateEntry {
  createKey: string;
  createdAtMs: number;
}

const PENDING_OP_STORAGE_PREFIX = 'aiops_copilot_op_v2:';
const EXPLICIT_CREATE_STORAGE_PREFIX = 'aiops_copilot_new_conv_v2:';
const PENDING_OPS_TTL_MS = 15 * 60 * 1000;

function generateOperationId(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return `op-${globalThis.crypto.randomUUID()}`;
  }
  return `op-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

/**
 * Fast non-cryptographic FNV-1a dual-lane hash for local dedup keying.
 * Ensures raw user message text, PII, and raw actor_id NEVER enter browser localStorage.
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

export function buildActorScope(
  actorInfo: { actor_id?: string | null; role?: string | null; team_id?: string | null } | null | undefined,
  activeRole?: string
): string | null {
  const actorId = actorInfo?.actor_id?.trim() ?? '';
  if (!actorId) return null;
  const teamId = actorInfo?.team_id?.trim() ?? '';
  const role = actorInfo?.role?.trim() ?? activeRole?.trim() ?? '';
  return `${actorId}::${teamId}::${role}`;
}

function getDefaultLocalStorage(): StorageLike | null {
  try {
    if (typeof window !== 'undefined' && window.localStorage) {
      return window.localStorage;
    }
  } catch {
    return null;
  }
  return null;
}

function getDefaultSessionStorage(): StorageLike | null {
  try {
    if (typeof window !== 'undefined' && window.sessionStorage) {
      return window.sessionStorage;
    }
  } catch {
    return null;
  }
  return null;
}

function getDefaultLocks(): LockManagerLike | null {
  try {
    if (typeof navigator !== 'undefined' && navigator.locks && typeof navigator.locks.request === 'function') {
      return navigator.locks as unknown as LockManagerLike;
    }
  } catch {
    return null;
  }
  return null;
}

function makeStorageKey(convScope: string, content: string, actorScope: string | null): string {
  const actorHash = hashContentFingerprint(actorScope ?? '__tab_unverified__');
  const contentHash = hashContentFingerprint(content);
  return `${PENDING_OP_STORAGE_PREFIX}${actorHash}:${encodeURIComponent(convScope)}:${contentHash}`;
}

function readSingleEntry(storage: StorageLike | null, storageKey: string): PendingEntry | null {
  if (!storage) return null;
  try {
    const raw = storage.getItem(storageKey);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as PendingEntry;
    if (
      !parsed ||
      typeof parsed !== 'object' ||
      typeof parsed.operationId !== 'string' ||
      typeof parsed.createdAtMs !== 'number'
    ) {
      storage.removeItem(storageKey);
      return null;
    }
    if (Date.now() - parsed.createdAtMs > PENDING_OPS_TTL_MS) {
      storage.removeItem(storageKey);
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}

function writeSingleEntry(storage: StorageLike | null, storageKey: string, entry: PendingEntry): void {
  if (!storage) return;
  try {
    storage.setItem(storageKey, JSON.stringify(entry));
  } catch {
    // Ignore quota/security storage errors gracefully
  }
}

function removeEntryIfMatches(
  storage: StorageLike | null,
  storageKey: string,
  expectedOperationId: string
): void {
  if (!storage) return;
  try {
    const raw = storage.getItem(storageKey);
    if (!raw) return;
    const parsed = JSON.parse(raw) as PendingEntry;
    if (parsed && parsed.operationId === expectedOperationId) {
      storage.removeItem(storageKey);
    }
  } catch {
    // Never blindly delete another tab's entry on corrupt read race
  }
}

/**
 * Per-entry isolated frontend submission deduplicator and operation_id manager (A-01).
 *
 * - Prevents same-frame double clicks synchronously (unlike React async state).
 * - Stores each pending operation under its own isolated key scoped by hashed
 *   verified actor identity + conversation scope + hashed content fingerprint.
 * - Never performs whole-table overwrite or key wipe; deletion is compare-and-remove
 *   against the target `operationId`.
 * - Coordinates cross-tab claims atomically via Web Locks when available, with clean
 *   fallback + `storage` event synchronization.
 * - Never stores raw Bearer tokens, raw message text, PII, or raw actor_id.
 */
export class SubmitDeduplicator {
  private locked = false;
  private activeOpId: string | null = null;
  private actorScope: string | null;
  private readonly tabId: string;
  private readonly storage: StorageLike | null;
  private readonly fallbackStorage: StorageLike | null;
  private readonly locks: LockManagerLike | null;
  private pendingByKey = new Map<string, PendingEntry>();
  private keyStorageByOpId = new Map<string, Array<{ key: string; storage: StorageLike | null }>>();

  constructor(storage?: StorageLike | null, options?: SubmitDeduplicatorOptions) {
    this.storage = storage === undefined ? getDefaultLocalStorage() : storage;
    this.fallbackStorage =
      options?.fallbackStorage === undefined
        ? storage === undefined
          ? getDefaultSessionStorage()
          : null
        : options.fallbackStorage;
    this.actorScope = options?.actorScope === undefined ? 'default' : options.actorScope;
    this.tabId = options?.tabId ?? generateOperationId();
    this.locks = options?.locks === undefined ? getDefaultLocks() : options.locks;
  }

  setActorScope(scope: string | null): void {
    this.actorScope = scope;
  }

  private resolveActorScope(actorScopeOverride?: string | null): string | null {
    return actorScopeOverride === undefined ? this.actorScope : actorScopeOverride;
  }

  private resolveStorage(actorScope: string | null): StorageLike | null {
    if (actorScope === null) {
      // Unverified actor: NEVER share pending credentials via localStorage across accounts
      return this.fallbackStorage;
    }
    return this.storage;
  }

  private trackKeyForOp(operationId: string, key: string, storage: StorageLike | null): void {
    const existing = this.keyStorageByOpId.get(operationId) ?? [];
    if (!existing.some((item) => item.key === key && item.storage === storage)) {
      existing.push({ key, storage });
      this.keyStorageByOpId.set(operationId, existing);
    }
  }

  private readEffectiveEntry(storage: StorageLike | null, key: string): PendingEntry | null {
    const fromStorage = readSingleEntry(storage, key);
    if (fromStorage) {
      this.pendingByKey.set(key, fromStorage);
      return fromStorage;
    }
    if (storage) {
      // Authoritative storage has no valid entry for this key
      this.pendingByKey.delete(key);
      return null;
    }
    const inMem = this.pendingByKey.get(key) ?? null;
    if (inMem && Date.now() - inMem.createdAtMs > PENDING_OPS_TTL_MS) {
      this.pendingByKey.delete(key);
      return null;
    }
    return inMem;
  }

  private executeClaim(
    convScope: string,
    content: string,
    actorScope: string | null
  ): BeginSubmissionResult {
    const storage = this.resolveStorage(actorScope);
    const key = makeStorageKey(convScope, content, actorScope);
    const existing = this.readEffectiveEntry(storage, key);
    const operationId = existing?.operationId ?? generateOperationId();
    const entry: PendingEntry = {
      operationId,
      createdAtMs: existing?.createdAtMs ?? Date.now(),
      ownerTabId: existing?.ownerTabId ?? this.tabId,
    };
    this.activeOpId = operationId;
    this.pendingByKey.set(key, entry);
    this.trackKeyForOp(operationId, key, storage);
    writeSingleEntry(storage, key, entry);
    return { operationId, isRetry: existing !== null };
  }

  isLocked(): boolean {
    return this.locked;
  }

  getPendingOperationId(
    convScope: string,
    content: string,
    actorScopeOverride?: string | null
  ): string | null {
    const actorScope = this.resolveActorScope(actorScopeOverride);
    const storage = this.resolveStorage(actorScope);
    const key = makeStorageKey(convScope, content, actorScope);
    return this.readEffectiveEntry(storage, key)?.operationId ?? null;
  }

  begin(
    convScope: string,
    content: string,
    actorScopeOverride?: string | null
  ): BeginSubmissionResult | null {
    if (this.locked) {
      return null;
    }
    this.locked = true;
    const actorScope = this.resolveActorScope(actorScopeOverride);
    try {
      return this.executeClaim(convScope, content, actorScope);
    } catch (err) {
      this.locked = false;
      this.activeOpId = null;
      throw err;
    }
  }

  /**
   * Same synchronous frame lock as `begin()`, plus cross-tab atomic read-check-write
   * coordinated via Web Locks API when available.
   */
  async beginCoordinated(
    convScope: string,
    content: string,
    actorScopeOverride?: string | null
  ): Promise<BeginSubmissionResult | null> {
    if (this.locked) {
      return null;
    }
    this.locked = true;
    const actorScope = this.resolveActorScope(actorScopeOverride);
    const key = makeStorageKey(convScope, content, actorScope);
    try {
      if (this.locks) {
        return await this.locks.request(`lock:${key}`, () =>
          this.executeClaim(convScope, content, actorScope)
        );
      }
      return this.executeClaim(convScope, content, actorScope);
    } catch (err) {
      this.locked = false;
      this.activeOpId = null;
      throw err;
    }
  }

  /**
   * Rebind an in-flight/pending `__new__` operation_id to its newly created real conversationId
   * using per-entry write + compare-and-remove (never touching unrelated tabs' entries).
   */
  rebindScope(
    operationId: string,
    nextConvScope: string,
    content: string,
    actorScopeOverride?: string | null
  ): void {
    const actorScope = this.resolveActorScope(actorScopeOverride);
    const storage = this.resolveStorage(actorScope);
    const nextKey = makeStorageKey(nextConvScope, content, actorScope);
    const tracked = this.keyStorageByOpId.get(operationId) ?? [];

    let createdAtMs = Date.now();
    let ownerTabId = this.tabId;
    for (const item of tracked) {
      const prevEntry = this.pendingByKey.get(item.key);
      if (prevEntry && prevEntry.operationId === operationId) {
        createdAtMs = prevEntry.createdAtMs;
        if (prevEntry.ownerTabId) ownerTabId = prevEntry.ownerTabId;
      }
    }

    const nextEntry: PendingEntry = { operationId, createdAtMs, ownerTabId };
    this.pendingByKey.set(nextKey, nextEntry);
    writeSingleEntry(storage, nextKey, nextEntry);

    for (const item of tracked) {
      if (item.key !== nextKey || item.storage !== storage) {
        this.pendingByKey.delete(item.key);
        removeEntryIfMatches(item.storage, item.key, operationId);
      }
    }
    this.keyStorageByOpId.set(operationId, [{ key: nextKey, storage }]);
  }

  end(operationId: string, opts: { retainForRetry: boolean }): void {
    if (this.activeOpId === operationId) {
      this.locked = false;
      this.activeOpId = null;
    }
    if (!opts.retainForRetry) {
      const tracked = this.keyStorageByOpId.get(operationId) ?? [];
      for (const item of tracked) {
        const mem = this.pendingByKey.get(item.key);
        if (mem && mem.operationId === operationId) {
          this.pendingByKey.delete(item.key);
        }
        removeEntryIfMatches(item.storage, item.key, operationId);
      }
      this.keyStorageByOpId.delete(operationId);
    }
  }

  syncFromStorageEvent(ev: { key: string | null; newValue: string | null }): void {
    if (!ev.key || !ev.key.startsWith(PENDING_OP_STORAGE_PREFIX)) return;
    if (ev.newValue === null) {
      this.pendingByKey.delete(ev.key);
      return;
    }
    try {
      const parsed = JSON.parse(ev.newValue) as PendingEntry;
      if (
        parsed &&
        typeof parsed.operationId === 'string' &&
        typeof parsed.createdAtMs === 'number' &&
        Date.now() - parsed.createdAtMs <= PENDING_OPS_TTL_MS
      ) {
        this.pendingByKey.set(ev.key, parsed);
      }
    } catch {
      // Ignore malformed external event
    }
  }

  reset(): void {
    this.locked = false;
    this.activeOpId = null;
    for (const [opId, tracked] of this.keyStorageByOpId.entries()) {
      for (const item of tracked) {
        removeEntryIfMatches(item.storage, item.key, opId);
      }
    }
    this.pendingByKey.clear();
    this.keyStorageByOpId.clear();
  }
}

/**
 * Tab-local idempotency key manager for explicit "New Conversation" clicks (A-01).
 *
 * Retains the exact `Idempotency-Key` across lost receipts / network drops / 502-504
 * retries, and clears it immediately after HTTP 201 success so the next explicit click
 * creates a brand-new conversation.
 */
export class ExplicitCreateIdempotency {
  private inFlight = false;
  private activeKey: string | null = null;
  private readonly actorScopeByKey = new Map<string, string | null>();
  private readonly storage: StorageLike | null;

  constructor(storage?: StorageLike | null) {
    this.storage = storage === undefined ? getDefaultSessionStorage() : storage;
  }

  private makeKey(actorScope: string | null): string {
    const actorHash = hashContentFingerprint(actorScope ?? '__tab_unverified__');
    return `${EXPLICIT_CREATE_STORAGE_PREFIX}${actorHash}`;
  }

  private readPending(storageKey: string): ExplicitCreateEntry | null {
    if (!this.storage) return null;
    try {
      const raw = this.storage.getItem(storageKey);
      if (!raw) return null;
      const parsed = JSON.parse(raw) as ExplicitCreateEntry;
      if (
        !parsed ||
        typeof parsed.createKey !== 'string' ||
        typeof parsed.createdAtMs !== 'number'
      ) {
        this.storage.removeItem(storageKey);
        return null;
      }
      if (Date.now() - parsed.createdAtMs > PENDING_OPS_TTL_MS) {
        this.storage.removeItem(storageKey);
        return null;
      }
      return parsed;
    } catch {
      return null;
    }
  }

  begin(actorScope: string | null): ExplicitCreateLease | null {
    if (this.inFlight) return null;
    this.inFlight = true;
    const storageKey = this.makeKey(actorScope);
    const existing = this.readPending(storageKey);
    const createKey = existing?.createKey ?? generateOperationId();
    const entry: ExplicitCreateEntry = {
      createKey,
      createdAtMs: existing?.createdAtMs ?? Date.now(),
    };
    this.activeKey = createKey;
    this.actorScopeByKey.set(createKey, actorScope);
    if (this.storage) {
      try {
        this.storage.setItem(storageKey, JSON.stringify(entry));
      } catch {
        // Ignore storage quota errors
      }
    }
    return { createKey, isRetry: existing !== null };
  }

  end(createKey: string, opts: { retainForRetry: boolean }): void {
    const actorScope = this.actorScopeByKey.get(createKey) ?? null;
    if (this.activeKey === createKey) {
      this.inFlight = false;
      this.activeKey = null;
    }
    if (!opts.retainForRetry) {
      this.actorScopeByKey.delete(createKey);
      if (this.storage) {
        const storageKey = this.makeKey(actorScope);
        try {
          const raw = this.storage.getItem(storageKey);
          if (!raw) return;
          const parsed = JSON.parse(raw) as ExplicitCreateEntry;
          if (parsed && parsed.createKey === createKey) {
            this.storage.removeItem(storageKey);
          }
        } catch {
          // Ignore
        }
      }
    }
  }
}
