export interface BeginSubmissionResult {
  operationId: string;
  isRetry: boolean;
}

function generateOperationId(): string {
  if (typeof globalThis.crypto?.randomUUID === 'function') {
    return `op-${globalThis.crypto.randomUUID()}`;
  }
  return `op-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

/**
 * Synchronous frontend submission deduplicator and operation_id manager.
 *
 * Prevents same-frame double clicks synchronously (unlike React async state)
 * and retains the exact same `operation_id` across retries after network
 * drops, timeouts, or HTTP 409 OPERATION_IN_PROGRESS responses.
 */
export class SubmitDeduplicator {
  private locked = false;
  private activeOpId: string | null = null;
  private pendingByKey = new Map<string, string>();

  private makeKey(convId: string, content: string): string {
    return `${convId}::${content.trim()}`;
  }

  isLocked(): boolean {
    return this.locked;
  }

  getPendingOperationId(convId: string, content: string): string | null {
    return this.pendingByKey.get(this.makeKey(convId, content)) ?? null;
  }

  begin(convId: string, content: string): BeginSubmissionResult | null {
    if (this.locked) {
      return null;
    }
    const key = this.makeKey(convId, content);
    const existing = this.pendingByKey.get(key);
    const operationId = existing ?? generateOperationId();
    this.locked = true;
    this.activeOpId = operationId;
    this.pendingByKey.set(key, operationId);
    return { operationId, isRetry: existing !== undefined };
  }

  end(operationId: string, opts: { retainForRetry: boolean }): void {
    if (this.activeOpId === operationId) {
      this.locked = false;
      this.activeOpId = null;
    }
    if (!opts.retainForRetry) {
      for (const [key, val] of this.pendingByKey.entries()) {
        if (val === operationId) {
          this.pendingByKey.delete(key);
        }
      }
    }
  }

  reset(): void {
    this.locked = false;
    this.activeOpId = null;
    this.pendingByKey.clear();
  }
}
