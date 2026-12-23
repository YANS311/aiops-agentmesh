export interface SessionSnapshot {
  activeConvId: string | null;
  activeRole: string;
  requestGeneration: number;
}

export interface SessionContext extends SessionSnapshot {
  alive: boolean;
}

export function isAbortError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  return (err as { name?: unknown }).name === 'AbortError';
}

/**
 * Unified async request identity context for CopilotPage.
 *
 * Every conversation switch, role switch, or new navigation increments
 * `requestGeneration`, aborts all tracked AbortControllers, and invalidates
 * any in-flight or non-abortable late promise resolutions so stale responses
 * from another conversation or role can never overwrite the active view.
 */
export class CopilotSessionController {
  private activeConvId: string | null = null;
  private activeRole: string;
  private requestGeneration = 0;
  private alive = true;
  private controllers = new Map<string, AbortController>();

  constructor(initialRole: string) {
    this.activeRole = initialRole;
  }

  getContext(): SessionContext {
    return {
      activeConvId: this.activeConvId,
      activeRole: this.activeRole,
      requestGeneration: this.requestGeneration,
      alive: this.alive,
    };
  }

  snapshot(): SessionSnapshot {
    return {
      activeConvId: this.activeConvId,
      activeRole: this.activeRole,
      requestGeneration: this.requestGeneration,
    };
  }

  beginContextSwitch(
    nextConvId: string | null,
    nextRole?: string
  ): { snapshot: SessionSnapshot; signal: AbortSignal } {
    this.abortAll();
    this.requestGeneration += 1;
    this.activeConvId = nextConvId;
    if (nextRole !== undefined) {
      this.activeRole = nextRole;
    }
    const primary = new AbortController();
    this.controllers.set('primary', primary);
    return { snapshot: this.snapshot(), signal: primary.signal };
  }

  trackAbortController(key: string): AbortController {
    const prev = this.controllers.get(key);
    if (prev && !prev.signal.aborted) {
      prev.abort();
    }
    const next = new AbortController();
    this.controllers.set(key, next);
    return next;
  }

  isStale(snap: SessionSnapshot): boolean {
    if (!this.alive) return true;
    return (
      snap.activeRole !== this.activeRole ||
      snap.activeConvId !== this.activeConvId ||
      snap.requestGeneration !== this.requestGeneration
    );
  }

  isRoleStale(role: string): boolean {
    if (!this.alive) return true;
    return role !== this.activeRole;
  }

  abortAll(): void {
    for (const ctrl of this.controllers.values()) {
      if (!ctrl.signal.aborted) {
        ctrl.abort();
      }
    }
    this.controllers.clear();
  }

  dispose(): void {
    this.alive = false;
    this.requestGeneration += 1;
    this.abortAll();
  }
}
