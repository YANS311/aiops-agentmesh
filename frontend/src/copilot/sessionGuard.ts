export interface SessionSnapshot {
  activeConvId: string | null;
  activeRole: string;
  requestGeneration: number;
}

export interface IncidentSnapshot extends SessionSnapshot {
  activeIncidentId: string | null;
  incidentGeneration: number;
}

export interface SessionContext extends SessionSnapshot {
  activeIncidentId: string | null;
  incidentGeneration: number;
  alive: boolean;
}

export function isAbortError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  return (err as { name?: unknown }).name === 'AbortError';
}

const INCIDENT_CONTROLLER_KEYS = ['traces', 'sync', 'sse'] as const;

/**
 * Unified async request identity context for CopilotPage (Batch A + Batch 3 A-02).
 *
 * - Every conversation switch, role switch, or new navigation increments
 *   `requestGeneration`, resets `activeIncidentId`, increments `incidentGeneration`,
 *   and aborts all tracked AbortControllers.
 * - Every active Incident switch within the same conversation increments
 *   `incidentGeneration` and aborts incident-scoped controllers (`traces`, `sync`, `sse`)
 *   so late backfills or SSE events from a prior Incident can never contaminate the view.
 */
export class CopilotSessionController {
  private activeConvId: string | null = null;
  private activeRole: string;
  private requestGeneration = 0;
  private activeIncidentId: string | null = null;
  private incidentGeneration = 0;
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
      activeIncidentId: this.activeIncidentId,
      incidentGeneration: this.incidentGeneration,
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

  incidentSnapshot(): IncidentSnapshot {
    return {
      activeConvId: this.activeConvId,
      activeRole: this.activeRole,
      requestGeneration: this.requestGeneration,
      activeIncidentId: this.activeIncidentId,
      incidentGeneration: this.incidentGeneration,
    };
  }

  beginContextSwitch(
    nextConvId: string | null,
    nextRole?: string
  ): { snapshot: SessionSnapshot; signal: AbortSignal } {
    this.abortAll();
    this.requestGeneration += 1;
    this.activeConvId = nextConvId;
    this.activeIncidentId = null;
    this.incidentGeneration += 1;
    if (nextRole !== undefined) {
      this.activeRole = nextRole;
    }
    const primary = new AbortController();
    this.controllers.set('primary', primary);
    return { snapshot: this.snapshot(), signal: primary.signal };
  }

  /**
   * Bind the active Incident within the current conversation (A-02).
   * Switching IA -> IB (or IB -> IA, or null -> IA) increments `incidentGeneration`
   * and aborts prior incident-scoped requests so stale backfills/SSE cannot leak.
   */
  bindIncident(nextIncidentId: string | null): IncidentSnapshot {
    if (nextIncidentId !== this.activeIncidentId) {
      for (const key of INCIDENT_CONTROLLER_KEYS) {
        const prev = this.controllers.get(key);
        if (prev && !prev.signal.aborted) {
          prev.abort();
        }
        this.controllers.delete(key);
      }
      this.activeIncidentId = nextIncidentId;
      this.incidentGeneration += 1;
    }
    return this.incidentSnapshot();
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

  isIncidentStale(snap: IncidentSnapshot): boolean {
    if (this.isStale(snap)) return true;
    return (
      snap.activeIncidentId !== this.activeIncidentId ||
      snap.incidentGeneration !== this.incidentGeneration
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
    this.activeIncidentId = null;
    this.incidentGeneration += 1;
    this.abortAll();
  }
}
