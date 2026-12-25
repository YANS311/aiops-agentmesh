# AIOps-AgentMesh Phase 9.0 Stage 1.0.2 Audit Remediation — Batch 2.1B Report

- **Baseline Commit**: `c373dd5d3b5d794650e624c4a78805d6141eda41`
- **Preceding Sub-Batch**: Batch 2.1A committed at `5bd790f` (`R-01`, `R-02`, `R-03`, `R-07`)
- **Branch**: `fix/phase90-stage102-p1-remediation` (local-only, unpushed)
- **Scope**: `R-04`, `R-05`, `R-06`, `R-08`, `D-02`, `D-03`, `D-04`
- **Status**: **Implemented & Locally Verified — Awaiting Independent Review** (NOT self-declared PASS/GO)

## 1. Fixes Implemented

| Item | Files Changed | Minimal Fix |
| :--- | :--- | :--- |
| **R-04** | `backend/app/api/schemas.py` | Added `_is_copilot_incident: bool = PrivateAttr(default=False)` to `IncidentSummaryOut` set prior to clearing `idempotency_key = None` in `_project_copilot_shared_fields`. Updated `IncidentDetailOut._sanitize_copilot_tasks(self, info: ValidationInfo)` to check `_is_copilot_incident`, `info.context["is_copilot_incident"]`, or `is_copilot_incident_fields(...)`. |
| **R-05** | `backend/app/agents/reliability.py`, `backend/app/main.py`, `backend/app/entrypoints/relay.py`, `backend/app/entrypoints/worker.py`, `backend/app/agents/orchestrator.py` | Added optional `skill_registry: SkillRegistry \| None = None` to `OutboxRelay.__init__` with lazy `get_settings().skills_dir` fallback (`_resolve_skill_registry()`), and passed explicit `skill_registry` at all construction sites so registered local Runbook `suggested_skill` values are preserved in Redis Streams while unregistered values remain stripped. |
| **R-06** | `backend/alembic/versions/0015_copilot_legacy_compat.py`, `backend/app/copilot/redaction.py` | Resolved skills from `SKILLS_DIR` / `get_settings().skills_dir` and removed `except Exception` swallow (fail-loud migration). Replaced full-table `incidents` scan with filtered SQL candidate query (including `0010`-style FK-linked `source='natural_language'` rows) processed in batches of 500. Scrubbed `incidents.title` and `agent_tasks` (`input_payload`, `error_message`, `dead_letter_reason`). Broadened unleased `IN_PROGRESS` convergence to `lease_owner IS NULL OR lease_expires_at IS NULL`. Kept private `copilot_messages` untouched. |
| **R-08** | `backend/app/copilot/service.py` | In `sync_conversation_with_incident`, computed `has_newer_non_incident_turn` (`status == "NEEDS_CLARIFICATION"`, non-empty `pending_context`, or latest non-sync message has `incident_id is None`) and skipped overwriting `conv.status` with older `active_incident_id` status. |
| **D-02** | `backend/alembic/versions/0015_copilot_legacy_compat.py` | `downgrade()` snapshots `copilot_conversations.turn_epoch` and non-null `copilot_message_operations.base_turn_epoch` into `copilot_epoch_downgrade_backup` before dropping columns. Re-running `upgrade()` restores both columns and drops the backup table so CAS epochs survive downgrade → re-upgrade. |
| **D-03** | `backend/app/copilot/service.py` | Added `except asyncio.CancelledError` in `handle_user_message`: pre-TX2 cancellation immediately releases lease as `FAILED / REQUEST_CANCELLED` (zero 30s ghost lock); in-TX2 cancellation (after `commit_attempted = True` and before `tx2_committed = True`) fails closed as `UNCERTAIN / REQUEST_CANCELLED_IN_TX2`. Cleanup uses shielded 2.0s timeout and always re-raises `CancelledError`. |
| **D-04** | `backend/app/copilot/service.py`, `backend/app/api/schemas.py`, `backend/app/api/routes.py` | Tightened truncation detection from `len > 128` to `len >= 128` (exact saturated width fails closed as `UNCERTAIN`). In `reconcile_operation`, looked up existing `(conv_id, owner_actor_id, raw_op_id)` first so legacy short (`<8`) or slash-containing keys remain reconcilable; non-existent invalid keys still return `422 INVALID_IDEMPOTENCY_KEY`. Added `POST /copilot/conversations/{conversation_id}/operations/reconcile` accepting JSON body `{"operation_id": ...}` before the path-param route. |

## 2. Verification Evidence (Real PostgreSQL 16 + Redis 7)

- **RED** (`tests/test_phase90_stage102_audit_batch2_1b.py`): `6 failed in 9.40s`
  - Evidence: `.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch2_1b/01_red.txt`
- **Combined GREEN** (`audit_batch2_1b`, `audit_batch2_1a`, `audit_batch1`, `audit_batch2`): **`19 passed in 43.58s`**
  - Note: after initial run (`2 failed, 17 passed`), fixed 2 test-fixture bugs in the new `test_phase90_stage102_audit_batch2_1b.py` (added required `event_type`/`agent_role`/`risk_tier` envelope fields in `test_r05`; aligned `test_d04`'s `r_slash` assertion with R-02 preserving `inc_short` on the same conversation). Zero production or existing test assertions were weakened.
  - Evidence: `.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch2_1b/02_green.txt`
- **Full Backend Pytest Regression**: **`292 passed in 298.98s (0:04:58)`**, zero failures, zero skips (including `test_phase89_p1_deadline_and_redaction.py`, all Phase 8 tests, and all Phase 9.0 tests).
  - Evidence: `.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch2_1b/03_full_pytest.txt`
- **Phase 8 & Historical Migration Immutability Check**:
  - `git diff c373dd5..HEAD -- backend/app/agents/write_gate.py backend/app/agents/tools.py backend/app/agents/consensus.py backend/alembic/versions/0013_copilot_op_lease_fencing.py backend/alembic/versions/0014_copilot_conv_idempotency_and_version.py` → **EMPTY**
- **Gitleaks (`zricethezav/gitleaks:v8.21.2`)**: Recorded in `.local/practice_evidence/phase90_interactive_copilot/stage102_remediation/audit_batch2_1b/04_gitleaks.txt` (executed immediately after commit across `c373dd5..HEAD` and full history).

## 3. Safety Boundaries & Next Steps

- **Safety posture**: `ENABLE_LIVE_REMEDIATION=false`, `ENABLE_FAULT_INJECTION=false`, `emergency_write_stop=true`. Production high-risk writes and live fault injection remain **NO-GO**.
- **Git boundaries**: Local-only branch `fix/phase90-stage102-p1-remediation`; no amend, rebase, force push, push, PR creation, or merge; `main`, PR #6, PR #7, `0013`, and `0014` untouched.
- **Next step**: Stop and await independent review of Batch 2.1A (`5bd790f`) and Batch 2.1B before starting Batch 3 (`A-01`, `A-02`) or Stage 2.
