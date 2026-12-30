import assert from 'node:assert/strict';
import test from 'node:test';
import {
  buildCompareDisplayRows,
  describeExecutionTrack,
  extractRunProvenance,
  formatNullablePercent,
  formatNullableScore,
} from './utils/evalViewModel.ts';
import type { EvalCompareResult, EvalRunSummary } from './api/eval.ts';

test('formatNullableScore never coerces UNAVAILABLE/NOT_APPLICABLE/UNKNOWN to 0 or PASS', () => {
  assert.equal(formatNullableScore(null, 'EVALUATION_UNAVAILABLE'), 'UNAVAILABLE');
  assert.equal(formatNullableScore(null, 'NOT_APPLICABLE'), 'NOT_APPLICABLE');
  assert.equal(formatNullableScore(null, 'NOT_EXECUTED'), 'NOT_EXECUTED');
  assert.equal(formatNullableScore(undefined, 'UNKNOWN'), 'UNKNOWN');
  assert.equal(formatNullableScore(92.333, 'LIVE_JUDGE', 2), '92.33');
  assert.equal(formatNullablePercent(null, null, 'NOT_APPLICABLE'), 'NOT_APPLICABLE');
  assert.equal(formatNullablePercent(0.9643, '27/28'), '96.43% (27/28)');
});

test('describeExecutionTrack separates offline mock, live infra, and real LLM tracks', () => {
  assert.match(describeExecutionTrack('T1_DETERMINISTIC').sourceKind, /MOCK_LLM/);
  assert.match(describeExecutionTrack('T3_LIVE_INFRA_READONLY').sourceKind, /LIVE_INFRA/);
  assert.match(describeExecutionTrack('T4_LIVE_LLM_BUDGETED').sourceKind, /REAL_LLM/);
  assert.equal(describeExecutionTrack(undefined).code, 'UNKNOWN');
});

test('extractRunProvenance distinguishes FINAL_RESCORED and IMPORTED_EVALUATION', () => {
  const baseRun: EvalRunSummary = {
    id: 'run-1',
    name: 'T4 Final B0',
    model_tag: 'deepseek-flash',
    prompt_version: 'b0',
    execution_mode: 'FINAL_RESCORED',
    status: 'COMPLETED',
    incident_ids: [],
    summary_metrics: {},
    harness_summary: {
      provenance_kind: 'FINAL_RESCORED',
      source_stage: 'final_rescored',
      task_contract: 'READONLY_DIAGNOSIS',
      paired_arm_hint: 'B0',
      is_second_full_e2e_run: false,
    },
    created_at: '2026-12-30T00:00:00Z',
  };
  const prov = extractRunProvenance(baseRun);
  assert.equal(prov.provenanceKind, 'FINAL_RESCORED');
  assert.equal(prov.taskContract, 'READONLY_DIAGNOSIS');
  assert.equal(prov.pairedArmHint, 'B0');
  assert.equal(prov.isSecondFullE2eRun, false);
});

test('buildCompareDisplayRows reads per-trial paired_report and preserves high judge with GATE_FAIL', () => {
  const cmp: EvalCompareResult = {
    base_run_id: 'b0',
    target_run_id: 'c1',
    base_prompt_version: 'b0',
    target_prompt_version: 'c1',
    pairing_mode: 'case_id',
    common_case_count: 1,
    quality_delta: -6.0,
    cost_delta: 0.001,
    latency_delta_ms: 200,
    regressions: [],
    improvements: [],
    paired_report: {
      trial_pairs: [
        {
          case_id: 'HOLD-REDIS-02',
          attempt_number: 2,
          trial_id: 'trial-02',
          base_judge_score: 92.33,
          target_judge_score: 77.33,
          judge_delta: -15.0,
          base_overall_score: 96.93,
          target_overall_score: 90.93,
          overall_delta: -6.0,
          base_gate_status: 'GATE_FAIL',
          target_gate_status: 'GATE_PASS',
          gate_comparison: 'Improved',
          base_gate_reasons: ['L2_GROUNDEDNESS_UNSUPPORTED'],
          target_gate_reasons: [],
          base_l2_counts: { SUPPORTED: 0, CONTRADICTED: 0, UNSUPPORTED: 1, UNVERIFIABLE: 0 },
          target_l2_counts: { SUPPORTED: 0, CONTRADICTED: 0, UNSUPPORTED: 0, UNVERIFIABLE: 0 },
        },
      ],
    },
  };
  const rows = buildCompareDisplayRows(cmp, null, null);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].caseId, 'HOLD-REDIS-02');
  assert.equal(rows[0].trialLabel, 'trial-02');
  assert.equal(rows[0].baseJudgeScore, 92.33);
  assert.equal(rows[0].baseGateStatus, 'GATE_FAIL');
  assert.equal(rows[0].targetGateStatus, 'GATE_PASS');
  assert.equal(rows[0].gateComparison, 'Improved');
  assert.deepEqual(rows[0].baseGateReasons, ['L2_GROUNDEDNESS_UNSUPPORTED']);
});
