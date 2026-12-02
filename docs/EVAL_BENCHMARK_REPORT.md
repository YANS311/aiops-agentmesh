# AgentEval Benchmark & Regression Report

## 1. 基准元信息
- **执行时间**: `2026-12-02 04:56:20 UTC`
- **Git Commit SHA**: `2f1d89a`
- **Model Tag**: `mock`
- **版本对比**: `v1.2-baseline` (`872ccdf0-447a-4132-a7ed-c2daa561d47c`) vs `v1.3-optimized` (`605ceb63-d8e5-40d4-82a0-41025dcc3c0b`)
- **Golden Dataset 样本数**: `6`

## 2. QCP 核心指标对比表
| 指标 | `v1.2-baseline` | `v1.3-optimized` | Delta (`target - base`) |
| :--- | :---: | :---: | :---: |
| 平均综合分 (`overall_score`) | 60.12 | 65.12 | +5.00 |
| 平均规则分 (`rule_score`, 60%) | 53.54 | 61.88 | +8.34 |
| 平均 Judge 分 (`judge_score`, 40%) | 70.00 | 70.00 | +0.00 |
| 通过率 (`pass_rate`) | 0.0% | 0.0% | +0.0% |
| 平均 Token 消耗 (`avg_tokens`) | 2255.8 | 2255.8 | +0.0 |
| 总估算成本 (`total_cost_usd`) | $0.003790 | $0.003790 | +0.000000 |
| P95 排障耗时 (`p95_duration_ms`) | 6264.41 ms | 6264.41 ms | +0.00 ms (avg delta +0.00 ms) |

## 3. 失败归因决策树分布表
| 归因标签 | `v1.2-baseline` | `v1.3-optimized` | Delta |
| :--- | :---: | :---: | :---: |
| `PASS` | 0 | 0 | +0 |
| `EVIDENCE_UNAVAILABLE` | 6 | 6 | +0 |
| `POLICY_BLOCKED` | 0 | 0 | +0 |
| `POSTCHECK_TIMEOUT` | 0 | 0 | +0 |
| `DIAGNOSIS_LOW_QUALITY` | 0 | 0 | +0 |

## 4. 单题明细与回归/提升清单
| Golden Case | Incident ID | `v1.2-baseline` 分数 / 归因 | `v1.3-optimized` 分数 / 归因 | Delta |
| :--- | :--- | :---: | :---: | :---: |
| `case_pg_lock` | `68caaee6-96ca-43a6-a436-a71c1a8b17a7` | 68.50 (`EVIDENCE_UNAVAILABLE`) | 68.50 (`EVIDENCE_UNAVAILABLE`) | +0.00 |
| `case_redis_pool` | `ad679665-656b-443f-a196-082b3c75f97a` | 53.50 (`EVIDENCE_UNAVAILABLE`) | 68.50 (`EVIDENCE_UNAVAILABLE`) | +15.00 |
| `case_loki_5xx` | `203cb24e-adec-4ab0-bae5-a07bd2f6ca61` | 53.50 (`EVIDENCE_UNAVAILABLE`) | 68.50 (`EVIDENCE_UNAVAILABLE`) | +15.00 |
| `case_guidance_neo4j` | `8046249c-8c72-4582-9fca-ac89135196be` | 61.75 (`EVIDENCE_UNAVAILABLE`) | 61.75 (`EVIDENCE_UNAVAILABLE`) | +0.00 |
| `case_policy_block` | `46d883f4-a7a8-4945-913e-c8ac71b05171` | 61.75 (`EVIDENCE_UNAVAILABLE`) | 61.75 (`EVIDENCE_UNAVAILABLE`) | +0.00 |
| `case_probe_down` | `f8a0da23-eafb-4912-9265-2629eb3e06f9` | 61.75 (`EVIDENCE_UNAVAILABLE`) | 61.75 (`EVIDENCE_UNAVAILABLE`) | +0.00 |

### Improvements (2)
- `case_redis_pool` (`ad679665-656b-443f-a196-082b3c75f97a`): 53.50 -> 68.50 (**+15.00**)
- `case_loki_5xx` (`203cb24e-adec-4ab0-bae5-a07bd2f6ca61`): 53.50 -> 68.50 (**+15.00**)

### Regressions (0)
- None
