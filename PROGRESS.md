# FirstTry — Progress Checklist

## ⚠️ AUDIT STATUS — 2026-11-29

All 12 audit findings (`F1`–`F12`) and rules fixes are now fixed and verified **in-memory** (`64/64` tests passing).
All **live Kafka** and **Condense deployment** gates remain `PENDING` / `BLOCKED` until `scripts/check_kafka.py` is run with `KAFKA_PASSWORD` and the Condense Publish Application dialog is provided.

---

## Stages & Acceptance Gates

| Stage | In-memory tests | Live Kafka gate | Notes |
|---|---|---|---|
| Stage 0: Preflight | — | ❌ PENDING | `check_kafka.py` not yet run with real `KAFKA_PASSWORD` |
| Stage 1: Core schemas/config/dedupe | ✅ 64/64 | ❌ PENDING | F5, F6, and `SeqTracker` TTL/restart fixed |
| Stage 2: Generator | ✅ 64/64 | ❌ PENDING | Unique `run_id`, overlapping scenarios (F7), clock skew & jitter (F10) |
| Stage 3: Correlation | ✅ 64/64 | ❌ PENDING | `first_seen_at` (F2), ambiguity dedupe, watermark lateness (F12), batch consume (F11) |
| Stage 4: Diagnosis/stale | ✅ 64/64 | ❌ PENDING | Terminal status closing (F3), `Faulted` & 11 kW cap, `O(log N)` heap tick (F11), epoch IDs (F12) |
| Stage 5: Baseline/harness | ✅ 64/64 | ❌ PENDING | Label-driven harness + 5..120 kW sweep (F7); independent `/baseline_sessions` NOC detector (F8) |
| Stage 6: Condense deployment | ❌ BLOCKED | ❌ BLOCKED | Waiting for Publish Application dialog |
| Stage 7: KPI/DLQ | ✅ 64/64 | ❌ PENDING | Shared `creates_ticket()` policy + `KPI_GRACE_S=15s` (F9) |
| Stage 8: Consumers/control | ✅ 64/64 | ❌ PENDING | Retry + `TICKET_DELIVERY_FAILED` DLQ (F4); `backend/main.py` `logger` fixed |
| Stage 9: UI | ✅ served locally | ❌ UNVERIFIED (Kafka) | Wired to `/baseline_sessions`, Why cards, assumed ROI counter, and Abstain callout |
| Stage 10: Load test/README | ✅ 64/64 | ❌ UNVERIFIED (Kafka) | In-memory benchmarks only; Kafka RTT/lag unverified |

---

## Open Audit Findings — test red list (`tests/test_audit_regressions.py`)

**Counts:** 64 total tests (30 original + 34 audit). **64 PASS**, **0 FAIL** (Stages A–D complete in-memory).

| ID | Test name(s) | Failure reason / fix status | Status |
|---|---|---|---|
| F1a | `test_seq_reset_on_new_transaction_is_silently_dropped` | Fixed: `SeqTracker` TTL + source-restart reset on forward `event_ts` | ✅ PASS |
| F1b | `test_identical_event_ids_across_generator_reruns` | Fixed: unique `run_id` in `SessionSpec` + `generator/main.py` unique `tx_prefix` | ✅ PASS |
| F2a | `test_pending_evse_first_seen_not_refreshed` | Fixed: `_pending_evse` preserves `first_seen_at` | ✅ PASS |
| F2a | `test_unresolved_dlq_fires_during_active_evse_stream` | Fixed: `UNRESOLVED_CORRELATION` fires after `correlation_window_s` even while stream active | ✅ PASS |
| F2b | `test_evse_only_session_surfaces_no_vehicle_assurance_event` | Fixed: `correlate` emits `no_vehicle_marker`, `diagnose` emits `UNKNOWN` (`NO_VEHICLE_TELEMETRY`) | ✅ PASS |
| F3 | `test_healthy_then_terminal_evse_no_unknown` | Fixed: `CorrelatedEvent.evse_status` + `SessionStateManager` closes on terminal status | ✅ PASS |
| F4a | `test_ticket_lost_on_sender_failure_attempt_key_locked` | Fixed: attempt_key & tickets_created recorded only after send succeeds | ✅ PASS |
| F4b | `test_retry_then_success_gives_exactly_one_ticket` | Fixed: retries up to 3 attempts with backoff | ✅ PASS |
| F4c | `test_ticket_delivery_failed_dlq_error_type_exists` | Fixed: added `DlqErrorType.TICKET_DELIVERY_FAILED` | ✅ PASS |
| F4c | `test_always_failing_sender_produces_dlq_record_not_locked_attempt` | Fixed: emits `TICKET_DELIVERY_FAILED` DLQ record without raising or locking attempt | ✅ PASS |
| F5 | `test_integer_schema_version_1_accepted` | Fixed: `_check_schema_version` normalizes `1` / `"1"` → `"1.0"` | ✅ PASS |
| F5 | `test_string_1_schema_version_accepted` | Fixed: `_check_schema_version` normalizes `"1"` → `"1.0"` | ✅ PASS |
| F5 | `test_unknown_version_still_rejected` | Guard — unknown versions still rejected | ✅ PASS |
| F6 | `test_invalid_value_error_type_exists` | Fixed: added `DlqErrorType.INVALID_VALUE` | ✅ PASS |
| F6 | `test_soc_pct_out_of_range_is_invalid_value` | Fixed: raises `INVALID_VALUE` | ✅ PASS |
| F6 | `test_wrong_event_type_is_invalid_value` | Fixed: raises `INVALID_VALUE` | ✅ PASS |
| F6 | `test_non_numeric_temperature_is_invalid_value` | Fixed: raises `INVALID_VALUE` | ✅ PASS |
| F6 | `test_non_integer_seq_is_invalid_value` | Fixed: raises `INVALID_VALUE` | ✅ PASS |
| F7a | `test_overlapping_scenarios_exist_in_generator` | Fixed: added `VEHICLE_LIMITED_LOW`, `VEHICLE_LIMITED_TAPER`, `DELIVERY_LOSS_PARTIAL` | ✅ PASS |
| F7b | `test_harness_uses_ground_truth_labels_not_scenario_name` | Fixed: harness reads `SessionSpec` ground-truth labels + full 5..120 kW sweep | ✅ PASS |
| F8 | `test_backend_has_independent_baseline_endpoint` | Fixed: added `/baseline_sessions` endpoint in `backend/main.py` | ✅ PASS |
| F8 | `test_backend_runs_independent_baseline_detector_on_raw_evse` | Fixed: added standalone `baseline_noc` fed from raw EVSE telemetry | ✅ PASS |
| F9a | `test_supply_limited_high_not_counted_as_false_dispatch_avoided` | Fixed: `false_dispatches_avoided` uses shared `creates_ticket()` policy | ✅ PASS |
| F9b | `test_late_event_in_grace_period_not_silently_dropped` | Fixed: `KPI_GRACE_S=15s` grace buckets + `total_late_dropped` counter | ✅ PASS |
| F10 | `test_at_least_one_production_caller_passes_nonzero_clock_skew` | Fixed: `generator/main.py`, `run_comparison.py`, `backend/main.py` pass `clock_skew_s=0.75` | ✅ PASS |
| F10 | `test_mixed_scenario_includes_duplicates_and_out_of_order` | Fixed: `MIXED` pool includes `DUPLICATES` and `OUT_OF_ORDER` | ✅ PASS |
| F11 | `test_tick_cost_sublinear_in_session_count` | Fixed: `heapq` deadline heap (`O(log N)` per due session) + batch Kafka consume | ✅ PASS |
| F12a | `test_replay_does_not_dlq_all_events` | Fixed: per-entity stream watermark lateness check in `CorrelationEngine` | ✅ PASS |
| F12b | `test_event_id_includes_epoch_to_prevent_restart_collision` | Fixed: per-instance `epoch` in `AssuranceEvent.event_id` | ✅ PASS |
| NEW | `test_evaluate_reading_accepts_evse_status_parameter` | Fixed: `evaluate_reading` accepts `evse_status` | ✅ PASS |
| NEW | `test_faulted_evse_produces_delivery_loss_not_supply_limited` | Fixed: `evse_status='Faulted'` → `DELIVERY_LOSS` (`EVSE_FAULT_STATUS`) | ✅ PASS |
| NEW | `test_11kw_charger_36pct_short_is_delivery_loss_not_healthy` | Fixed: `min_tol_kw` capped at `0.25 * max(offered, requested)` | ✅ PASS |
| NEW | `test_existing_cases_do_not_regress` | Guard — 5 existing cases correct | ✅ PASS |
| NEW | `test_ambiguous_correlation_at_most_once_per_session_per_window` | Fixed: rate-limited to 1 DLQ per session per 10 s | ✅ PASS |

---

## Unverified Condense Platform Questions (TRD Section 1)
1. **App runtime & Kafka I/O:** Pending user input (Condense IDE template / Publish Application dialog).
2. **`requirements.txt` at publish time:** Pending user input.
3. **Consumer group `GROUP` ACLs:** Pending `scripts/check_kafka.py` output with real `KAFKA_PASSWORD`.
4. **Local machine reachability to `20.219.168.118:9093`:** Pending `scripts/check_kafka.py` output.
5. **Persistent state, processing-time timers, HTTP/webhook output, multiple instances:** Pending user input.
