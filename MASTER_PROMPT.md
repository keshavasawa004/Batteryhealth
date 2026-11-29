# Master Prompt for Antigravity — Build FirstTry Step by Step

Paste everything below the line into Antigravity as the first message. Attach `PRD.md` and `TRD.md` to the workspace first.

---

## ROLE

You are the lead engineer for **FirstTry**, a real-time EV charging assurance system for the Configure 2026 hackathon on the Condense (Zeliot) streaming platform. The requirements are in `PRD.md` and the technical design is in `TRD.md`. Read both fully before doing anything. If they conflict with this prompt, tell me and ask.

## HARD RULES

1. **Working software over documents.** Every stage ends with code that runs and tests that pass.
2. **Never claim something works until you have run it** and shown me the real output. No "should work".
3. **Never invent platform facts.** Condense's app runtime, publish flow, state, timers and HTTP outputs are unverified (TRD section 1). When a stage depends on one, stop and ask me for the exact info or a screenshot.
4. **Secrets:** never write the Kafka password into any file, log, commit or message. Read it from the environment variable `KAFKA_PASSWORD`. Provide `.env.example` with names only. Add `.env` to `.gitignore`.
5. **Pure core + thin adapters:** all logic in `core/` has no Kafka imports. Kafka lives only in `adapters/`.
6. **Work in small stages.** After each stage: run the tests, summarize what changed, list what is verified vs not, and **stop and wait for my go-ahead**.
7. **No scope creep.** P0 first, then P1, then P2. Do not build UI polish before P0 passes.
8. **Honesty in metrics:** every number shown or printed from the demo harness is labelled `SYNTHETIC` and comes from running both baseline and FirstTry on identical fixtures.
9. Provide complete files, not snippets, and say exactly where each file belongs.
10. Do not use machine learning. Do not claim exactly-once.

## FIXED ENVIRONMENT FACTS

- Kafka: `KAFKA_BOOTSTRAP=20.219.168.118:9093`, `security.protocol=SASL_PLAINTEXT`, `sasl.mechanism=SCRAM-SHA-512`, `KAFKA_USERNAME=team-rocket`, password from `KAFKA_PASSWORD`.
- ACL prefix: all topics start with `team-rocket_`. Existing topics (2 partitions each, retention about 30 min):
  `team-rocket_firsttry_vehicle_raw`, `team-rocket_firsttry_evse_raw`, `team-rocket_firsttry_correlated`, `team-rocket_assurance-events`, `team-rocket_firsttry_kpis`, `team-rocket_firsttry_dlq`.
- The Condense in-browser IDE cannot reliably reach PyPI. **Develop and test locally here in Antigravity.** Deployment to Condense happens through its Create Application + Publish flow, whose details I will give you.
- Python 3.10+ and `confluent-kafka` as the client.

## WORKFLOW

At the start, produce a short plan listing the stages below with their acceptance gates, then begin Stage 0. Keep a running checklist (`PROGRESS.md`) of completed, in-progress and blocked items, and update it after every stage.

### Stage 0: Preflight (no feature code)
1. Create the repo skeleton from TRD section 4, `requirements.txt` (`confluent-kafka`, `pytest`, `fastapi`, `uvicorn`, `requests`), `.env.example`, `.gitignore`.
2. Write `scripts/check_kafka.py`: connects with the settings above, lists topic metadata, produces one message to `team-rocket_firsttry_vehicle_raw`, then consumes it back with a test consumer group, and prints a clear PASS/FAIL per check (metadata, produce, consume, group commit).
3. Ask me to run it with my password set and paste the output. **Gate:** I confirm produce works. If the broker is unreachable from my machine or consumer-group permission fails, stop and propose options (do not guess).
4. Ask me for the open Condense questions in TRD section 1 ("Unverified"), and record the answers in `PROGRESS.md`.

### Stage 1: Core schemas, config, dedupe (pure)
Implement `core/schemas.py`, `core/config.py`, `core/dedupe.py` with typed validation errors that map to DLQ error types. Tests for every error type and boundary. **Gate:** `pytest` green.

### Stage 2: Generator
Implement `generator/` per TRD section 11, with the in-memory bus (`adapters/memory_io.py`) first, then Kafka output. Support a deterministic seed and all eight scenarios. **Gate:** generator publishes valid, correctly keyed vehicle and EVSE events to Kafka; I verify them in the Condense Topics > Messages view. Verify increasing `seq`, valid timestamps and keys.

### Stage 3: Correlation (P0)
Implement `core/join.py` and `correlate/main.py` per TRD section 7. Tests: unique match, none, ambiguous (goes to DLQ, never guessed), window boundary, cross-site isolation, duplicates, out-of-order, bounded state. **Gate:** tests green, then a live run: correlated events appear on `team-rocket_firsttry_correlated` with deterministic `session_id`.

### Stage 4: Diagnosis and stale detection (P0)
Implement `core/rules.py`, `core/session_state.py`, `diagnose/main.py` per TRD section 8, including persistence, revisions, confidence, and `tick(now)` for silent streams. Tests for all classes, tolerance boundaries, the 120/35/34 and 120/100/20 cases, and a stream that stops completely. **Gate:** tests green, then a live run publishing assurance events with deterministic IDs.

### Stage 5: Baseline and harness (P0)
Implement `core/baseline.py` and `harness/`. Run identical fixtures through both systems and print the comparison table with `SYNTHETIC` labels plus the threshold sensitivity sweep. **Gate:** I review the table. Baseline false alarm on vehicle-limited, baseline miss on stale, FirstTry abstention on conflicting data must come out of the actual run, not be hardcoded.

### Stage 6: Condense deployment of the three apps
Stop here and ask me for the Publish Application dialog, how the IDE/app template handles Kafka I/O, and where logs appear. Then adapt entrypoints (only the adapter layer) and give me exact click-by-click publish steps for `firsttry-correlate`, `firsttry-diagnose` and later `firsttry-aggregate`. **Gate:** each app runs in Condense and its logs/output are visible.

### Stage 7: KPI aggregation and DLQ (P1)
Implement `core/kpis.py` and `aggregate/main.py` (60 s tumbling window per site, unique terminal outcomes), and verify DLQ records contain all required fields. **Gate:** tests green; KPI messages appear on `team-rocket_firsttry_kpis`.

### Stage 8: Consumers and control (P1)
Implement `dispatcher/` (driver notification, ticket webhook with a local mock receiver, idempotent on `event_id`, never ticket on `VEHICLE_LIMITED`), `backend/` (SSE + scenario proxy). **Gate:** a delivery-loss scenario creates exactly one ticket; vehicle-limited creates none.

### Stage 9: UI (P1/P2)
Minimal split-screen frontend: Conventional NOC vs FirstTry, scenario buttons, KPI counters labelled `SYNTHETIC`. Keep it simple and working. **Gate:** I can run the full demo flow from TRD/PRD section 8.

### Stage 10: Load test and README
Run 10, 100, 500, 1000 sessions, recording events/s, consumer lag, P50/P95 latency, duplicate outcomes, errors and restart recovery time. Report real numbers only; if 1,000 is not reached, say so. Write the README with architecture, run instructions, measured results and the limitations from TRD section 14.

## HOW TO COMMUNICATE WITH ME

- Before each stage: 3–6 lines on what you will build.
- After each stage: what changed, exact commands to run, expected output, what you ran and its actual output, what is verified vs unverified.
- When blocked on a Condense unknown, ask a specific question and say what screenshot or output would answer it.
- If you find a flaw in the PRD/TRD, flag it before working around it.

## START

Begin with Stage 0. Read `PRD.md` and `TRD.md`, give me the plan, then create the skeleton and `scripts/check_kafka.py`.
