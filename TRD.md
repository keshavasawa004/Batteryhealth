# FirstTry — Technical Requirements Document (TRD)

**Version:** 1.0 · **Date:** 2026-11-28 · **Companion:** PRD.md

---

## 1. Verified facts vs. unverified assumptions

### Verified (from the user's Condense screenshots and docs)
| Item | Value |
|---|---|
| Kafka bootstrap | `20.219.168.118:9093` |
| Security protocol | `SASL_PLAINTEXT` |
| SASL mechanism | `SCRAM-SHA-512` |
| Username | `team-rocket` |
| Password | supplied via environment variable `KAFKA_PASSWORD` only. Never in code, files or chat. |
| Topic ACL | PREFIXED `team-rocket_` (WRITE, DESCRIBE, DESCRIBE_CONFIGS, DELETE seen; remaining rows not yet seen) |
| Topics created | 6 (listed below), each 2 partitions, replication factor 1 |
| Retention | about 30 minutes (0.0208 days) |
| Data Simulator | Fixed datasets only (Industrial, Soil, Telematics, Wearable, Credit Card), min 1000 ms, no custom payload or key. **Not usable** for our streams. |
| Create Application | Name (max 32 chars) + language (Python, JavaScript, C/C++, Java, Go). Opens a VS Code-style web IDE with Add Variables, Expose HTTPS/TCP toggles, Publish Application. |
| IDE network | pip to PyPI times out / SSL EOF from inside the Condense IDE |

### Unverified (do not assume)
- How a published Condense app receives and emits Kafka messages (template, env var names, wrapper SDK).
- Whether `requirements.txt` is installed at publish/build time, and whether it has PyPI access.
- Whether `GROUP` ACLs (READ) exist for consumer groups.
- Whether a laptop can reach `20.219.168.118:9093`.
- Persistent state, processing-time timers, HTTP/webhook output, multiple instances.

Every unverified item is a checklist task in Phase 0 and must be answered with evidence before dependent work begins.

## 2. Topics

| Purpose | Topic | Key |
|---|---|---|
| Vehicle raw | `team-rocket_firsttry_vehicle_raw` | `vehicle_id` |
| EVSE raw | `team-rocket_firsttry_evse_raw` | `connector_id` |
| Correlated | `team-rocket_firsttry_correlated` | `session_id` |
| Assurance | `team-rocket_assurance-events` | `session_id` |
| KPIs | `team-rocket_firsttry_kpis` | `site_id` |
| DLQ | `team-rocket_firsttry_dlq` | source topic + key |

All topic names are read from environment variables, never hardcoded in logic.

## 3. Architecture

```
generator ──► vehicle_raw ─┐
                           ├─► [firsttry-correlate] ─► correlated ─► [firsttry-diagnose] ─► assurance-events
generator ──► evse_raw ────┘            │                                   │      │
                                        └──► dlq ◄──────────────────────────┘      ├─► [firsttry-aggregate] ─► kpis
                                                                                   ├─► backend (SSE) ─► Operations UI
                                                                                   └─► adapter ─► driver notification + ticket webhook
```

### Design principle: pure core + thin adapters
All logic lives in pure Python functions/classes with **no Kafka imports** (`core/`). Kafka I/O lives in small adapters. Consequences:
- Everything is unit-testable and fixture-testable without a broker.
- The same core can run locally against Kafka, in the in-memory harness, or inside a published Condense app.
- If the Condense runtime imposes its own consume/produce wrapper, only the adapter changes.

## 4. Repository layout

```
firsttry/
├── core/                  # pure logic, no Kafka
│   ├── schemas.py         # validation + dataclasses
│   ├── config.py          # env-driven thresholds
│   ├── dedupe.py          # bounded LRU/TTL id set
│   ├── join.py            # correlation engine
│   ├── rules.py           # three-number diagnosis
│   ├── session_state.py   # per-session persistence + stale ticks
│   ├── baseline.py        # conventional NOC rule
│   └── kpis.py            # tumbling-window aggregation
├── adapters/
│   ├── kafka_io.py        # producer/consumer builders (SCRAM) + helpers
│   └── memory_io.py       # in-memory bus for tests/harness
├── generator/             # main.py, scenarios.py, vehicle.py, evse.py
├── correlate/main.py      # firsttry-correlate entrypoint
├── diagnose/main.py       # firsttry-diagnose entrypoint
├── aggregate/main.py      # firsttry-aggregate entrypoint
├── dispatcher/main.py     # webhook + driver-notification adapter
├── backend/main.py        # FastAPI, SSE stream of assurance events + KPIs
├── frontend/              # split-screen UI (P2 polish)
├── harness/               # fixture runner: baseline vs FirstTry metrics
├── tests/
├── schemas/               # vehicle.json, evse.json, assurance.json
├── requirements.txt
├── .env.example           # names only, no secrets
└── README.md
```

## 5. Kafka client configuration

```python
{
  "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],     # 20.219.168.118:9093
  "security.protocol": "SASL_PLAINTEXT",
  "sasl.mechanism": "SCRAM-SHA-512",
  "sasl.username": os.environ["KAFKA_USERNAME"],           # team-rocket
  "sasl.password": os.environ["KAFKA_PASSWORD"],
}
```
Client library: `confluent-kafka`. Fallback: `kafka-python` (verify its SCRAM-SHA-512 support before relying on it).

Consumers: `enable.auto.commit=False`, commit after successful processing and emit (at-least-once). Consumer group IDs must satisfy the group ACL (see Phase 0; likely prefixed `team-rocket`).

## 6. Event schemas

### Vehicle (`schemas/vehicle.json`)
`schema_version, event_id, event_type="VEHICLE_TELEMETRY", event_time (ISO-8601 UTC), vehicle_id, site_id, id_tag, seq, soc_pct (0–100), battery_temp_c, requested_kw (≥0)`

### EVSE (`schemas/evse.json`)
`schema_version, event_id, event_type="EVSE_TELEMETRY", event_time, connector_id, site_id, id_tag, transaction_id, seq, status, offered_kw (≥0), delivered_kw (≥0)`

### Correlated
`schema_version, session_id, vehicle_id, connector_id, transaction_id, site_id, soc_pct, battery_temp_c, requested_kw, offered_kw, delivered_kw, vehicle_event_id, evse_event_id, vehicle_event_time, evse_event_time, correlated_at`

### Assurance (`schemas/assurance.json`)
`event_id, session_id, attempt_id, revision, site_id, vehicle_id, connector_id, diagnosis, confidence, offered_kw, requested_kw, delivered_kw, recommended_action, evidence_status, baseline_would_dispatch (shadow field, see 9), event_time, emitted_at`

`event_id = f"{session_id}:{attempt_id}:{revision}"` (deterministic, so replays overwrite rather than duplicate).

Validation failures raise typed errors that map to DLQ `error_type`: `MISSING_FIELD`, `INVALID_POWER`, `INVALID_TIMESTAMP`, `UNKNOWN_SCHEMA_VERSION`, `UNRESOLVED_CORRELATION`, `AMBIGUOUS_CORRELATION`, `INVALID_JSON`.

## 7. Correlation engine (`core/join.py`)

State (all bounded, TTL-evicted):
- `latest_vehicle[(site_id, id_tag)] → {vehicle_id: latest event}`
- `latest_evse[connector_id] → latest event`
- `bindings[session_id] → vehicle_id` (confirmed sessions)
- `seen_ids` (dedupe set per stream)

Algorithm on each event:
1. Validate; invalid → DLQ.
2. Dedupe by `event_id` (and drop `seq` regressions per entity, counting as out-of-order).
3. Update latest state. If an EVSE event arrives with a `transaction_id`, look up vehicle candidates with the same `(site_id, id_tag)` whose `event_time` is within `CORRELATION_WINDOW_S` of the EVSE `event_time`.
4. Exactly one candidate → create/confirm binding, emit a correlated event. Zero candidates → hold until the window expires, then DLQ `UNRESOLVED_CORRELATION`. More than one → DLQ `AMBIGUOUS_CORRELATION`, no guess.
5. Once bound, subsequent vehicle events for the bound `vehicle_id` pair with the latest EVSE event for that connector, within the window.
6. Out-of-order protection: ignore any event older than the latest accepted event for that entity. Late events beyond `LATE_TOLERANCE_S` go to the DLQ as `LATE_EVENT`.
7. Output key is `session_id = f"{connector_id}|{transaction_id}"`.

Limitation to document: correlate runs as a **single instance** subscribing to both raw topics, because the two topics are keyed differently and are not co-partitioned. Scaling out would require a repartition step.

## 8. Diagnosis (`core/rules.py`, `core/session_state.py`)

```
tol(x) = max(MIN_TOL_KW, REL_TOL * x)          # defaults 5 kW, 0.10
```
Evaluation order (first match wins), given a correlated reading:
1. **Stale**: vehicle or EVSE age (processing time) greater than `FRESHNESS_S` → `UNKNOWN`, evidence `STALE_VEHICLE` / `STALE_EVSE` / `STALE_BOTH`.
2. **Inconsistent**: any value negative or non-finite, `delivered > offered + tol(offered)`, or `delivered > requested + tol(requested)` → `UNKNOWN`, evidence `CONFLICTING`.
3. **SUPPLY_LIMITED**: `offered < requested - tol(requested)` and `|delivered - offered| ≤ tol(offered)`. Action: `INVESTIGATE_SUPPLY` (not an immediate dispatch; derating vs malfunction needs context).
4. **VEHICLE_LIMITED**: `requested < offered - tol(offered)` and `|delivered - requested| ≤ tol(requested)`. Action: `NO_TECHNICIAN_DISPATCH`.
5. **DELIVERY_LOSS**: `delivered < min(offered, requested) - tol(min(offered, requested))`. Action: `DISPATCH_TECHNICIAN`.
6. **HEALTHY**: offered, requested and delivered mutually consistent. Action: `NONE`.
7. Anything else → `UNKNOWN` (ambiguous).

**Persistence:** a candidate diagnosis is emitted only after it has held for `PERSISTENCE_S` (default 5 s) of fresh readings. `revision` increments whenever the emitted diagnosis changes. `attempt_id` increments when a new transaction begins on the same connector/vehicle pair.

**Silent-stream detection:** the diagnose consumer loop calls `poll(timeout=1s)` and on every iteration (message or not) runs `tick(now)`, which re-evaluates all active sessions against `FRESHNESS_S`. If the runtime forbids a custom loop, the fallback is a heartbeat tick event published to the correlated topic. Do not rely on event-time watermarks alone.

**Confidence:** `HIGH` when all three readings are fresh and the diagnosis held for at least 2× `PERSISTENCE_S`; `MEDIUM` otherwise; `LOW` for `UNKNOWN`.

## 9. Baseline (`core/baseline.py`) and harness

Baseline rule: `delivered_kw < BASELINE_X_KW` continuously for `BASELINE_Y_S` → alert and recommend dispatch. Defaults (X = 50 kW, Y = 5 s) are fixed **before** running experiments and recorded in the README. The harness also reports sensitivity across a range of X values so results are not cherry-picked.

The baseline never sees requested power, as in a real conventional NOC. Its recommendation is computed from the same fixture, and `baseline_would_dispatch` is attached to each assurance event as a shadow field so the KPI job can count false dispatches avoided.

The harness runs fixtures through both systems in memory and prints the comparison table (correct-diagnosis time, false dispatches, missed stale conditions, ambiguous cases) with a `SYNTHETIC` label.

## 10. KPI aggregator (`core/kpis.py`)

- Tumbling 60 s window keyed by `site_id`, using processing time for window close and event time for attribution (document which).
- Counts **unique terminal outcomes**: dedupe by `(session_id, attempt_id)`, take the highest revision.
- Outputs per window: completed, healthy, vehicle_limited, delivery_loss, supply_limited, unknown, false_dispatches_avoided, avg_diagnosis_latency_ms, first_attempt_success_rate.

## 11. Generator (`generator/`)

- Models N concurrent sessions, each with a vehicle and a connector, a shared `site_id`, `id_tag` and `transaction_id`.
- Scenarios: `healthy`, `vehicle_limited` (120/35/34), `delivery_loss` (120/100/20), `stale_vehicle`, `stale_evse`, `duplicates`, `out_of_order`, `conflicting`, plus randomized mixes.
- Realism: randomized intervals, jitter, clock skew, duplicate delivery, overlapping faults, ambiguous evidence.
- Control: CLI flags and a small HTTP control endpoint (`POST /scenario`) for one-click injection from the UI.
- Deterministic seed option for reproducible fixtures.

## 12. Consumers

- **backend/**: FastAPI; consumes assurance + KPI topics; exposes `GET /events` (SSE), `GET /sessions`, `POST /scenario` (proxy to generator).
- **dispatcher/**: consumes assurance events. Idempotent on `event_id`. Driver notification only on meaningful diagnosis changes. Ticket webhook only for `DELIVERY_LOSS` and persistent `SUPPLY_LIMITED`; never for `VEHICLE_LIMITED`. Webhook target is an env var; a local mock receiver is included for demo.
- **frontend/**: split screen. Left: conventional NOC (power, threshold alert, dispatch recommendation). Right: FirstTry (requested/offered/delivered, evidence, diagnosis, action). Counters: false dispatches avoided and time to diagnosis, labelled SYNTHETIC.

## 13. Test plan and definition of done

Tests (`pytest`, no broker required unless marked `integration`):
- `test_correlation.py`: unique match, no match, ambiguous match, window boundary, cross-site isolation.
- `test_diagnosis.py`: each class, tolerance boundaries, persistence, revisions.
- `test_stale.py`: silent stream triggers `UNKNOWN` via tick.
- `test_duplicates.py`: duplicate and out-of-order events do not change outcomes.
- `test_dlq.py`: each error type.
- `test_kpis.py`: unique terminal counting, window boundaries.
- `test_load.py`: 10 / 100 / 500 / 1000 sessions; records throughput and latency.

Definition of done (mirrors the project spec):
- [ ] Vehicle and EVSE streams work and are independently keyed
- [ ] Real correlation; session IDs created after correlation
- [ ] Diagnosis works; stale detection works with a fully silent stream
- [ ] Duplicate and out-of-order handling works
- [ ] Assurance events published; at least one downstream consumer receives them
- [ ] KPI aggregation works; DLQ works
- [ ] Baseline comparison and failure injection work
- [ ] Load test has measured results
- [ ] README explains architecture and limitations
- [ ] Demo rehearsed

## 14. Known limitations (to state in the README)
- Single correlate instance; at-least-once only; state rebuilt from at most about 30 minutes of retained data after restart.
- All metrics synthetic. Baseline thresholds are a stated assumption.
- Derating vs malfunction cannot be separated without site context, so `SUPPLY_LIMITED` recommends investigation, not dispatch.
