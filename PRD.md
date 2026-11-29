# FirstTry — Product Requirements Document (PRD)

**Event:** Configure 2026 hackathon · **Platform:** Condense (Zeliot) · **Category:** EV Battery & Charging Intelligence
**Team:** Team Rocket · **Version:** 1.0 · **Date:** 2026-11-28

---

## 1. Problem

A depot operator who owns both EVs and chargers receives "low charging power" alerts. Today a threshold alert (`power < X for Y seconds`) often triggers a technician dispatch. But low delivered power has several very different causes:

1. The **vehicle** is asking for less power (battery nearly full, hot, or throttled by its BMS).
2. The **charger** is failing to deliver what it offered.
3. The **site** is limiting power (load management or derating).
4. The evidence is **stale, missing, or contradictory**.

Only cause 2 (and sometimes 3) justifies sending a technician. A threshold on one number cannot tell them apart, so operators pay for unnecessary dispatches and still miss silent telemetry failures.

## 2. Product

FirstTry is a real-time EV charging assurance system. It correlates two independent streams (vehicle telemetry and EVSE telemetry) inside Condense and emits one actionable **assurance event** per charging session: a diagnosis, a confidence level, the supporting evidence, and a recommended action. When evidence is stale or conflicting, it abstains (`UNKNOWN`) rather than guessing.

### Headline demo
Charger offers 120 kW, vehicle requests 35 kW, charger delivers 34 kW. A conventional alert says "low power, dispatch." FirstTry says `VEHICLE_LIMITED`, `NO_TECHNICIAN_DISPATCH`. One false dispatch avoided.

## 3. Users

| User | Need |
|---|---|
| Depot NOC operator (primary) | Know within seconds whether to dispatch, with evidence |
| Driver / fleet driver | Plain-language status, no notification spam |
| Maintenance planner | Tickets only for real charger/supply faults |
| Hackathon judges | Visible proof that Condense does the stream-processing work |

## 4. Goals and non-goals

**Goals**
- Real correlation of two independently keyed streams in Condense.
- A three-number diagnosis (offered, requested, delivered) with tolerances and persistence.
- Stale detection that works even when a stream goes completely silent.
- Duplicate, out-of-order and late-event handling.
- An honest, measured baseline comparison on identical fixtures.

**Non-goals**
- Machine learning, or any claim of real-world savings. All numbers are synthetic and labelled so.
- Exactly-once delivery. We provide at-least-once with deterministic IDs and idempotent consumers.
- A polished UI (P2).

## 5. Functional requirements

### FR-1 Ingestion
- Vehicle stream: `VEHICLE_TELEMETRY`, keyed by `vehicle_id`.
- EVSE stream: `EVSE_TELEMETRY`, keyed by `connector_id`.
- The streams are intentionally keyed differently and carry no shared session ID.
- A coordinated synthetic generator produces both, with jitter, clock skew, duplicates, out-of-order events and scenario injection.

### FR-2 Correlation
- Match on `site_id` + `id_tag`, a valid transaction, and event times within a configurable window (default 10 s).
- The match must resolve to a unique candidate vehicle. Otherwise emit an unresolved-correlation record to the DLQ and never guess.
- `session_id` is derived deterministically after correlation from `connector_id` + `transaction_id`.
- Preserve both source timestamps and both source event IDs.

### FR-3 Diagnosis
Classes: `HEALTHY`, `VEHICLE_LIMITED`, `DELIVERY_LOSS`, `SUPPLY_LIMITED`, `UNKNOWN`.
- Uses offered, requested and delivered power.
- Tolerance: `max(5 kW, 10% of reference)`, configurable.
- Requires persistence over a configurable interval before emitting a non-`UNKNOWN` diagnosis.
- Never diagnoses stale data. Never diagnoses a charger fault from low offered power alone.

### FR-4 Stale detection
- A stream is stale if no event has arrived within the freshness threshold (default 5 s).
- Must trigger on a fully silent stream, using processing-time ticks and not only event-time watermarks.

### FR-5 Assurance events
- Deterministic identity and revision numbers (supports repeated delivery).
- Fields: session, attempt, revision, site, vehicle, connector, diagnosis, confidence, the three power values, recommended action, evidence status, event time.

### FR-6 Consumers (three-way routing)
1. **Operations UI:** active sessions, diagnosis, evidence, action, KPIs, and the split-screen baseline comparison.
2. **Driver notification:** only on diagnosis changes that matter to the driver.
3. **Ticketing webhook:** tickets only for confirmed `DELIVERY_LOSS` or a persistent `SUPPLY_LIMITED`. Never for `VEHICLE_LIMITED`.

### FR-7 KPI aggregation
60-second tumbling window per site. Counts unique terminal session outcomes (not raw messages): completed, healthy, vehicle-limited, delivery-loss, supply-limited, unknown, false dispatches avoided, average diagnosis latency, first-attempt success rate.

### FR-8 Dead-letter queue
Malformed or unresolvable events go to the DLQ with the original payload, source topic, error type, error message and processing timestamp.

### FR-9 Failure injection
One-click scenarios: healthy, vehicle-limited, delivery loss, stale vehicle, stale EVSE, duplicates, out-of-order, conflicting measurements. Ambiguous evidence must produce an abstention.

### FR-10 Baseline comparison
An honest conventional-NOC baseline (`power < X for Y s → alert`) is run over the same fixtures. Compare correct-diagnosis time, false dispatches, missed stale conditions and ambiguous cases. Results come from the test harness only.

### FR-11 Load test
10, 100, 500, then 1,000 concurrent synthetic sessions. Record events/s, consumer lag, P50/P95 latency, duplicate outcomes, errors and restart recovery time. Do not claim a target until it is measured.

## 6. Priorities

| Tier | Items |
|---|---|
| **P0 (never cut)** | Real two-stream correlation, three-number diagnosis, stale detection, dedupe, assurance events, baseline comparison |
| **P1** | Three-way routing, live failure injection, DLQ, windowed KPIs |
| **P2** | Rich UI, EWMA detector, operator queue, trace downloads, external dataset replay |

## 7. Success metrics (all synthetic, from the same fixtures for both systems)

1. False dispatches avoided: baseline vs FirstTry.
2. Time to correct diagnosis: baseline vs FirstTry.
3. Stale conditions missed: baseline vs FirstTry.
4. Ambiguous cases: abstained correctly, not misdiagnosed.
5. Load test: measured throughput and latency at each session tier.

## 8. Demo script (5 minutes)

| Time | Content |
|---|---|
| 0:00–0:45 | Problem: low power is not necessarily a charger fault |
| 0:45–1:45 | Vehicle-limited (120/35/34): baseline false alarm vs FirstTry correct, dispatch avoided |
| 1:45–2:45 | Delivery loss (120/100/20): evidence, diagnosis, ticket created |
| 2:45–3:45 | Stop vehicle telemetry: stale timeout, `UNKNOWN`, no unsupported diagnosis |
| 3:45–4:30 | Live Condense pipeline: topics, transforms, logs, KPI output |
| 4:30–5:00 | Measured impact numbers, labelled synthetic |

## 9. Risks

| Risk | Mitigation |
|---|---|
| Condense app runtime model unclear (consume/produce conventions, state, timers) | Pure-Python core logic + thin Kafka adapters; verify runtime early; fallback described in TRD |
| IDE has no reliable PyPI access | Develop locally in Antigravity; publish to Condense with `requirements.txt` |
| 30-minute topic retention limits replay | Bounded state design; recovery replays at most the retention window |
| No verified HTTP sink | One small webhook adapter service |
| ~6 days left at time of writing | P0 first, strict gates |

## 10. Definition of done
See the checklist in TRD section 13.
