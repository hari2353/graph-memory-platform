graph-memory-usecase
====================

> Canonical location: `graph-memory-platform/examples/graph-memory-usecase/`
> (folded in from the former `hari2353/graph-memory-usecase` repo, now archived).
> Run its tests from this directory: `uv run pytest -q`.

A **real (small) application** in front of [graph-memory-platform][platform]:
a personalization loop with learners, cohorts and outcomes — the proof that
the platform's memory engineering actually changes what users see, driven
end-to-end over the deployed HTTP channels.

[platform]: https://github.com/hari2353/graph-memory-platform

What it proves
--------------

Run `uv run demo` and the app executes this story against a deployed
`platform serve` (its own tenant, its own mapping, zero platform code
imported):

| Phase | The app does | The platform does |
|---|---|---|
| 1–2 | registers itself | `platform tenancy onboard tutor-app-run-<id>` (durable registry row) |
| 3 | — | `platform serve` boots with `tutor_demo/mapping.yaml` |
| 4 | ingests skill assessments + recommendations (real envelopes) | ledger (idempotent, DLQ-backed) |
| 5 | reads recommendations | REST `/v1/context/{learner}/recos` — **identical order for every cohort** |
| 6 | emits outcomes correlated by the exact reco event ids | outcomes ride the ledger, not the graph |
| 7 | — | `platform loop run`: effectiveness tick → `(kind, target, cohort)` weight rows |
| 8 | reads again | **cohort orders diverge** — each cohort's acted-on reco is promoted |
| 8b | re-reads *mid-story* (`as_of`) | the plan as the learner saw it **then** — later facts absent, later forgets not applied; the run fails loudly if the historical slice already shows the post-loop order |
| 9 | asks *why* | MCP `explain_context` (provenance) + `get_effectiveness` (loop report) |

Run with `--report PATH` and phase 9 also writes **learner evidence cards** —
bounded Markdown per representative learner: baseline plan, mid-story plan
(named instant), after-loop plan, and the loop's attached/unattached truth —
the mastery-proof artifact, reproducible per run.

The last printouts are the money shots:

```
[8/9] the lift, end to end
      baseline order: 'skill:algebra' (both cohorts)
      run-55c4dfe6-tutor-dawn -> 'skill:algebra'        (acted_on reco promoted)
      run-55c4dfe6-tutor-dusk -> 'skill:graph-theory'   (their acted_on reco promoted)
      the app wrote none of this logic: emit, read, correlate, loop.

[9/9] why this reco? MCP provenance + the loop's own report
      explain_context: {RECOMMENDED, skill:algebra, 0.625, ['itf.reco.v1']}
      explain_context: {RECOMMENDED, skill:graph-theory, 0.375, ['itf.reco.v1']}
      get_effectiveness: {"tenant": "tutor-app-run-55c4dfe6", "reco_delivered": 8, "attached": 8, "unattached": 0}
```

Same graph, same events-emitting app, no hand-rolled ranking in the
application: the difference is produced entirely by the platform's
effectiveness loop reading ledger truth — the provenance rows even carry the
tick's multipliers (0.625 = 0.5 × 1.25 acted-on, 0.375 = 0.5 × 0.75
dismissed). Exit code is non-zero if the lift doesn't happen, so this doubles
as a live regression gate for the platform.

The whole loop: Pulsar → ledger → Cypher
----------------------------------------

`uv run whole-loop` proves the **other ingest trail** and the **serving tier**:
the same story, same valuations — but the signals reach the ledger via the
broker, and the reads come back through the graph, not just REST:

| Phase | The app does | The platform does |
|---|---|---|
| 1–3 | registers, boots `platform serve` | tenant lifecycle + serve (HTTP tier, shared with `demo`) |
| 4 | publishes the story's signals to Pulsar (`gmp.signals.<tenant>`, base64 envelopes, partition-keyed by learner) | topics + durable backlog |
| 5 | — | `platform drain-brokers`: broker → ClickHouse ledger (idempotent, DLQ-backed) |
| 6 | reads recommendations | REST — **identical for every cohort** |
| 7 | emits outcome verdicts through the broker too | drained into the ledger, attached by reco event id |
| 8 | — | `platform loop run`: `(kind, target, cohort)` multipliers from ledger truth |
| 9 | boots ClickGraph and reads **Cypher** over the projected graph | serving tier: same divergence, `0.625 / 0.375` weights visible |
| 10 | asks *why* | MCP `explain_context` + `get_effectiveness` |

Money shots from a fresh run:

```
[5/10] drain: broker -> the ClickHouse ledger (one ingest truth)
      DRAIN (broker -> ledger)
        tenant tutor-app-run-1aef1208: accepted=16 duplicates=0 rejected=0

[8b/10] re-reading the lift (loop-carried multipliers, REST tier)
   learner-ada-1    -> skill:algebra          (dawn: their acted-on reco)
   learner-bao-1    -> skill:graph-theory     (dusk: their acted-on reco)

[9/10] booting ClickGraph (serving tier); the SAME lift, read via Cypher
      cypher RECOMMENDED edges for learner-ada-1: [('skill:algebra', 0.625), ('skill:graph-theory', 0.375)]
      cypher RECOMMENDED edges for learner-bao-1: [('skill:graph-theory', 0.625), ('skill:algebra', 0.375)]
      serving tier lift: baseline 'skill:algebra' (both cohorts)
        -> dawn 'skill:algebra' (weight 0.625) / dusk 'skill:graph-theory' (weight 0.625)
```

The whole trail closes over ledger truth with the app writing **none** of it:
broker wire format, drain, projection, effectiveness multipliers, graph
projection, Cypher. Phase 9 asserts the Cypher weights equal the REST tops —
one ingest truth, three delivery channels (HTTP, MCP, Cypher over the graph).

A note on the serving read: the platform's projector writes only *user* node
rows (edges carry skill endpoints inline), so the app provisions two tiny
**read-model views** before loading the Cypher schema — edge dedup (`FINAL`)
and the skill endpoint set as nodes — both derived entirely from ledger
tables. That's serving-tier configuration, not a second ingest path.

Agents: FastMCP tools + an A2A coach
------------------------------------

The run's next tier is **conversational**: the app hosts its coach agent in
one process on port 9101 — [FastMCP][fastmcp] tools at `/mcp` and the
[a2a-sdk][a2a] agent surface (agent card at `/.well-known/agent-card.json`,
`SendMessage` JSON-RPC at `/`). The coach's brain reads the deployed
platform's REST reads, narrates plans, *delivers* recommendations into the
ledger (idempotent double-delivery is deduped by exact event id) and logs
outcome verdicts correlated by those same reco ids.

[fastmcp]: https://pypi.org/project/fastmcp/
[a2a]: https://pypi.org/project/a2a-sdk/

| Surface | Endpoint | What it gives an agent |
|---|---|---|
| MCP (FastMCP) | `POST /mcp` — `tools/call` | `get_recommendations`, `emit_recommendation`, `log_outcomes`, `get_skills` |
| A2A (a2a-sdk) | `GET /.well-known/agent-card.json` + `POST /` `SendMessage` | turns narrated from ledger truth: `{"intent": "recommend"\|"outcomes", "learner": ..., "round": ...}` |

`uv run conversation` then proves the point the whole loop exists for: the
**same A2A conversation, run twice, around one effectiveness tick**:

| Phase | What happens |
|---|---|
| 1–3 | story provenance banner → tenant + serve → story signals ingested, baseline flat |
| 4–5 | agent hosted in-process (card + FastMCP + A2A agree); round-1 turns narrate 0.500 reads |
| 6 | outcome turns per cohort representative → `platform loop run` → mirrored cells |
| 7–8 | round-2 turns narrate the NEW weights; asserts narrative changed, cohorts diverged, tops > baseline |

Money shot from a fresh arc (`tutor-conv-04b2f2b5`):

```
      loop[tutor-conv-04b2f2b5]: recos=8 attached=4 unattached=0 cells=4 weight_rows=4
        cell cohort='04b2f2b5-tutor-dawn' class='gap' ...    rate=0.667 multiplier=1.167
        cell cohort='04b2f2b5-tutor-dusk' class='gap' ...    rate=0.333 multiplier=0.833
[7/8] round 2 - the SAME A2A conversation after the loop
      [A2A] learner-ada-1: [round 2] learner-ada-1 (tutor-dawn cohort): your plan reads
            0.583 - up from 0.5: your cohort's acted-on outcome was promoted by the
            loop algebra is worth more now. ... [(scripted)]
      [A2A] learner-bao-1: [round 2] learner-bao-1 (tutor-dusk cohort): your plan reads
            0.583 - up from 0.5: ... graph-theory is worth more now. ...
```

The story material itself is **AI-invented when you wire an LLM in, honestly
scripted when you don't**: with `GMP_TUTOR_LLM_BASE_URL` (+ `_MODEL`, an
OpenAI-compatible endpoint) one call invents the run's skills, cohort names
and coaching lines; without it the deterministic story is used and every
banner says `story[scripted (no LLM configured)]` — never pretending. The
platform only ever sees contract-shaped signals, whatever the story says.

The whole picture, as one diagram
---------------------------------

[docs/diagrams/whole-flow.html](docs/diagrams/whole-flow.html) is an
auto-generated ([archify][archify]) dataflow diagram of the app's entire
arc, pinned to this repository at revision `084bf06` — every node and edge
carries the source-file citations it was drawn from. Five stages:

**Story → Publish → Ledger → Memory loop → Serving + coach.**

- **Story:** the run's skills, cohorts and coaching lines are story
  material — LLM-invented when an endpoint is configured, deterministic
  when not. Either way the generator emits contract-shaped signals.
- **Publish:** two trails leave the app — `POST /v1/signals:batch` on the
  deployed serve (HTTP) and the `gmp.signals.<tenant>` Pulsar topics
  (base64 envelopes, partition-keyed by learner).
- **Ledger:** both trails land on the same append-only ClickHouse ledger
  (`gmp.gm_edges`) — duplicates return as acks, poison goes to a DLQ.
- **Memory loop:** the serve's projector replays ledger truth continuously;
  the effectiveness tick correlates outcome verdicts to reco origins and
  writes `(kind, target, cohort)` weight rows back — round-tripping through
  the ledger only.
- **Serving + coach:** REST `/v1/context` + MCP tools, Cypher over
  ClickGraph serving views, and the A2A coach whose lines are deterministic
  narration templates reading the same ledger weights.

The end-to-end walk in numbers — `uv run conversation`, one tenant, one
loop tick between the two rounds:

| Round | Cohort tops | Second reco weight | Reads |
|---|---|---|---|
| Round 1 — fresh tenant, flat baseline | `0.500` for both cohorts | `0.500` | REST + A2A |
| Round 2 — after one `loop run` | `0.583` — each cohort's own acted-on reco promoted (rate 0.667 → ×1.167 mirrored) | `0.417` — the dismissed reco resting (×0.833) | REST + A2A, and the two cohorts now top *different* skills |

The coach's opening line changes with the ledger: round 1 says
*"delivered"*, round 2 says *"up from `0.5` ... promoted by the loop"* —
and with the LLM unset every reply tags itself `(scripted)`.

Sibling diagrams, one per repository, cross-linked:

- Platform side (adjudication → ledger → projection → loop → channels):
  [graph-memory-platform · platform-signals.html](https://github.com/hari2353/graph-memory-platform/blob/main/docs/diagrams/platform-signals.html)
- Cypher serving tier (translation → record → OTLP export to Langfuse +
  persistent schema registry):
  [clickgraph · query-tracing.html](https://github.com/hari2353/clickgraph/blob/feat/schema-persistence/docs/diagrams/query-tracing.html)

Each stage maps onto the two phase-tables above: **Publish** is the ingest
trails (`whole-loop` phases 4–5, `demo` phase 4), the **Memory loop** is the
midpoint (`whole-loop` phase 8, `demo` phase 7, `conversation` phase 6), and
**Serving + coach** carries the Cypher/MCP tier (`whole-loop` phases 6 and
9–10) plus the A2A arc's 8 phases.

[archify]: https://github.com/tt-a1i/archify

Quickstart
----------

Prerequisites: [uv][uv], Docker (for ClickHouse), and a checkout of
`graph-memory-platform` next to this repo (or `GMP_DEMO_PLATFORM_DIR`).

[uv]: https://docs.astral.sh/uv/

```bash
# 1. dev infra (one time)
docker compose -f ../graph-memory-platform/ops/compose/clickhouse.yaml up -d
docker compose -f ../graph-memory-platform/ops/compose/pulsar.yaml up -d     # whole-loop only

# 2. the whole loop (HTTP ingest -> REST -> MCP)
uv run demo

# 2b. broker trail + Cypher reads (needs the Pulsar container + a ClickGraph
#     binary; the dev one is at F:\cg\target\debug\clickgraph.exe)
uv run whole-loop

# 2c. the A2A conversation arc (hosts the coach in-process on port 9101;
#     optional: point GMP_TUTOR_LLM_BASE_URL at any OpenAI-compatible API)
uv run conversation
```

The demo boots its own `platform serve` on ports **8131/8132/8133**, provisions
this run's experiment tenant, runs the loop above, then stops the serve.
Artifact rows persist in ClickHouse — inspect them from the platform repo:

```bash
cd ../graph-memory-platform
uv run platform tenancy list
uv run platform spans --limit 5     # per-request spans the app's reads produced
uv run platform metering --limit 5  # the app's request ticks
```

Offline tests don't need any of that:

```bash
uv run pytest -m "not live"  # offline tier: generator/story/agents + client contract
uv run pytest -m live        # live tier: the loop, the whole loop, the A2A conversation arc
uv run ruff check . && uv run ruff format --check .
uv run mypy --strict src tests
```

The same two-tier process the platform uses: offline always; `-m live` as the
release gate (a plain `uv run pytest` also runs the live tier and skips it
cleanly when the platform isn't up).

Design notes
------------

- **The app is a third-party consumer.** It imports no platform code; every
  platform interaction goes over the deployed channels (ingest, REST, MCP),
  exactly like a production integration would. The only dependencies are
  `httpx` and the platform's *runtime*.
- **The mapping is the contract.** `tutor_demo/mapping.yaml` declares how the
  app's signals project into the graph — including which outcomes are loop
  truth (`itf.reco_outcome.v1` never touches the graph) and how correlation
  (`data.correlation_id`), cohorts (`data.cohort`), classes and verdicts map.
  It mirrors the platform's proven loop spec.
- **Run-scoped experiment tenants and cohorts.** Cohort ids embed the run id
  (`run-<id>-tutor-dawn`) and the run provisions its own tenant
  (`tutor-app-run-<id>`) — the same posture as a fresh experiment
  environment. Reruns are clean in the strongest sense: they inherit no prior
  ledger truth, the baseline is honestly flat, and the lift is attributable.
  Multi-tenant isolation is the platform's job; the demo leans on it instead
  of fighting history.
- **Deterministic signal generation** (`generator.py` has no clock/IO), so
  the story is testable offline and the live run is reproducible. The story
  layer (`story.py`) sits on top: the structural experiment is always
  contract-shaped, only the names/lines are story material — LLM-invented
  when an endpoint is configured, with the source printed either way.

Environment knobs
-----------------

| Variable | Meaning | Default |
|---|---|---|
| `GMP_DEMO_PLATFORM_DIR` | platform checkout to run | sibling checkout |
| `GMP_DEMO_INGEST_PORT` / `_REST_PORT` / `_MCP_PORT` | serve ports | 8131 / 8132 / 8133 |
| `GMP_CLICKHOUSE_HOST` / `GMP_CLICKHOUSE_PORT` | dev ClickHouse probe | 127.0.0.1 / 8124 |
| `GMP_CLICKHOUSE_DATABASE` / `GMP_CLICKHOUSE_USER` / `GMP_CLICKHOUSE_PASSWORD` | ledger database + creds (`gmp`) | gmp / clickhouse / e2e-ch-pass-1234 |
| `GMP_DEMO_NODES_TABLE` / `GMP_DEMO_EDGES_TABLE` | projected graph tables the serving tier reads | gm_nodes / gm_edges |
| `GMP_PULSAR_ADMIN_URL` / `GMP_PULSAR_CONTAINER` | dev broker (whole-loop) | 127.0.0.1:8099 / gmp-dev-pulsar |
| `GMP_DEMO_CG_PORT` / `GMP_DEMO_CG_BINARY` | ClickGraph serving tier (whole-loop) | 7478 / F:\cg\target\debug\clickgraph.exe |
| `GMP_TUTOR_AGENT_PORT` | the in-process agent surface (`uv run conversation`, `tutor-agent`) | 9101 |
| `GMP_TUTOR_LLM_BASE_URL` / `_API_KEY` / `_MODEL` | optional OpenAI-compatible story maker (agents) | unset → scripted fallback |

License
-------

Apache-2.0 — see [LICENSE](LICENSE).
