# DepTrack – dependency intelligence pipeline

Collects package releases, dependency metadata and vulnerability records for 1,000+ open-source
packages (PyPI + npm), builds the dependency graph with PySpark, and scores every package with a
0–100 risk score. Orchestrated by Airflow, streamed through Kafka, stored in PostgreSQL, all in Docker.

```
 PyPI ─┐                                                    ┌─► graph_metrics
 npm  ─┼─► Python producers ─► Kafka ─► consumer ─► PostgreSQL ─► PySpark ─┤
 GitHub┤   (stage 1)          3 topics  validate     raw tables  (stage 3)  └─► risk_scores (+ history)
 OSV  ─┘                               dedupe (stage 2)                         ─► quality gate (stage 4)
                         everything scheduled by one Airflow DAG
```

| Resume claim | Where it lives |
|---|---|
| 4+ APIs (GitHub, PyPI, npm, OSV) | `deptrack/clients/` |
| 1,000+ packages | BFS crawl in `ingestion/registry.py` (defaults: up to 700 PyPI + 900 npm) |
| PySpark dependency graph, vulnerable/deprecated detection | `spark/graph.py`, `spark/process.py` |
| Risk score from 5+ health indicators | `scoring.py` – six indicators (vulnerabilities, transitive exposure, staleness, deprecation/archived, repo activity, metadata hygiene) |
| Airflow incremental ingestion | `dags/deptrack_pipeline.py` + `ingest_state` table (TTL + ETags) |
| Validation, dedup, PostgreSQL storage, 3+ stages | `validation.py`, `store.py` (dead-letter table `rejected_events`, hash dedup), 4 DAG stages |

## Quick start

```bash
cp .env.example .env        # paste a free GitHub token into GITHUB_TOKEN (see below)
make up                     # builds the Airflow image, starts Postgres + Kafka + Airflow
# Airflow UI: http://localhost:8080  (admin / admin) – DAG "deptrack_pipeline" is unpaused
make trigger                # or press play in the UI
make report                 # top risky packages once the run finishes
make psql                   # explore: SELECT * FROM risk_scores ORDER BY risk_score DESC LIMIT 20;
```
First run takes a while (it makes a few thousand registry calls). Later runs are incremental.

### Free GitHub API
GitHub's REST API is free. Unauthenticated you get 60 requests/hour; a **free personal access
token with no scopes** gives 5,000/hour. Create one at GitHub → Settings → Developer settings →
Personal access tokens → Tokens (classic), tick nothing, and put it in `.env`.
The pipeline works either way: it fetches never-seen repos first, then the stalest ones, uses ETag
conditional requests, and stops cleanly when the quota is gone – leftovers are picked up next run
(`GITHUB_MAX_REPOS_PER_RUN` defaults to 45 without a token, 1500 with one).
GitHub is used for (a) repository health: stars, archived flag, last push, and (b) discovering extra
seed packages through the search API (set `GITHUB_DISCOVER=0` to disable).

## Stages
1. **Ingest** (`ingest-registry`, `ingest-github`, `ingest-osv`) – producers publish raw events to
   Kafka topics `deptrack.raw.{registry,github,osv}` (idempotent producer, `acks=all`).
2. **Validate / dedupe / store** (`store`) – schema + sanity checks, invalid events go to
   `rejected_events`; unchanged payloads are skipped by hash; valid ones are upserted in one
   transaction and the Kafka offset is committed only afterwards (at-least-once, idempotent).
3. **Graph + risk** (`process`) – PySpark builds the dependency graph, computes transitive
   dependencies/dependents (iterative semi-naive closure, cycle-safe, depth ≤ `SPARK_MAX_DEPTH`),
   exposure to vulnerable/deprecated packages, and the risk score; results are written to
   `graph_metrics`, `risk_scores`, `risk_score_history`.
4. **Quality gate** (`check`, `report`) – fails the run on empty/inconsistent output, warns when
   below the package target, writes `reports/top_risks.csv`.

## Risk score
`score = 100 × Σ weight × indicator` (each indicator 0..1, higher = worse)

| Indicator | Weight | Signal |
|---|---|---|
| vulnerability | 0.30 | OSV advisories affecting the **latest** release (severity-weighted) |
| exposure | 0.20 | vulnerable packages in the transitive dependency tree |
| staleness | 0.15 | days since last release (0 at ≤180 d, 1 at ≥1095 d) |
| deprecation | 0.15 | deprecated / yanked / "Inactive" package, or archived repo |
| maintenance | 0.10 | days since last repo push (0 at ≤365 d, 1 at ≥1460 d) |
| hygiene | 0.10 | missing license, missing source-repo link |

Tiers: ≥70 CRITICAL, ≥45 HIGH, ≥25 MEDIUM, else LOW. Unknown dates score a neutral 0.5.
Weights/thresholds live in `deptrack/scoring.py`.

## Useful commands
```bash
python -m deptrack.cli --help     # every stage can also be run by hand (needs deps + env vars)
python -m pytest -q               # 24 tests (scoring, validation, parsers, Spark graph)
```

## Known limitations (be upfront about these in interviews)
* Vulnerabilities are checked for each package's **latest** version only (OSV also gives a historical count).
* Only runtime dependencies are followed (no PyPI extras, no npm dev/peer deps). Version
  constraints are stored but not resolved; the graph is "package → package", not "version → version".
* Spark runs in `local[*]` mode inside the Airflow container – fine for thousands of packages;
  point `master` at a cluster to scale further.
* Legacy npm packages with upper-case names are skipped (names are lower-cased).
