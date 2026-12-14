"""Stage 2: validate -> deduplicate -> upsert into PostgreSQL (one transaction per batch)."""
import json
import logging
from collections import Counter

from psycopg2.extras import execute_values

from . import config, db, kafka_io
from .utils import payload_hash
from .validation import ValidationError, validate_github, validate_osv, validate_registry

log = logging.getLogger(__name__)

VALIDATORS = {
    config.TOPIC_REGISTRY: validate_registry,
    config.TOPIC_GITHUB: validate_github,
    config.TOPIC_OSV: validate_osv,
}


def _upsert_registry(cur, items):
    rows = [
        (c["ecosystem"], c["name"], c["version"], c["summary"], c["license"], c["repo_url"],
         c["repo_full_name"], c["deprecated"], c["last_release_at"], c["release_count"])
        for c in items
    ]
    execute_values(
        cur,
        """INSERT INTO packages (ecosystem, name, latest_version, summary, license, repo_url,
                                 repo_full_name, deprecated, last_release_at, release_count)
           VALUES %s
           ON CONFLICT (ecosystem, name) DO UPDATE SET
             latest_version=EXCLUDED.latest_version, summary=EXCLUDED.summary,
             license=EXCLUDED.license, repo_url=EXCLUDED.repo_url,
             repo_full_name=EXCLUDED.repo_full_name, deprecated=EXCLUDED.deprecated,
             last_release_at=EXCLUDED.last_release_at, release_count=EXCLUDED.release_count,
             updated_at=now()""",
        rows,
    )
    # dependency edges are replaced wholesale for each refreshed package
    cur.execute(
        "DELETE FROM dependencies WHERE (ecosystem, package) IN %s",
        (tuple((c["ecosystem"], c["name"]) for c in items),),
    )
    edges = [
        (c["ecosystem"], c["name"], d["name"], d["spec"]) for c in items for d in c["dependencies"]
    ]
    if edges:
        execute_values(
            cur,
            "INSERT INTO dependencies (ecosystem, package, depends_on, spec) VALUES %s "
            "ON CONFLICT DO NOTHING",
            edges,
        )


def _upsert_github(cur, items):
    rows = [
        (c["full_name"], c["stars"], c["forks"], c["open_issues"], c["archived"],
         c["disabled"], c["pushed_at"], c["license"])
        for c in items
    ]
    execute_values(
        cur,
        """INSERT INTO github_repos (full_name, stars, forks, open_issues, archived, disabled,
                                     pushed_at, license)
           VALUES %s
           ON CONFLICT (full_name) DO UPDATE SET
             stars=EXCLUDED.stars, forks=EXCLUDED.forks, open_issues=EXCLUDED.open_issues,
             archived=EXCLUDED.archived, disabled=EXCLUDED.disabled,
             pushed_at=EXCLUDED.pushed_at, license=EXCLUDED.license, updated_at=now()""",
        rows,
    )


def _upsert_osv(cur, items):
    keys = tuple((c["ecosystem"], c["name"]) for c in items)
    cur.execute("DELETE FROM vulnerabilities WHERE (ecosystem, package) IN %s", (keys,))
    rows = [
        (v["id"], c["ecosystem"], c["name"], v["summary"], v["severity"], v["severity_weight"],
         v["published"], v["modified"], v["fixed_version"], v["aliases"])
        for c in items for v in c["vulns"]
    ]
    if rows:
        execute_values(
            cur,
            """INSERT INTO vulnerabilities (vuln_id, ecosystem, package, summary, severity,
                   severity_weight, published, modified, fixed_version, aliases)
               VALUES %s ON CONFLICT DO NOTHING""",
            rows,
        )
    execute_values(
        cur,
        """UPDATE packages p SET total_vuln_count = v.n
           FROM (VALUES %s) AS v(eco, name, n)
           WHERE p.ecosystem = v.eco AND p.name = v.name""",
        [(c["ecosystem"], c["name"], c["total_vulns_ever"]) for c in items],
    )


UPSERTS = {
    config.TOPIC_REGISTRY: _upsert_registry,
    config.TOPIC_GITHUB: _upsert_github,
    config.TOPIC_OSV: _upsert_osv,
}


def process(envelopes) -> Counter:
    """Validate, dedupe and persist one batch of envelopes. Returns counters."""
    stats = Counter()
    latest = {}  # (topic, key) -> (hash, clean); last event wins inside a batch
    rejects = []
    for env in envelopes:
        topic, key = env.get("topic"), env.get("key")
        try:
            if "_bad" in env:
                raise ValidationError("undecodable message")
            if topic not in VALIDATORS:
                raise ValidationError(f"unexpected topic {topic!r}")
            if not key:
                raise ValidationError("missing key")
            clean = VALIDATORS[topic](env.get("payload"))
            latest[(topic, key)] = (payload_hash(topic, key, env["payload"]), clean)
        except ValidationError as e:
            stats["rejected"] += 1
            rejects.append((topic, key, str(e), json.dumps(env.get("payload", env.get("_bad")), default=str)))
    stats["received"] = len(envelopes)

    with db.cursor() as cur:
        if rejects:
            execute_values(
                cur, "INSERT INTO rejected_events (source, key, reason, payload) VALUES %s",
                rejects, template="(%s, %s, %s, %s::jsonb)",
            )
        if latest:
            rows = [(t, k, h) for (t, k), (h, _) in latest.items()]
            changed = execute_values(
                cur,
                """INSERT INTO ingest_dedup (source, key, payload_hash) VALUES %s
                   ON CONFLICT (source, key) DO UPDATE
                     SET payload_hash = EXCLUDED.payload_hash, last_seen = now()
                     WHERE ingest_dedup.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash
                   RETURNING source, key""",
                rows, fetch=True,
            )
            changed = {(s, k) for s, k in changed}
            stats["duplicates"] = len(latest) - len(changed)
            by_topic = {}
            for (topic, key), (_, clean) in latest.items():
                if (topic, key) in changed:
                    by_topic.setdefault(topic, []).append(clean)
            for topic, items in by_topic.items():
                UPSERTS[topic](cur, items)
                stats[f"stored:{topic.rsplit('.', 1)[-1]}"] += len(items)
    return stats


def run(topics=("registry", "github", "osv"), idle_timeout=20.0):
    names = [config.TOPIC_ALIASES[t] for t in topics]
    kafka_io.ensure_topics()
    stats = kafka_io.drain(names, process, idle_timeout=idle_timeout)
    log.info("store finished: %s", dict(stats))
    return stats
