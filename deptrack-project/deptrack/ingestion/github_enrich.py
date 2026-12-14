"""Stage 1b: enrich packages with GitHub repository health (stars, archived, last push).

Designed for the free tier: never-fetched repos first, oldest-refreshed next, conditional
requests via ETag, and a hard stop when the rate limit is reached. Whatever is left over is
picked up by the next scheduled run.
"""
import logging

import requests

from .. import config, db, kafka_io
from ..clients.github import GitHubClient, RateLimited

log = logging.getLogger(__name__)


def run(max_repos=None):
    kafka_io.ensure_topics()
    client = GitHubClient(config.GITHUB_TOKEN)
    budget = max_repos or config.GITHUB_MAX_REPOS
    try:
        core = client.sync_rate_limit().get("core", 0)
        log.info("GitHub core quota remaining: %s (token=%s)", core, bool(config.GITHUB_TOKEN))
        budget = min(budget, max(core - 5, 0))
    except requests.RequestException as e:
        log.warning("could not read rate limit: %s", e)

    rows = db.fetch_all(
        """SELECT p.repo_full_name AS full_name, s.etag
           FROM (SELECT DISTINCT repo_full_name FROM packages WHERE repo_full_name IS NOT NULL) p
           LEFT JOIN ingest_state s ON s.source = 'github' AND s.key = p.repo_full_name
           WHERE s.last_fetched IS NULL OR s.last_fetched < now() - (%s * interval '1 hour')
           ORDER BY s.last_fetched NULLS FIRST""",
        (config.GITHUB_TTL_HOURS,),
    )
    log.info("%d repos due for refresh, budget=%d", len(rows), budget)

    producer = kafka_io.EventProducer()
    stats = {"published": 0, "not_modified": 0, "gone": 0, "errors": 0, "deferred": 0}
    touched = []
    for i, row in enumerate(rows):
        if i >= budget:
            stats["deferred"] = len(rows) - i
            break
        try:
            res = client.get_repo(row["full_name"], row["etag"])
        except RateLimited as e:
            log.warning("%s -> deferring %d repos to the next run", e, len(rows) - i)
            stats["deferred"] = len(rows) - i
            break
        except requests.RequestException as e:
            log.warning("github %s failed: %s", row["full_name"], e)
            stats["errors"] += 1
            continue
        if res["status"] == "ok":
            producer.send(config.TOPIC_GITHUB, row["full_name"], res["payload"], source="github")
            stats["published"] += 1
            touched.append((row["full_name"], res["etag"]))
        elif res["status"] == "not_modified":
            stats["not_modified"] += 1
            touched.append((row["full_name"], res["etag"]))
        else:
            stats["gone"] += 1
            touched.append((row["full_name"], None))
    producer.flush()
    db.mark_fetched("github", touched)
    log.info("github enrichment: %s", stats)
    return stats
