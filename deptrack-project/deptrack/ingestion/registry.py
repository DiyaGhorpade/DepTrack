"""Stage 1a: crawl PyPI + npm breadth-first from seeds, publishing raw events to Kafka.

Incremental: packages fetched within REGISTRY_TTL_HOURS are not re-fetched; their known
dependency edges are loaded from PostgreSQL so the traversal can still expand through them.
"""
import logging
from concurrent.futures import ThreadPoolExecutor

import requests

from .. import config, db, kafka_io
from ..clients import npm, pypi
from ..clients.http import make_session
from . import seeds as seeds_mod

log = logging.getLogger(__name__)

FETCHERS = {"pypi": pypi.fetch_package, "npm": npm.fetch_package}


def _load_fresh(eco):
    """name -> [dependency names] for packages fetched recently and already stored."""
    rows = db.fetch_all(
        """SELECT p.name FROM packages p
           JOIN ingest_state s ON s.source = %s AND s.key = p.name
           WHERE p.ecosystem = %s AND s.last_fetched > now() - (%s * interval '1 hour')""",
        (f"registry:{eco}", eco, config.REGISTRY_TTL_HOURS),
    )
    fresh = {r["name"]: [] for r in rows}
    for r in db.fetch_all("SELECT package, depends_on FROM dependencies WHERE ecosystem = %s", (eco,)):
        if r["package"] in fresh:
            fresh[r["package"]].append(r["depends_on"])
    return fresh


def crawl_ecosystem(eco, seed_names, expected, cap, session, producer):
    fetch = FETCHERS[eco]
    fresh = _load_fresh(eco)
    seen, frontier = set(), list(dict.fromkeys(seed_names))
    stats = {"published": 0, "reused": 0, "missing": 0, "errors": 0, "rejected_seed": 0}
    fetched_keys = []

    def work(name):
        if name in fresh:
            return name, "fresh", fresh[name]
        try:
            meta = fetch(session, name)
        except requests.RequestException as e:
            log.warning("%s/%s fetch failed: %s", eco, name, e)
            return name, "error", []
        if meta is None:
            return name, "missing", []
        return name, meta, [d["name"] for d in meta["dependencies"]]

    with ThreadPoolExecutor(config.CRAWL_WORKERS) as pool:
        while frontier and len(seen) < cap:
            batch = []
            for n in frontier:
                if n not in seen and len(seen) < cap:
                    seen.add(n)
                    batch.append(n)
            nxt = []
            for name, meta, deps in pool.map(work, batch):
                if meta == "fresh":
                    stats["reused"] += 1
                elif meta in ("missing", "error"):
                    stats["missing" if meta == "missing" else "errors"] += 1
                    continue
                else:
                    want = expected.get(name)
                    if want and meta["repo_full_name"] != want:
                        stats["rejected_seed"] += 1  # name collision, not the package we meant
                        continue
                    producer.send(config.TOPIC_REGISTRY, f"{eco}:{name}", meta, source=eco)
                    fetched_keys.append((name, None))
                    stats["published"] += 1
                nxt.extend(deps)
            frontier = list(dict.fromkeys(nxt))
            log.info("%s: visited=%d/%d queue=%d", eco, len(seen), cap, len(frontier))
    return stats, fetched_keys


def run():
    kafka_io.ensure_topics()
    session = make_session()
    producer = kafka_io.EventProducer()
    static = seeds_mod.load_seeds()
    discovered = seeds_mod.discover_from_github() if config.GITHUB_DISCOVER else {}
    summary = {}
    for eco in ("pypi", "npm"):
        expected = discovered.get(eco, {})
        names = static[eco] + [n for n in expected if n not in static[eco]]
        stats, keys = crawl_ecosystem(eco, names, expected, config.MAX_PACKAGES[eco], session, producer)
        producer.flush()  # only mark as fetched once Kafka has acknowledged delivery
        db.mark_fetched(f"registry:{eco}", keys)
        summary[eco] = stats
        log.info("%s crawl done: %s", eco, stats)
    return summary
