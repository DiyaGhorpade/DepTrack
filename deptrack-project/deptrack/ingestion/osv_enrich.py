"""Stage 1c: vulnerability records from OSV.dev for the latest version of every package."""
import logging
from concurrent.futures import ThreadPoolExecutor

import requests

from .. import config, db, kafka_io
from ..clients import osv
from ..clients.http import make_session

log = logging.getLogger(__name__)
BATCH = 500


def _chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def run():
    kafka_io.ensure_topics()
    session = make_session()
    pkgs = db.fetch_all(
        """SELECT p.ecosystem, p.name, p.latest_version
           FROM packages p
           LEFT JOIN ingest_state s ON s.source = 'osv' AND s.key = p.ecosystem || ':' || p.name
           WHERE p.latest_version IS NOT NULL
             AND (s.last_fetched IS NULL OR s.last_fetched < now() - (%s * interval '1 hour'))
           ORDER BY s.last_fetched NULLS FIRST""",
        (config.OSV_TTL_HOURS,),
    )
    log.info("%d packages due for OSV refresh", len(pkgs))
    # previously fetched details, so unchanged advisories need no extra GET
    stored = {
        (r["vuln_id"], r["ecosystem"], r["package"]): r
        for r in db.fetch_all("SELECT * FROM vulnerabilities")
    }

    producer = kafka_io.EventProducer()
    touched, n_vulns = [], 0
    for chunk in _chunks(pkgs, BATCH):
        label = lambda p: {"name": p["name"], "ecosystem": osv.ECOSYSTEM[p["ecosystem"]]}
        try:
            active = osv.query_batch(session, [{"package": label(p), "version": p["latest_version"]} for p in chunk])
            history = osv.query_batch(session, [{"package": label(p)} for p in chunk])
        except requests.RequestException as e:
            log.error("OSV batch failed (will retry next run): %s", e)
            continue

        # fetch full records only for advisories we have not seen in this exact revision
        need = {}
        for p, stubs in zip(chunk, active):
            for s in stubs:
                key = (s["id"], p["ecosystem"], p["name"])
                if key not in stored:
                    need[key] = s["id"]

        def details(item):
            key, vid = item
            try:
                return key, osv.get_vuln(session, vid)
            except requests.RequestException as e:
                log.warning("OSV vuln %s failed: %s", vid, e)
                return key, None

        fetched = {}
        with ThreadPoolExecutor(config.CRAWL_WORKERS) as pool:
            for key, raw in pool.map(details, need.items()):
                if raw:
                    fetched[key] = osv.summarize(raw, key[1], key[2])

        for p, stubs, hist in zip(chunk, active, history):
            vulns = []
            for s in stubs:
                key = (s["id"], p["ecosystem"], p["name"])
                if key in fetched:
                    vulns.append(fetched[key])
                elif key in stored:
                    r = stored[key]
                    vulns.append({
                        "id": r["vuln_id"], "summary": r["summary"], "severity": r["severity"],
                        "published": r["published"].isoformat() if r["published"] else None,
                        "modified": r["modified"].isoformat() if r["modified"] else None,
                        "fixed_version": r["fixed_version"], "aliases": r["aliases"] or [],
                    })
                else:  # details unavailable: keep the advisory with unknown severity
                    vulns.append({"id": s["id"], "severity": "UNKNOWN", "aliases": []})
            payload = {
                "ecosystem": p["ecosystem"], "name": p["name"], "version": p["latest_version"],
                "total_vulns_ever": len({h["id"] for h in hist}),
                "vulns": vulns,
            }
            producer.send(config.TOPIC_OSV, f"{p['ecosystem']}:{p['name']}", payload, source="osv")
            touched.append((f"{p['ecosystem']}:{p['name']}", None))
            n_vulns += len(vulns)
    producer.flush()
    db.mark_fetched("osv", touched)
    log.info("osv: %d packages checked, %d active advisories", len(touched), n_vulns)
    return {"packages": len(touched), "active_vulns": n_vulns}
