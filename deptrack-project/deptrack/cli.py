"""Command line entry point:  python -m deptrack.cli <command>"""
import argparse
import logging
import sys

from . import config


def main(argv=None):
    ap = argparse.ArgumentParser(prog="deptrack")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-db", help="create tables")
    sub.add_parser("ingest-registry", help="crawl PyPI + npm -> Kafka")
    g = sub.add_parser("ingest-github", help="GitHub repo health -> Kafka")
    g.add_argument("--max-repos", type=int)
    sub.add_parser("ingest-osv", help="OSV advisories -> Kafka")
    s = sub.add_parser("store", help="Kafka -> validate/dedupe -> PostgreSQL")
    s.add_argument("--topics", default="registry,github,osv")
    s.add_argument("--idle-timeout", type=float, default=20.0)
    sub.add_parser("process", help="PySpark graph + risk scoring")
    sub.add_parser("check", help="data quality gate")
    r = sub.add_parser("report", help="print top risky packages")
    r.add_argument("--limit", type=int, default=25)
    r.add_argument("--csv", action="store_true")
    sub.add_parser("run-all", help="run every stage once, in order")
    a = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # imports are lazy so e.g. `report` does not need Kafka/Spark installed
    if a.cmd == "init-db":
        from . import db; db.ensure_schema()
    elif a.cmd == "ingest-registry":
        from .ingestion import registry; registry.run()
    elif a.cmd == "ingest-github":
        from .ingestion import github_enrich; github_enrich.run(a.max_repos)
    elif a.cmd == "ingest-osv":
        from .ingestion import osv_enrich; osv_enrich.run()
    elif a.cmd == "store":
        from . import store; store.run(tuple(a.topics.split(",")), a.idle_timeout)
    elif a.cmd == "process":
        from .spark import process; process.run()
    elif a.cmd == "check":
        from . import check; check.run_checks()
    elif a.cmd == "report":
        from . import check
        check.report(a.limit, config.REPORT_DIR / "top_risks.csv" if a.csv else None)
    elif a.cmd == "run-all":
        from . import check, db, store
        from .ingestion import github_enrich, osv_enrich, registry
        from .spark import process
        db.ensure_schema()
        registry.run(); store.run(("registry",))
        github_enrich.run(); osv_enrich.run(); store.run(("github", "osv"))
        process.run(); check.run_checks(); check.report(15)
    return 0


if __name__ == "__main__":
    sys.exit(main())
