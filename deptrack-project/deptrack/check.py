"""Stage 4: data-quality gate + human-readable report."""
import csv
import logging

from . import config, db

log = logging.getLogger(__name__)


def run_checks():
    q = lambda sql: db.fetch_all(sql)[0]["n"]
    n_pkg = q("SELECT count(*) AS n FROM packages")
    n_edge = q("SELECT count(*) AS n FROM dependencies")
    n_score = q("SELECT count(*) AS n FROM risk_scores")
    n_bad = q("SELECT count(*) AS n FROM risk_scores WHERE risk_score IS NULL OR risk_score < 0 OR risk_score > 100")
    n_rej = q("SELECT count(*) AS n FROM rejected_events WHERE rejected_at > now() - interval '1 day'")
    n_repo = q("SELECT count(*) AS n FROM github_repos")
    n_vuln = q("SELECT count(DISTINCT (ecosystem, package)) AS n FROM vulnerabilities")
    by_eco = {r["ecosystem"]: r["n"] for r in db.fetch_all(
        "SELECT ecosystem, count(*) AS n FROM packages GROUP BY 1")}

    failures, warnings = [], []
    if n_pkg == 0:
        failures.append("no packages stored")
    if n_score != n_pkg:
        failures.append(f"risk_scores ({n_score}) != packages ({n_pkg})")
    if n_bad:
        failures.append(f"{n_bad} risk scores outside 0..100")
    if 0 < n_pkg < config.MIN_PACKAGES_TARGET:
        warnings.append(f"only {n_pkg} packages (target {config.MIN_PACKAGES_TARGET}); raise MAX_*_PACKAGES or add seeds")
    if n_rej:
        warnings.append(f"{n_rej} events rejected by validation in the last 24h (see rejected_events)")

    log.info("packages=%d %s edges=%d github_repos=%d vulnerable_pkgs=%d scores=%d",
             n_pkg, by_eco, n_edge, n_repo, n_vuln, n_score)
    for w in warnings:
        log.warning(w)
    if failures:
        raise RuntimeError("; ".join(failures))
    return {"packages": n_pkg, "edges": n_edge, "scores": n_score, "warnings": warnings}


def report(limit=25, csv_path=None):
    rows = db.fetch_all(
        """SELECT r.ecosystem, r.package, r.risk_score, r.risk_tier, r.is_vulnerable,
                  r.is_deprecated, g.vulnerable_transitive_deps, g.transitive_dependents
           FROM risk_scores r JOIN graph_metrics g USING (ecosystem, package)
           ORDER BY r.risk_score DESC, g.transitive_dependents DESC LIMIT %s""",
        (limit,),
    )
    print(f"{'eco':5} {'package':38} {'score':>6} {'tier':9} vuln dep  t-vuln  dependents")
    for r in rows:
        print(f"{r['ecosystem']:5} {r['package'][:38]:38} {r['risk_score']:6.1f} {r['risk_tier']:9} "
              f"{'Y' if r['is_vulnerable'] else '-':4} {'Y' if r['is_deprecated'] else '-':3} "
              f"{r['vulnerable_transitive_deps']:6} {r['transitive_dependents']:11}")
    if csv_path:
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        with open(csv_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0].keys()) if rows else ["empty"])
            w.writeheader()
            w.writerows(rows)
        print(f"\nwrote {csv_path}")
    return rows
