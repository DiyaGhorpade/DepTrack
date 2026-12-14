"""Risk scoring. Pure Python so it is unit-testable and reused as a Spark UDF.

Six health indicators, each normalised to 0..1 (1 = worst) and combined with fixed weights
into a 0..100 score.
"""

SEVERITY_WEIGHT = {"CRITICAL": 10.0, "HIGH": 7.5, "MEDIUM": 5.0, "LOW": 2.0, "UNKNOWN": 4.0}

WEIGHTS = {
    "vulnerability": 0.30,  # known OSV advisories affecting the latest release
    "exposure": 0.20,       # vulnerable packages somewhere in the transitive dependency tree
    "staleness": 0.15,      # time since the last registry release
    "deprecation": 0.15,    # deprecated / yanked / inactive package or archived repository
    "maintenance": 0.10,    # time since last push to the source repository (GitHub)
    "hygiene": 0.10,        # missing license / missing source repository link
}
TIERS = [(70.0, "CRITICAL"), (45.0, "HIGH"), (25.0, "MEDIUM"), (0.0, "LOW")]


def _ramp(x, lo, hi):
    """0 at/below lo, 1 at/above hi, linear between. None -> None (unknown)."""
    if x is None:
        return None
    if hi <= lo:
        raise ValueError("hi must be greater than lo")
    return min(1.0, max(0.0, (float(x) - lo) / (hi - lo)))


def tier_for(score: float) -> str:
    for threshold, name in TIERS:
        if score >= threshold:
            return name
    return "LOW"


def compute_risk(
    vuln_max_weight=0.0,
    vuln_count=0,
    days_since_release=None,
    deprecated=False,
    repo_archived=False,
    days_since_push=None,
    trans_vuln_deps=0,
    trans_max_weight=0.0,
    has_license=True,
    has_repo=True,
):
    """Return (score 0..100, tier, components dict)."""
    vuln = 0.0
    if vuln_count and vuln_count > 0:
        vuln = min(1.0, (vuln_max_weight or 0.0) / 10.0 + 0.05 * (vuln_count - 1))

    exposure = 0.0
    if trans_vuln_deps and trans_vuln_deps > 0:
        exposure = min(
            1.0, 0.7 * ((trans_max_weight or 0.0) / 10.0) + 0.3 * min(trans_vuln_deps, 10) / 10.0
        )

    stale = _ramp(days_since_release, 180, 1095)
    stale = 0.5 if stale is None else stale  # unknown -> neutral

    deprecation = 1.0 if (deprecated or repo_archived) else 0.0

    maint = _ramp(days_since_push, 365, 1460)
    maint = 0.5 if maint is None else maint

    hygiene = 0.5 * (0 if has_license else 1) + 0.5 * (0 if has_repo else 1)

    comps = {
        "vulnerability": vuln,
        "exposure": exposure,
        "staleness": stale,
        "deprecation": deprecation,
        "maintenance": maint,
        "hygiene": hygiene,
    }
    score = round(100.0 * sum(WEIGHTS[k] * v for k, v in comps.items()), 2)
    return score, tier_for(score), {k: round(v, 3) for k, v in comps.items()}
