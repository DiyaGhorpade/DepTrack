from deptrack.scoring import WEIGHTS, compute_risk, tier_for


def test_weights_sum_to_one():
    assert abs(sum(WEIGHTS.values()) - 1.0) < 1e-9


def test_healthy_package_is_low_risk():
    score, tier, comps = compute_risk(days_since_release=30, days_since_push=10)
    assert tier == "LOW" and score < 5
    assert comps["vulnerability"] == 0 and comps["deprecation"] == 0


def test_critical_vuln_deprecated_stale_is_critical():
    score, tier, _ = compute_risk(
        vuln_max_weight=10, vuln_count=3, days_since_release=2000, deprecated=True,
        repo_archived=True, days_since_push=2000, trans_vuln_deps=5, trans_max_weight=10,
        has_license=False, has_repo=False,
    )
    assert tier == "CRITICAL" and score <= 100


def test_unknown_dates_are_neutral_not_penalised_fully():
    _, _, comps = compute_risk()
    assert comps["staleness"] == 0.5 and comps["maintenance"] == 0.5


def test_score_monotonic_in_vulnerability_severity():
    low = compute_risk(vuln_max_weight=2, vuln_count=1)[0]
    high = compute_risk(vuln_max_weight=10, vuln_count=1)[0]
    assert high > low


def test_tiers():
    assert tier_for(80) == "CRITICAL" and tier_for(50) == "HIGH"
    assert tier_for(30) == "MEDIUM" and tier_for(5) == "LOW"
