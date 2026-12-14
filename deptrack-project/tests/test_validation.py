import pytest

from deptrack.validation import ValidationError, validate_github, validate_osv, validate_registry


def reg(**kw):
    p = {"ecosystem": "pypi", "name": "Requests", "version": "2.0", "dependencies": [
        {"name": "urllib3", "spec": ">=1"}, {"name": "URLLIB3", "spec": None}, {"name": "requests"}],
        "last_release_at": "2024-01-01T00:00:00Z", "repo_full_name": "psf/requests"}
    p.update(kw)
    return p


def test_registry_normalises_and_dedupes():
    c = validate_registry(reg())
    assert c["name"] == "requests"
    assert [d["name"] for d in c["dependencies"]] == ["urllib3"]  # dup + self-dependency dropped


@pytest.mark.parametrize("bad", [
    {"ecosystem": "cargo"}, {"name": ""}, {"release_count": -1},
    {"last_release_at": "not-a-date"}, {"last_release_at": "2999-01-01T00:00:00Z"},
    {"dependencies": "nope"},
])
def test_registry_rejects_bad(bad):
    with pytest.raises(ValidationError):
        validate_registry(reg(**bad))


def test_github_validation():
    ok = validate_github({"full_name": "Psf/Requests", "stars": 5, "pushed_at": "2024-01-01T00:00:00Z"})
    assert ok["full_name"] == "psf/requests"
    with pytest.raises(ValidationError):
        validate_github({"full_name": "no-slash"})
    with pytest.raises(ValidationError):
        validate_github({"full_name": "a/b", "stars": -3})


def test_osv_severity_mapping_and_totals():
    c = validate_osv({"ecosystem": "npm", "name": "x", "total_vulns_ever": 0, "vulns": [
        {"id": "GHSA-1", "severity": "moderate"}, {"id": "GHSA-1"}, {"id": "GHSA-2", "severity": "weird"}]})
    assert [v["severity"] for v in c["vulns"]] == ["MEDIUM", "UNKNOWN"]
    assert c["total_vulns_ever"] == 2  # never below the number of active vulns
