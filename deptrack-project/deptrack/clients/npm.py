"""npm registry client (free, no auth)."""
from ..utils import iso, parse_github_repo, parse_ts

BASE = "https://registry.npmjs.org"
ABBREVIATED = "application/vnd.npm.install-v1+json"


def _enc(name: str) -> str:
    return name.replace("/", "%2F")


def _license(latest):
    lic = latest.get("license")
    if isinstance(lic, dict):
        lic = lic.get("type")
    if not lic and isinstance(latest.get("licenses"), list) and latest["licenses"]:
        first = latest["licenses"][0]
        lic = first.get("type") if isinstance(first, dict) else first
    return str(lic)[:100] if lic else None


def _repo(latest):
    repo = latest.get("repository")
    url = repo.get("url") if isinstance(repo, dict) else repo
    full = parse_github_repo(url, allow_short=True) or parse_github_repo(latest.get("homepage"))
    return url if isinstance(url, str) else None, full


def fetch_package(session, name: str):
    """Two small requests: /latest (deps, deprecation, license, repo) + abbreviated packument
    (modified time and release count)."""
    r = session.get(f"{BASE}/{_enc(name)}/latest", timeout=30)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    latest = r.json()

    modified, count = None, None
    try:
        r2 = session.get(f"{BASE}/{_enc(name)}", headers={"Accept": ABBREVIATED}, timeout=60)
        if r2.ok:
            doc = r2.json()
            modified = parse_ts(doc.get("modified"))
            count = len(doc.get("versions") or {}) or None
    except Exception:  # packument is best-effort
        pass
    return parse_latest(name, latest, modified, count)


def parse_latest(name, latest, modified, release_count):
    repo_url, repo_full = _repo(latest)
    deps = latest.get("dependencies") or {}
    return {
        "ecosystem": "npm",
        "name": name.lower(),
        "version": latest.get("version"),
        "summary": (latest.get("description") or "")[:500] or None,
        "license": _license(latest),
        "repo_url": repo_url,
        "repo_full_name": repo_full,
        "deprecated": bool(latest.get("deprecated")),
        "last_release_at": iso(modified),
        "release_count": release_count,
        "dependencies": [
            {"name": d, "spec": str(s)[:200]}
            for d, s in sorted((k.lower(), v) for k, v in deps.items())
        ],
    }
