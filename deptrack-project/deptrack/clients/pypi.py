"""PyPI JSON API client (free, no auth)."""
import re

from ..utils import iso, parse_github_repo, parse_ts

BASE = "https://pypi.org/pypi"
_REQ_NAME = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")
_EXTRA = re.compile(r"extra\s*==")
_URL_PRIORITY = ("source", "repository", "code", "github", "homepage", "home")


def normalize(name: str) -> str:
    """PEP 503 normalisation."""
    return re.sub(r"[-_.]+", "-", name).lower()


def parse_requires_dist(reqs):
    """Runtime dependencies only (optional 'extra' requirements are skipped)."""
    deps = {}
    for raw in reqs or []:
        req, _, marker = raw.partition(";")
        if _EXTRA.search(marker):
            continue
        m = _REQ_NAME.match(req)
        if not m:
            continue
        name = normalize(m.group(1))
        spec = req[m.end():].strip() or None
        deps.setdefault(name, spec)
    return [{"name": n, "spec": s} for n, s in sorted(deps.items())]


def _repo_from_info(info):
    urls = info.get("project_urls") or {}
    ordered = sorted(
        urls.items(),
        key=lambda kv: next((i for i, p in enumerate(_URL_PRIORITY) if p in kv[0].lower()), 99),
    )
    for _, url in ordered:
        repo = parse_github_repo(url)
        if repo:
            return url, repo
    for url in (info.get("home_page"), info.get("package_url")):
        repo = parse_github_repo(url)
        if repo:
            return url, repo
    return None, None


def _license(info):
    expr = info.get("license_expression")
    if expr:
        return expr[:100]
    for c in info.get("classifiers") or []:
        if c.startswith("License ::"):
            return c.split("::")[-1].strip()
    lic = (info.get("license") or "").strip()
    return lic[:60] if lic and len(lic) <= 60 else None


def fetch_package(session, name: str):
    r = session.get(f"{BASE}/{name}/json", timeout=30)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return parse_package(r.json())


def parse_package(data: dict) -> dict:
    info = data["info"]
    releases = data.get("releases") or {}
    version = info.get("version")
    files = releases.get(version) or data.get("urls") or []
    stamps = [parse_ts(f["upload_time_iso_8601"]) for f in files if f.get("upload_time_iso_8601")]
    last_release = max(stamps) if stamps else None
    if last_release is None:  # fall back to newest upload of any release
        all_stamps = [
            parse_ts(f["upload_time_iso_8601"])
            for fl in releases.values()
            for f in fl
            if f.get("upload_time_iso_8601")
        ]
        last_release = max(all_stamps) if all_stamps else None
    yanked = bool(files) and all(f.get("yanked") for f in files)
    inactive = any(
        c.startswith("Development Status :: 7") for c in (info.get("classifiers") or [])
    )
    repo_url, repo_full = _repo_from_info(info)
    return {
        "ecosystem": "pypi",
        "name": normalize(info["name"]),
        "version": version,
        "summary": (info.get("summary") or "")[:500] or None,
        "license": _license(info),
        "repo_url": repo_url,
        "repo_full_name": repo_full,
        "deprecated": bool(yanked or inactive),
        "last_release_at": iso(last_release),
        "release_count": len(releases) if releases else None,
        "dependencies": parse_requires_dist(info.get("requires_dist")),
    }
