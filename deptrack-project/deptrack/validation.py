"""Schema + sanity validation for raw events. Anything invalid goes to `rejected_events`."""
import re
from datetime import timedelta

from .scoring import SEVERITY_WEIGHT
from .utils import parse_ts, utcnow


class ValidationError(ValueError):
    pass


ECOSYSTEMS = {"pypi", "npm"}
_REPO_RE = re.compile(r"^[a-z0-9_.-]+/[a-z0-9_.-]+$")


def _text(v, field, max_len=2000, required=False):
    if v is None or v == "":
        if required:
            raise ValidationError(f"{field} is required")
        return None
    if not isinstance(v, str):
        raise ValidationError(f"{field} must be a string")
    return v.strip()[:max_len]


def _int(v, field, minimum=0):
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ValidationError(f"{field} must be a number")
    v = int(v)
    if v < minimum:
        raise ValidationError(f"{field} must be >= {minimum}")
    return v


def _ts(v, field):
    try:
        dt = parse_ts(v)
    except (ValueError, TypeError) as e:
        raise ValidationError(f"{field} is not a valid timestamp: {v!r}") from e
    if dt and dt > utcnow() + timedelta(days=2):
        raise ValidationError(f"{field} is in the future: {v!r}")
    return dt


def _dict(p):
    if not isinstance(p, dict):
        raise ValidationError("payload must be an object")
    return p


def validate_registry(p):
    p = _dict(p)
    eco = (_text(p.get("ecosystem"), "ecosystem", 20, True) or "").lower()
    if eco not in ECOSYSTEMS:
        raise ValidationError(f"unknown ecosystem {eco!r}")
    name = _text(p.get("name"), "name", 214, True).lower()
    deps, seen = [], set()
    if not isinstance(p.get("dependencies") or [], list):
        raise ValidationError("dependencies must be a list")
    for d in p.get("dependencies") or []:
        if not isinstance(d, dict):
            raise ValidationError("dependency entries must be objects")
        dn = _text(d.get("name"), "dependency name", 214, True).lower()
        if dn == name or dn in seen:
            continue
        seen.add(dn)
        deps.append({"name": dn, "spec": _text(d.get("spec"), "dependency spec", 200)})
    repo = _text(p.get("repo_full_name"), "repo_full_name", 200)
    repo = repo.lower() if repo and _REPO_RE.match(repo.lower()) else None
    return {
        "ecosystem": eco,
        "name": name,
        "version": _text(p.get("version"), "version", 100),
        "summary": _text(p.get("summary"), "summary", 500),
        "license": _text(p.get("license"), "license", 100),
        "repo_url": _text(p.get("repo_url"), "repo_url", 500),
        "repo_full_name": repo,
        "deprecated": bool(p.get("deprecated")),
        "last_release_at": _ts(p.get("last_release_at"), "last_release_at"),
        "release_count": _int(p.get("release_count"), "release_count"),
        "dependencies": deps,
    }


def validate_github(p):
    p = _dict(p)
    full = (_text(p.get("full_name"), "full_name", 200, True) or "").lower()
    if not _REPO_RE.match(full):
        raise ValidationError(f"bad repo name {full!r}")
    return {
        "full_name": full,
        "stars": _int(p.get("stars"), "stars"),
        "forks": _int(p.get("forks"), "forks"),
        "open_issues": _int(p.get("open_issues"), "open_issues"),
        "archived": bool(p.get("archived")),
        "disabled": bool(p.get("disabled")),
        "pushed_at": _ts(p.get("pushed_at"), "pushed_at"),
        "license": _text(p.get("license"), "license", 100),
    }


def validate_osv(p):
    p = _dict(p)
    eco = (_text(p.get("ecosystem"), "ecosystem", 20, True) or "").lower()
    if eco not in ECOSYSTEMS:
        raise ValidationError(f"unknown ecosystem {eco!r}")
    name = _text(p.get("name"), "name", 214, True).lower()
    vulns, seen = [], set()
    if not isinstance(p.get("vulns") or [], list):
        raise ValidationError("vulns must be a list")
    for v in p.get("vulns") or []:
        if not isinstance(v, dict):
            raise ValidationError("vuln entries must be objects")
        vid = _text(v.get("id"), "vuln id", 100, True)
        if vid in seen:
            continue
        seen.add(vid)
        sev = str(v.get("severity") or "UNKNOWN").upper()
        sev = "MEDIUM" if sev == "MODERATE" else sev
        if sev not in SEVERITY_WEIGHT:
            sev = "UNKNOWN"
        vulns.append(
            {
                "id": vid,
                "summary": _text(v.get("summary"), "summary", 500),
                "severity": sev,
                "severity_weight": SEVERITY_WEIGHT[sev],
                "published": _ts(v.get("published"), "published"),
                "modified": _ts(v.get("modified"), "modified"),
                "fixed_version": _text(v.get("fixed_version"), "fixed_version", 100),
                "aliases": [str(a)[:100] for a in (v.get("aliases") or [])][:20],
            }
        )
    total = _int(p.get("total_vulns_ever"), "total_vulns_ever") or 0
    return {
        "ecosystem": eco,
        "name": name,
        "total_vulns_ever": max(total, len(vulns)),
        "vulns": vulns,
    }
