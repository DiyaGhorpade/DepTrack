"""OSV.dev client (free, no auth)."""
from ..utils import iso, parse_ts

BASE = "https://api.osv.dev/v1"
ECOSYSTEM = {"pypi": "PyPI", "npm": "npm"}


def query_batch(session, queries):
    """queries: [{'package': {'name','ecosystem'}, 'version'?}]. Returns list of vuln-stub lists,
    following pagination tokens so nothing is silently truncated."""
    out = [[] for _ in queries]
    pending = {i: dict(q) for i, q in enumerate(queries)}
    while pending:
        idxs = list(pending)
        r = session.post(
            f"{BASE}/querybatch", json={"queries": [pending[i] for i in idxs]}, timeout=90
        )
        r.raise_for_status()
        results = r.json().get("results", [])
        nxt = {}
        for i, item in zip(idxs, results):
            out[i].extend(item.get("vulns") or [])
            token = item.get("next_page_token")
            if token:
                q = dict(queries[i])
                q["page_token"] = token
                nxt[i] = q
        pending = nxt
    return out


def get_vuln(session, vuln_id: str):
    r = session.get(f"{BASE}/vulns/{vuln_id}", timeout=30)
    r.raise_for_status()
    return r.json()


def _severity(v, ecosystem_label, package):
    sev = (v.get("database_specific") or {}).get("severity")
    if not sev:
        for aff in v.get("affected") or []:
            sev = (aff.get("ecosystem_specific") or {}).get("severity") or sev
    sev = str(sev).upper() if sev else "UNKNOWN"
    return "MEDIUM" if sev == "MODERATE" else sev


def _fixed_version(v, ecosystem_label, package):
    for aff in v.get("affected") or []:
        pkg = aff.get("package") or {}
        if pkg.get("ecosystem") != ecosystem_label or (pkg.get("name") or "").lower() != package:
            continue
        for rng in aff.get("ranges") or []:
            for ev in rng.get("events") or []:
                if ev.get("fixed"):
                    return ev["fixed"]
    return None


def summarize(v: dict, ecosystem: str, package: str) -> dict:
    label = ECOSYSTEM[ecosystem]
    return {
        "id": v["id"],
        "summary": (v.get("summary") or (v.get("details") or "")[:200]) or None,
        "severity": _severity(v, label, package),
        "published": iso(parse_ts(v.get("published"))) if v.get("published") else None,
        "modified": iso(parse_ts(v.get("modified"))) if v.get("modified") else None,
        "fixed_version": _fixed_version(v, label, package),
        "aliases": (v.get("aliases") or [])[:20],
    }
