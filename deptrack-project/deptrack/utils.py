"""Small shared helpers: GitHub URL parsing, timestamps, payload hashing."""
import hashlib
import json
import re
from datetime import datetime, timezone

_GH_URL = re.compile(
    r"github\.com[/:]([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?(?:[/#?].*)?$", re.I
)
_GH_SHORT = re.compile(r"^(?:github:)?([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)$")


def parse_github_repo(url, allow_short: bool = False):
    """Return 'owner/repo' (lower-cased) from any GitHub-looking URL, else None."""
    if not url or not isinstance(url, str):
        return None
    url = url.strip()
    m = _GH_URL.search(url)
    if not m and allow_short:
        m = _GH_SHORT.match(url)
    if not m:
        return None
    owner, repo = m.group(1), m.group(2)
    if repo.lower().endswith(".git"):
        repo = repo[:-4]
    if not owner or not repo:
        return None
    return f"{owner}/{repo}".lower()


def parse_ts(value):
    """Parse ISO-8601 (with trailing Z allowed) into an aware UTC datetime. None for empty."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso(dt):
    return dt.isoformat() if dt else None


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def payload_hash(source: str, key: str, payload) -> str:
    blob = json.dumps([source, key, payload], sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()
