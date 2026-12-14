"""Seed package lists + optional discovery of popular packages via the GitHub search API."""
import logging

from .. import config
from ..clients import pypi
from ..clients.github import GitHubClient, RateLimited

log = logging.getLogger(__name__)

_QUERIES = {
    "pypi": ["language:python stars:>3000 archived:false"],
    "npm": ["language:javascript stars:>5000 archived:false",
            "language:typescript stars:>5000 archived:false"],
}


def _read(path):
    if not path.exists():
        return []
    return [ln.strip().lower() for ln in path.read_text().splitlines()
            if ln.strip() and not ln.startswith("#")]


def load_seeds():
    seeds = {
        "pypi": [pypi.normalize(n) for n in _read(config.DATA_DIR / "seeds_pypi.txt")],
        "npm": _read(config.DATA_DIR / "seeds_npm.txt"),
    }
    return seeds


def discover_from_github():
    """Find extra seed candidates: most-starred repos whose *name* is also a registry package.

    Returns {eco: {package_name: expected_repo_full_name}}. The crawler later verifies that the
    registry entry really points back to that repository before accepting the candidate, so
    name collisions (e.g. a repo called "api") are discarded.
    """
    found = {"pypi": {}, "npm": {}}
    client = GitHubClient(config.GITHUB_TOKEN)
    try:
        for eco, queries in _QUERIES.items():
            for q in queries:
                for repo in client.search_repositories(q, per_page=50):
                    name = repo["name"].lower()
                    name = pypi.normalize(name) if eco == "pypi" else name
                    found[eco][name] = repo["full_name"].lower()
    except RateLimited as e:
        log.warning("GitHub search rate limited (%s); continuing with static seeds", e)
    except Exception as e:  # discovery is best-effort
        log.warning("GitHub discovery failed: %s", e)
    log.info("GitHub discovery candidates: pypi=%d npm=%d", len(found["pypi"]), len(found["npm"]))
    return found
