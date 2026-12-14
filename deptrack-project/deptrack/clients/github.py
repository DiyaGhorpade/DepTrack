"""GitHub REST client for the *free* API tier.

* Works unauthenticated (60 req/h) but a free token with no scopes gives 5,000 req/h.
* Uses conditional requests (If-None-Match / ETag). GitHub documents that a 304 response does
  not count against the primary rate limit for authenticated requests, which is what makes
  daily incremental refreshes cheap (unauthenticated behaviour may differ).
* Tracks X-RateLimit-* headers per resource and stops cleanly (RateLimited) instead of
  hammering the API.
"""
import time

from .http import make_session

API = "https://api.github.com"


class RateLimited(Exception):
    def __init__(self, reset_at):
        self.reset_at = reset_at
        super().__init__(f"GitHub rate limit reached; resets at {reset_at}")


class GitHubClient:
    def __init__(self, token=None, session=None):
        self.s = session or make_session()  # dedicated session: token must not leak elsewhere
        self.s.headers.update(
            {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        )
        if token:
            self.s.headers["Authorization"] = f"Bearer {token}"
        self.remaining = {}
        self.reset = {}

    # -- internals ---------------------------------------------------------
    def _track(self, r):
        res = r.headers.get("X-RateLimit-Resource", "core")
        if "X-RateLimit-Remaining" in r.headers:
            self.remaining[res] = int(r.headers["X-RateLimit-Remaining"])
            self.reset[res] = int(r.headers.get("X-RateLimit-Reset", 0))

    def _request(self, path, params=None, etag=None, resource="core"):
        if self.remaining.get(resource, 99) <= 1 and self.reset.get(resource, 0) > time.time():
            raise RateLimited(self.reset[resource])
        headers = {"If-None-Match": etag} if etag else {}
        r = self.s.get(f"{API}{path}", params=params, headers=headers, timeout=30)
        self._track(r)
        if r.status_code in (403, 429) and r.headers.get("X-RateLimit-Remaining") == "0":
            raise RateLimited(int(r.headers.get("X-RateLimit-Reset", time.time() + 60)))
        return r

    # -- public API --------------------------------------------------------
    def sync_rate_limit(self):
        """GET /rate_limit does not consume quota."""
        r = self.s.get(f"{API}/rate_limit", timeout=30)
        r.raise_for_status()
        for res, d in (r.json().get("resources") or {}).items():
            self.remaining[res] = d.get("remaining", 0)
            self.reset[res] = d.get("reset", 0)
        return dict(self.remaining)

    def get_repo(self, full_name: str, etag=None) -> dict:
        r = self._request(f"/repos/{full_name}", etag=etag)
        if r.status_code == 304:
            return {"status": "not_modified", "etag": etag}
        if r.status_code in (404, 410, 451):
            return {"status": "gone"}
        r.raise_for_status()
        d = r.json()
        lic = (d.get("license") or {}).get("spdx_id")
        return {
            "status": "ok",
            "etag": r.headers.get("ETag"),
            "payload": {
                "full_name": full_name.lower(),
                "stars": d.get("stargazers_count"),
                "forks": d.get("forks_count"),
                "open_issues": d.get("open_issues_count"),
                "archived": bool(d.get("archived")),
                "disabled": bool(d.get("disabled")),
                "pushed_at": d.get("pushed_at"),
                "license": None if lic in (None, "NOASSERTION") else lic,
            },
        }

    def search_repositories(self, query: str, per_page: int = 50, page: int = 1):
        r = self._request(
            "/search/repositories",
            params={"q": query, "sort": "stars", "order": "desc", "per_page": per_page, "page": page},
            resource="search",
        )
        r.raise_for_status()
        return r.json().get("items", [])
