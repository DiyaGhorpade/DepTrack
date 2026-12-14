import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .. import config


def make_session() -> requests.Session:
    """Session with connection pooling and retry/backoff on transient errors."""
    s = requests.Session()
    retry = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "POST"]),
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=20, pool_maxsize=20)
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers["User-Agent"] = config.USER_AGENT
    return s
