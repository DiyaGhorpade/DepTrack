"""Central configuration. Everything is overridable through environment variables."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


# --- PostgreSQL -------------------------------------------------------------
PG_HOST = os.getenv("DEPTRACK_PG_HOST", "localhost")
PG_PORT = _int("DEPTRACK_PG_PORT", 5433)  # host port; containers use 5432
PG_DB = os.getenv("DEPTRACK_PG_DB", "deptrack")
PG_USER = os.getenv("DEPTRACK_PG_USER", "airflow")
PG_PASSWORD = os.getenv("DEPTRACK_PG_PASSWORD", "airflow")
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_JAR = os.getenv("DEPTRACK_JDBC_JAR", str(ROOT / "jars" / "postgresql.jar"))

# --- Kafka ------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")  # host listener
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "deptrack-store")
KAFKA_PARTITIONS = _int("KAFKA_PARTITIONS", 3)
TOPIC_REGISTRY = "deptrack.raw.registry"
TOPIC_GITHUB = "deptrack.raw.github"
TOPIC_OSV = "deptrack.raw.osv"
ALL_TOPICS = [TOPIC_REGISTRY, TOPIC_GITHUB, TOPIC_OSV]
TOPIC_ALIASES = {"registry": TOPIC_REGISTRY, "github": TOPIC_GITHUB, "osv": TOPIC_OSV}

# --- GitHub (free REST API) -------------------------------------------------
# A free personal access token with NO scopes lifts the limit from 60 to 5,000 req/hour.
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "").strip() or None
GITHUB_DISCOVER = os.getenv("GITHUB_DISCOVER", "1") == "1"
GITHUB_MAX_REPOS = _int("GITHUB_MAX_REPOS_PER_RUN", 1500 if GITHUB_TOKEN else 45)
GITHUB_TTL_HOURS = _int("GITHUB_TTL_HOURS", 20)

# --- Crawl / incremental behaviour ------------------------------------------
MAX_PACKAGES = {
    "pypi": _int("MAX_PYPI_PACKAGES", 700),
    "npm": _int("MAX_NPM_PACKAGES", 900),
}
CRAWL_WORKERS = _int("CRAWL_WORKERS", 8)
REGISTRY_TTL_HOURS = _int("REGISTRY_TTL_HOURS", 20)
OSV_TTL_HOURS = _int("OSV_TTL_HOURS", 20)
MIN_PACKAGES_TARGET = _int("MIN_PACKAGES_TARGET", 1000)

# --- Spark ------------------------------------------------------------------
SPARK_MAX_DEPTH = _int("SPARK_MAX_DEPTH", 6)
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "1g")

# --- Paths ------------------------------------------------------------------
DATA_DIR = Path(os.getenv("DEPTRACK_DATA_DIR", str(ROOT / "data")))
REPORT_DIR = Path(os.getenv("DEPTRACK_REPORT_DIR", str(ROOT / "reports")))

USER_AGENT = "DepTrack/1.0 (dependency-intelligence-pipeline)"
