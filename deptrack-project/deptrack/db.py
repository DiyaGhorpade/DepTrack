"""PostgreSQL helpers."""
import contextlib

import psycopg2
from psycopg2.extras import RealDictCursor, execute_values

from . import config


def connect():
    return psycopg2.connect(
        host=config.PG_HOST,
        port=config.PG_PORT,
        dbname=config.PG_DB,
        user=config.PG_USER,
        password=config.PG_PASSWORD,
    )


@contextlib.contextmanager
def cursor(dict_rows: bool = False):
    """One transaction per `with` block: commit on success, rollback on error."""
    conn = connect()
    try:
        with conn.cursor(cursor_factory=RealDictCursor if dict_rows else None) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def ensure_schema():
    sql = (config.ROOT / "sql" / "schema.sql").read_text()
    with cursor() as cur:
        cur.execute(sql)


def fetch_all(sql, params=None):
    with cursor(dict_rows=True) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def mark_fetched(source: str, items):
    """Record that (source, key) was fetched now. items: iterable of (key, etag_or_None)."""
    rows = [(source, k, e) for k, e in items]
    if not rows:
        return
    with cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO ingest_state (source, key, etag, last_fetched) VALUES %s
               ON CONFLICT (source, key) DO UPDATE
               SET last_fetched = now(), etag = COALESCE(EXCLUDED.etag, ingest_state.etag)""",
            rows,
            template="(%s, %s, %s, now())",
        )
