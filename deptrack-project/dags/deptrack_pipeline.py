"""DepTrack daily pipeline.

init_db -> ingest_registry -> store_registry -> [ingest_github, ingest_osv] -> store_enrichment
        -> spark_graph_and_risk -> quality_checks

Ingestion is incremental: every source keeps (last_fetched, ETag) state in PostgreSQL, so a daily
run only re-fetches what is stale and uses conditional GitHub requests (ETags).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

CLI = "cd /opt/airflow && python -m deptrack.cli"

default_args = {
    "owner": "deptrack",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="deptrack_pipeline",
    description="Dependency intelligence: PyPI/npm/GitHub/OSV -> Kafka -> PostgreSQL -> PySpark risk scores",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["deptrack"],
    doc_md=__doc__,
) as dag:
    init_db = BashOperator(task_id="init_db", bash_command=f"{CLI} init-db")

    ingest_registry = BashOperator(
        task_id="ingest_registry", bash_command=f"{CLI} ingest-registry",
        execution_timeout=timedelta(hours=1),
    )
    store_registry = BashOperator(
        task_id="store_registry", bash_command=f"{CLI} store --topics registry"
    )
    ingest_github = BashOperator(
        task_id="ingest_github", bash_command=f"{CLI} ingest-github",
        execution_timeout=timedelta(hours=1),
    )
    ingest_osv = BashOperator(
        task_id="ingest_osv", bash_command=f"{CLI} ingest-osv",
        execution_timeout=timedelta(minutes=45),
    )
    store_enrichment = BashOperator(
        task_id="store_enrichment", bash_command=f"{CLI} store --topics github,osv"
    )
    spark_graph_and_risk = BashOperator(
        task_id="spark_graph_and_risk", bash_command=f"{CLI} process",
        execution_timeout=timedelta(minutes=45),
    )
    quality_checks = BashOperator(
        task_id="quality_checks", bash_command=f"{CLI} check && {CLI} report --limit 15 --csv"
    )

    (
        init_db >> ingest_registry >> store_registry >> [ingest_github, ingest_osv]
        >> store_enrichment >> spark_graph_and_risk >> quality_checks
    )
