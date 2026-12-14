"""Stage 3: PySpark job -> dependency graph, transitive exposure, risk scores -> PostgreSQL."""
import json
import logging
import os
import sys

from pyspark.sql import SparkSession, functions as F, types as T

from .. import config, db, scoring
from .graph import transitive_closure

log = logging.getLogger(__name__)

SCORE_SCHEMA = T.StructType([
    T.StructField("risk_score", T.DoubleType()),
    T.StructField("risk_tier", T.StringType()),
    T.StructField("components", T.StringType()),
])


def _score(vw, vc, dsr, dep, arch, dsp, tvd, tvw, lic, repo):
    score, tier, comps = scoring.compute_risk(
        vuln_max_weight=vw or 0.0, vuln_count=vc or 0, days_since_release=dsr,
        deprecated=bool(dep), repo_archived=bool(arch), days_since_push=dsp,
        trans_vuln_deps=tvd or 0, trans_max_weight=tvw or 0.0,
        has_license=bool(lic), has_repo=bool(repo),
    )
    return score, tier, json.dumps(comps)


def build_spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName("deptrack-graph-and-risk")
        .master("local[*]")
        .config("spark.jars", config.JDBC_JAR)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .getOrCreate()
    )


def _jdbc(spark):
    return (spark.read.format("jdbc").option("url", config.JDBC_URL)
            .option("user", config.PG_USER).option("password", config.PG_PASSWORD)
            .option("driver", "org.postgresql.Driver"))


def _write(df, table, mode="overwrite"):
    w = (df.write.format("jdbc").option("url", config.JDBC_URL).option("dbtable", table)
         .option("user", config.PG_USER).option("password", config.PG_PASSWORD)
         .option("driver", "org.postgresql.Driver"))
    if mode == "overwrite":
        w = w.option("truncate", "true")  # keep the table definition / constraints
    w.mode(mode).save()


def compute(packages, deps, repos, vulns):
    """Pure DataFrame logic (testable without a database). Returns (graph_metrics, risk_scores)."""
    nodes = packages.select("ecosystem", F.col("name").alias("package")).distinct()

    # --- graph -------------------------------------------------------------
    all_edges = deps.select("ecosystem", F.col("package").alias("src"), F.col("depends_on").alias("dst")).distinct()
    known = nodes.withColumnRenamed("package", "dst")
    edges = all_edges.join(known, ["ecosystem", "dst"], "inner")  # keep edges between crawled nodes
    closure = transitive_closure(edges, config.SPARK_MAX_DEPTH).cache()

    # --- vulnerable / deprecated nodes --------------------------------------
    vul_pkg = vulns.groupBy("ecosystem", "package").agg(
        F.max("severity_weight").alias("vuln_max_weight"), F.count("*").alias("vuln_count")
    )
    vul_dst = vul_pkg.select("ecosystem", F.col("package").alias("dst"),
                             F.col("vuln_max_weight").alias("vw"))
    dep_dst = (packages.filter(F.col("deprecated"))
               .select("ecosystem", F.col("name").alias("dst")).withColumn("is_dep", F.lit(1)))

    exposure = (
        closure.join(vul_dst, ["ecosystem", "dst"], "left")
        .join(dep_dst, ["ecosystem", "dst"], "left")
        .groupBy("ecosystem", F.col("src").alias("package"))
        .agg(
            F.count(F.when(F.col("vw").isNotNull(), 1)).alias("vulnerable_transitive_deps"),
            F.coalesce(F.max("vw"), F.lit(0.0)).alias("max_transitive_vuln_weight"),
            F.count(F.when(F.col("is_dep").isNotNull(), 1)).alias("deprecated_transitive_deps"),
        )
    )
    metrics = nodes
    for df in (
        all_edges.groupBy("ecosystem", F.col("src").alias("package")).agg(F.count("*").alias("direct_deps")),
        edges.groupBy("ecosystem", F.col("dst").alias("package")).agg(F.count("*").alias("direct_dependents")),
        closure.groupBy("ecosystem", F.col("src").alias("package")).agg(F.count("*").alias("transitive_deps")),
        closure.groupBy("ecosystem", F.col("dst").alias("package")).agg(F.count("*").alias("transitive_dependents")),
        exposure,
    ):
        metrics = metrics.join(df, ["ecosystem", "package"], "left")
    metrics = metrics.fillna(0).withColumn("computed_at", F.current_timestamp())

    # --- risk score ----------------------------------------------------------
    gh = repos.select(
        F.col("full_name").alias("gh_name"), F.col("archived").alias("gh_archived"),
        F.col("disabled").alias("gh_disabled"), F.col("pushed_at").alias("gh_pushed_at"),
    )
    score_udf = F.udf(_score, SCORE_SCHEMA)
    scored = (
        packages.select(
            "ecosystem", F.col("name").alias("package"), "deprecated", "license",
            "repo_full_name", "last_release_at",
        )
        .join(gh, F.col("repo_full_name") == F.col("gh_name"), "left")
        .join(vul_pkg, ["ecosystem", "package"], "left")
        .join(metrics.select("ecosystem", "package", "vulnerable_transitive_deps",
                             "max_transitive_vuln_weight"), ["ecosystem", "package"], "left")
        .withColumn("days_since_release", F.datediff(F.current_date(), F.to_date("last_release_at")))
        .withColumn("days_since_push", F.datediff(F.current_date(), F.to_date("gh_pushed_at")))
        .withColumn("repo_archived", F.coalesce(F.col("gh_archived") | F.col("gh_disabled"), F.lit(False)))
        .withColumn("s", score_udf(
            F.col("vuln_max_weight"), F.col("vuln_count"), F.col("days_since_release"),
            F.col("deprecated"), F.col("repo_archived"), F.col("days_since_push"),
            F.col("vulnerable_transitive_deps"), F.col("max_transitive_vuln_weight"),
            F.col("license"), F.col("repo_full_name"),
        ))
        .select(
            "ecosystem", "package", F.col("s.risk_score").alias("risk_score"),
            F.col("s.risk_tier").alias("risk_tier"), F.col("s.components").alias("components"),
            (F.coalesce(F.col("vuln_count"), F.lit(0)) > 0).alias("is_vulnerable"),
            (F.col("deprecated") | F.col("repo_archived")).alias("is_deprecated"),
            F.current_timestamp().alias("computed_at"),
        )
    )
    return metrics, scored


def run():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        rd = lambda t: _jdbc(spark).option("dbtable", t).load()
        packages, deps, repos, vulns = rd("packages"), rd("dependencies"), rd("github_repos"), rd("vulnerabilities")
        n = packages.count()
        if n == 0:
            raise RuntimeError("packages table is empty - run ingestion first")
        metrics, scored = compute(packages, deps, repos, vulns)
        scored = scored.cache()
        metrics = metrics.cache()
        _write(metrics, "graph_metrics")
        _write(scored, "risk_scores")
        with db.cursor() as cur:  # idempotent per day
            cur.execute("DELETE FROM risk_score_history WHERE run_date = current_date")
        _write(
            scored.select("ecosystem", "package", F.current_date().alias("run_date"), "risk_score", "risk_tier"),
            "risk_score_history", mode="append",
        )
        tiers = {r["risk_tier"]: r["count"] for r in scored.groupBy("risk_tier").count().collect()}
        log.info("scored %d packages; tiers=%s", n, tiers)
        return {"packages": n, "tiers": tiers}
    finally:
        spark.stop()
