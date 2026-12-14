"""Dependency-graph algorithms in plain PySpark DataFrame operations (no GraphFrames needed)."""
from pyspark.sql import DataFrame, functions as F


def transitive_closure(edges: DataFrame, max_depth: int = 6) -> DataFrame:
    """All (ecosystem, src, dst) pairs where dst is reachable from src in <= max_depth hops.

    Iterative semi-naive evaluation: each round joins only the *new* pairs found in the previous
    round with the edge list, then drops anything already known (so cycles terminate).
    """
    base = edges.select("ecosystem", "src", "dst").distinct().filter(F.col("src") != F.col("dst"))
    step_edges = base.select(
        F.col("ecosystem").alias("eco2"), F.col("src").alias("mid"), F.col("dst").alias("nxt")
    )
    reach = base.localCheckpoint()
    frontier = reach
    for _ in range(max_depth - 1):
        step = (
            frontier.join(step_edges, (F.col("ecosystem") == F.col("eco2")) & (F.col("dst") == F.col("mid")))
            .select("ecosystem", "src", F.col("nxt").alias("dst"))
            .distinct()
            .filter(F.col("src") != F.col("dst"))
        )
        new = step.join(reach, ["ecosystem", "src", "dst"], "left_anti").localCheckpoint()
        if new.count() == 0:
            break
        reach = reach.union(new).localCheckpoint()
        frontier = new
    return reach
