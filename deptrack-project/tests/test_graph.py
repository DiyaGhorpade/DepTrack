import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from deptrack.spark.graph import transitive_closure  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def pairs(df):
    return {(r["src"], r["dst"]) for r in df.collect()}


def test_chain_and_cycle_terminate(spark):
    # a -> b -> c -> a (cycle) and c -> d
    edges = spark.createDataFrame(
        [("pypi", "a", "b"), ("pypi", "b", "c"), ("pypi", "c", "a"), ("pypi", "c", "d")],
        ["ecosystem", "src", "dst"],
    )
    got = pairs(transitive_closure(edges, 6))
    assert ("a", "d") in got and ("b", "a") in got and ("a", "c") in got
    assert all(s != d for s, d in got)  # no self loops even with a cycle


def test_depth_limit(spark):
    edges = spark.createDataFrame(
        [("npm", "a", "b"), ("npm", "b", "c"), ("npm", "c", "d")], ["ecosystem", "src", "dst"]
    )
    assert ("a", "d") not in pairs(transitive_closure(edges, 2))
    assert ("a", "d") in pairs(transitive_closure(edges, 3))


def test_ecosystems_do_not_mix(spark):
    edges = spark.createDataFrame(
        [("pypi", "a", "b"), ("npm", "b", "c")], ["ecosystem", "src", "dst"]
    )
    assert ("a", "c") not in pairs(transitive_closure(edges, 4))
