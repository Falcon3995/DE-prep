import json
from pathlib import Path
from collections import Counter
import pytest
from pyspark.sql import SparkSession
from datasets.sample_data import make

CASES=json.loads((Path(__file__).resolve().parents[1]/"solutions/cases.json").read_text())

@pytest.fixture(scope="session")
def env():
    spark=(SparkSession.builder.master("local[2]").appName("CodingTests")
           .config("spark.sql.shuffle.partitions","4")
           .config("spark.sql.session.timeZone","UTC").getOrCreate())
    yield make(spark)
    spark.stop()

def freeze(x):
    if isinstance(x,(list,tuple)): return tuple(freeze(v) for v in x)
    if isinstance(x,dict): return tuple(sorted((k,freeze(v)) for k,v in x.items()))
    return x

@pytest.mark.parametrize("case",CASES,ids=[c["id"] for c in CASES])
def test_solution(env,case):
    # Only evaluate trusted repository-authored expressions; never external input.
    result=eval(case["expr"],dict(env))
    actual=Counter(freeze(tuple(r)) for r in result.collect())
    expected=Counter(freeze(r) for r in case["rows"])
    assert actual==expected
