"""Run python -m exercises.attempt 001 to open a fixture and implement your own solution."""
import sys,json
from pathlib import Path
from pyspark.sql import SparkSession
from datasets.sample_data import make

def solve(problem_id, env):
    # Replace this stub with your own solution. Example: env["tx"].select("id").
    raise NotImplementedError("Implement P"+problem_id)

if __name__=="__main__":
    pid=sys.argv[1].zfill(3)
    spark=SparkSession.builder.master("local[2]").appName("CodingPractice").getOrCreate()
    try:
        env=make(spark)
        # Load expected results, not the solution expression.
        cases=json.loads((Path(__file__).resolve().parents[1]/"solutions/cases.json").read_text())
        case=next(c for c in cases if c["id"]==pid)
        print(case["title"],"expected",case["rows"])
        solve(pid,env).show()
    finally:
        spark.stop()
