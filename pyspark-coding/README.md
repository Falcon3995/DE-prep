# PySpark coding curriculum

Companion to [98 Spark concepts](../pyspark/). This folder contains 160 applied exercises: 120 deterministic coding problems with executable reference expressions and parameterized tests, 20 optimization labs, and 20 production troubleshooting scenarios. A separate rapid-fire bank adds 25 conceptual questions.

## Modules

- [01-basic-transformations](01-basic-transformations.md) — P001–P010 · [solutions](solutions/01-basic-transformations.md)
- [02-aggregations](02-aggregations.md) — P011–P020 · [solutions](solutions/02-aggregations.md)
- [03-window-functions](03-window-functions.md) — P021–P040 · [solutions](solutions/03-window-functions.md)
- [04-joins-and-set-operations](04-joins-and-set-operations.md) — P041–P055 · [solutions](solutions/04-joins-and-set-operations.md)
- [05-complex-data-types](05-complex-data-types.md) — P056–P065 · [solutions](solutions/05-complex-data-types.md)
- [06-nested-json](06-nested-json.md) — P066–P075 · [solutions](solutions/06-nested-json.md)
- [07-data-cleansing](07-data-cleansing.md) — P076–P085 · [solutions](solutions/07-data-cleansing.md)
- [08-deduplication](08-deduplication.md) — P086–P095 · [solutions](solutions/08-deduplication.md)
- [09-date-and-string-functions](09-date-and-string-functions.md) — P096–P105 · [solutions](solutions/09-date-and-string-functions.md)
- [10-advanced-coding-problems](10-advanced-coding-problems.md) — P106–P120 · [solutions](solutions/10-advanced-coding-problems.md)

- [11-performance-optimization](11-performance-optimization.md) — P121–P140 · [solutions](solutions/11-performance-optimization.md)
- [12-production-scenarios](12-production-scenarios.md) — P141–P160 · [solutions](solutions/12-production-scenarios.md)
- [13-interview-question-bank](13-interview-question-bank.md)

## Run locally

Use Python 3.11 and Java 17 with a disposable environment.

```bash
cd pyspark-coding
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q
python -m exercises.attempt 001
```

The attempt command intentionally raises NotImplementedError until you implement solve(). The attempt runner and 120 parameterized tests cover P001–P120. Scenario labs P121–P160 are manual. Tests execute the trusted reference expressions and compare unordered row multiplicities. Small fixtures are not a substitute for cluster benchmarks. Tests authored but not executed by the authoring environment.

## Study method
Read questions, implement without looking, compare expected outputs, inspect the plan, explain trade-offs, then review solutions. SQL directions are concise rather than complete equivalent queries. Use [dataset fixtures](datasets/README.md).
