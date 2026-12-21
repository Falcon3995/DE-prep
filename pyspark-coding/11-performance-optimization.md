# performance optimization

These are applied scenario labs. Use shared fixtures from datasets/sample_data.py. Actual large-cluster observations are not claimed. For each, state your hypothesis, run the bounded example, inspect the executed plan where relevant, and explain the production trade-offs.

## P121 — Broadcast a small dimension

**Advanced / Expert.** A 700 GiB fact joins a 5 MiB unique dimension. Avoid fact-side join shuffle.

Expected: 6 rows; one unmatched customer C.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P122 — Compare shuffle join

**Advanced / Expert.** Compare a broadcast candidate with a sort-merge hint on the same data.

Expected: 5 matched rows.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P123 — Filter before exchange

**Advanced / Expert.** Only successful transactions are needed for grouped totals.

Expected: A=250, B=125, C=NULL.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P124 — Project before join

**Advanced / Expert.** Return only transaction ID and region.

Expected: 6 rows; C region NULL.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P125 — Round-robin rebalance

**Advanced / Expert.** Redistribute independent records after uneven filtering.

Expected: 10,000 rows unchanged.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P126 — Demonstrate hot-key hash skew

**Advanced / Expert.** 90% of rows share one key. Explain why adding partitions does not split it.

Expected: 10,000 rows; a destination contains at least 9,000.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P127 — Targeted salted join

**Advanced / Expert.** Distribute A's transactions without changing matched results.

Expected: 5 matched rows, same as ordinary inner join.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P128 — Two-stage salted aggregation

**Advanced / Expert.** Split hot groups for mergeable sums and counts.

Expected: A=450/3, B=125/2, C=NULL/0.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P129 — Avoid unneeded explode

**Advanced / Expert.** Compute quantity in each JSON array without changing grain.

Expected: e1=3, e2=0.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P130 — Replace Python UDF

**Advanced / Expert.** Double numeric amount using native expressions.

Expected: 6 rows, NULL retained.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P131 — Use partial aggregation

**Advanced / Expert.** Reduce records before network transfer when computing sums.

Expected: A=450, B=125, C=NULL.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P132 — Bound top-N before collect_list

**Advanced / Expert.** Keep top two transactions per customer, then collect.

Expected: A=[2,3], B=[4,5], C=[6].

Explain your diagnosis, implementation, validation and rollback/alternative.

## P133 — Avoid global sort for local ordering

**Advanced / Expert.** Only per-partition sorting is required.

Expected: 6 rows unchanged; local ordering only.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P134 — Top-N instead of full result collection

**Advanced / Expert.** Retrieve largest two transactions deterministically.

Expected: IDs 2 and 3.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P135 — Cache repeated expensive work

**Advanced / Expert.** Reuse a filtered dataset for count and sum.

Expected: After materialization count=5, sum=375.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P136 — Range partitioning

**Advanced / Expert.** Prepare numeric ranges for subsequent local sort.

Expected: 10,000 IDs, unchanged.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P137 — Partition and file sizing

**Advanced / Expert.** Measured shuffle is 600 GiB; target 128 MiB, 400 slots.

Expected: 4,800 initial partitions and 12 ideal waves.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P138 — AQE coalescing

**Advanced / Expert.** Compare a small aggregate with 200 initial partitions and AQE on/off.

Expected: A=3, B=2, C=1.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P139 — Prune Parquet columns and partitions

**Advanced / Expert.** Write disposable day-partitioned data, then filter a date and read two columns.

Expected: IDs 1 and 4, amounts 50 and 25.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P140 — Reduce small output files

**Advanced / Expert.** Compact a disposable dataset without losing rows.

Expected: 6 rows unchanged.

Explain your diagnosis, implementation, validation and rollback/alternative.
