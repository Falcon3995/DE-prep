# Interview question bank

This bank contains 160 applied prompts (linked below) plus 25 rapid-fire conceptual questions. Answers to applied prompts are in solutions/. It is not a separate 400-question bank.

- [01-basic-transformations](01-basic-transformations.md)
- [02-aggregations](02-aggregations.md)
- [03-window-functions](03-window-functions.md)
- [04-joins-and-set-operations](04-joins-and-set-operations.md)
- [05-complex-data-types](05-complex-data-types.md)
- [06-nested-json](06-nested-json.md)
- [07-data-cleansing](07-data-cleansing.md)
- [08-deduplication](08-deduplication.md)
- [09-date-and-string-functions](09-date-and-string-functions.md)
- [10-advanced-coding-problems](10-advanced-coding-problems.md)
- [11-performance-optimization](11-performance-optimization.md)
- [12-production-scenarios](12-production-scenarios.md)

## Rapid-fire questions

### Q1. Why is one action not necessarily one job?

<details><summary>Answer</summary>

A query may launch separate jobs for broadcast, adaptive stages, or other execution needs.

</details>
### Q2. Why can count skip a UDF?

<details><summary>Answer</summary>

Projection pruning can remove unused expressions.

</details>
### Q3. Can a 128 MiB partition target guarantee a cap?

<details><summary>Answer</summary>

No, it is a planning target, not a hard execution-size limit.

</details>
### Q4. What separates stages?

<details><summary>Answer</summary>

Shuffle dependencies usually create stage boundaries.

</details>
### Q5. Why is collect risky?

<details><summary>Answer</summary>

All results reach the driver and may exceed serialized or deserialized memory.

</details>
### Q6. When does repartition fix skew?

<details><summary>Answer</summary>

When imbalance can be redistributed without required grouping by a hot key.

</details>
### Q7. Why can an executor die with heap remaining?

<details><summary>Answer</summary>

Native/Python/container overhead may exceed its limit.

</details>
### Q8. Does AQE fix all skew?

<details><summary>Answer</summary>

No, only supported execution patterns, with conditions.

</details>
### Q9. What is a broadcast hash join?

<details><summary>Answer</summary>

Build a small hashed relation and distribute it for local lookup.

</details>
### Q10. Why does a left join multiply rows?

<details><summary>Answer</summary>

Multiple matches on the right multiply matching left rows.

</details>
### Q11. What is null-safe equality?

<details><summary>Answer</summary>

It matches NULL to NULL; ordinary equality yields unknown.

</details>
### Q12. Why use rangeBetween?

<details><summary>Answer</summary>

To define a window by ordering values rather than row offsets.

</details>
### Q13. Why is dropDuplicates unsafe for latest records?

<details><summary>Answer</summary>

It does not specify a deterministic survivor.

</details>
### Q14. What is dynamic pruning?

<details><summary>Answer</summary>

Runtime-derived keys can prune eligible partitioned scans.

</details>
### Q15. What is bucketing?

<details><summary>Answer</summary>

A recognized hash layout can satisfy compatible distribution requirements.

</details>
### Q16. Does JDBC lowerBound filter the data?

<details><summary>Answer</summary>

No, it determines partition stride; use a real filter.

</details>
### Q17. Why use decimal for money?

<details><summary>Answer</summary>

Exact decimal arithmetic with explicit precision and scale.

</details>
### Q18. Can append be idempotent by itself?

<details><summary>Answer</summary>

No; repeated batches can duplicate records.

</details>
### Q19. What is the difference between cache and checkpoint?

<details><summary>Answer</summary>

Cache optimizes reuse; checkpoint can truncate lineage and durable checkpoint uses storage.

</details>
### Q20. What causes FetchFailed?

<details><summary>Answer</summary>

Required shuffle blocks may be unavailable due to producer loss, disk or network issues.

</details>
### Q21. What does exit 137 prove?

<details><summary>Answer</summary>

SIGKILL, not necessarily OOM; inspect manager diagnostics.

</details>
### Q22. How do you prove an optimization?

<details><summary>Answer</summary>

Compare output correctness, executed plans, representative time and cost.

</details>
### Q23. Does FAIR share across Spark applications?

<details><summary>Answer</summary>

Spark FAIR scheduling shares jobs within one SparkContext; the cluster manager handles applications.

</details>
### Q24. Why does mapPartitions help?

<details><summary>Answer</summary>

It can amortize setup per partition attempt, but retries repeat effects.

</details>
### Q25. Why is a successful Spark job not proof of data completeness?

<details><summary>Answer</summary>

Skipped files, parse policies and incorrect business logic can silently lose rows.

</details>
