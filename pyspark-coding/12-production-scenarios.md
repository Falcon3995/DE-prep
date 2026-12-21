# production scenarios

These are applied scenario labs. Use shared fixtures from datasets/sample_data.py. Actual large-cluster observations are not claimed. For each, state your hypothesis, run the bounded example, inspect the executed plan where relevant, and explain the production trade-offs.

## P141 — Left join inflated financial totals

**Advanced / Expert.** A dimension has duplicate customer A records.

Expected: A count=2.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P142 — Missing dimension records

**Advanced / Expert.** Find fact rows without reference matches.

Expected: ID 6.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P143 — Invalid amounts

**Advanced / Expert.** Identify non-null strings that fail parsing.

Expected: ID 2.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P144 — Duplicate update replay

**Advanced / Expert.** Deduplicate exact repeated events.

Expected: 4 unique records.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P145 — Late correction

**Advanced / Expert.** Select latest source sequence, not arrival order.

Expected: A fix, B only.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P146 — Reconcile source totals

**Advanced / Expert.** Return input count, nonnull amount count and amount sum.

Expected: 6, 5, 575.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P147 — Quarantine malformed payload

**Advanced / Expert.** Identify events without required ID.

Expected: 3.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P148 — Schema drift on new channel field

**Advanced / Expert.** Union old and new records with compatible schema.

Expected: 2 rows, first channel NULL.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P149 — Dynamic overwrite scope

**Advanced / Expert.** Identify dates touched by replacement batch.

Expected: 2026-01-02.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P150 — Detect omitted records in rebuild

**Advanced / Expert.** Incoming partition has ID 2 only; find omitted IDs.

Expected: 3.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P151 — Idempotent rerun verification

**Advanced / Expert.** Simulate appending the same batch twice; find duplicated IDs.

Expected: 6 IDs, each count=2.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P152 — Source snapshot comparison

**Advanced / Expert.** Find records removed from a new extract.

Expected: 3.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P153 — Driver OOM

**Advanced / Expert.** A job calls toPandas on 500 GiB. Return a bounded summary instead.

Expected: 6, 575.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P154 — Executor OOM and fetch failure

**Advanced / Expert.** First failure is container kill, then FetchFailed. Inspect workload skew.

Expected: A=3, B=2, C=1.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P155 — Broadcast timeout

**Advanced / Expert.** Build side takes longer than timeout; verify dimension size and uniqueness.

Expected: 0 duplicate keys.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P156 — Unsplittable input

**Advanced / Expert.** One gzip stream keeps all but one scan slot idle. Demonstrate downstream repartition.

Expected: 6 rows unchanged.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P157 — Too many tiny tasks

**Advanced / Expert.** 10,000 tasks run in milliseconds. Reduce partitions for bounded fixture.

Expected: 6 rows unchanged.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P158 — NULL join key explosion

**Advanced / Expert.** Demonstrate ordinary vs null-safe equality for missing keys.

Expected: 8 pairs including (6,6).

Explain your diagnosis, implementation, validation and rollback/alternative.

## P159 — Incorrect running balance

**Advanced / Expert.** Two transactions share a date. Ensure deterministic row-level cumulative sums.

Expected: A: 50,250,450; B:25,125; C:NULL.

Explain your diagnosis, implementation, validation and rollback/alternative.

## P160 — Performance regression acceptance

**Advanced / Expert.** Validate that a broadcast join and ordinary join have identical output.

Expected: No rows.

Explain your diagnosis, implementation, validation and rollback/alternative.
