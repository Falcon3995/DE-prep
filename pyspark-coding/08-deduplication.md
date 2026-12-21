# deduplication

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/08-deduplication.md).

## P086 — Distinct full update rows

**Intermediate.** Using the provided fixture, distinct full update rows. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",1,"old"],["A",2,"new"],["A",3,"fix"],["B",1,"only"]]`. Explain NULL and duplicate handling; inspect the plan.

## P087 — Find duplicate full rows

**Intermediate.** Using the provided fixture, find duplicate full rows. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",2,"new",2]]`. Explain NULL and duplicate handling; inspect the plan.

## P088 — Find keys with multiple updates

**Intermediate.** Using the provided fixture, find keys with multiple updates. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"]]`. Explain NULL and duplicate handling; inspect the plan.

## P089 — Unique key projection

**Intermediate.** Using the provided fixture, unique key projection. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["B"]]`. Explain NULL and duplicate handling; inspect the plan.

## P090 — Latest sequence per key

**Intermediate.** Using the provided fixture, latest sequence per key. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",3],["B",1]]`. Explain NULL and duplicate handling; inspect the plan.

## P091 — Choose latest record deterministically

**Intermediate.** Using the provided fixture, choose latest record deterministically. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A","fix"],["B","only"]]`. Explain NULL and duplicate handling; inspect the plan.

## P092 — Choose earliest record deterministically

**Intermediate.** Using the provided fixture, choose earliest record deterministically. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A","old"],["B","only"]]`. Explain NULL and duplicate handling; inspect the plan.

## P093 — Find all nonlatest distinct records

**Intermediate.** Using the provided fixture, find all nonlatest distinct records. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",1],["A",2]]`. Explain NULL and duplicate handling; inspect the plan.

## P094 — Count distinct update sequences

**Intermediate.** Using the provided fixture, count distinct update sequences. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",3],["B",1]]`. Explain NULL and duplicate handling; inspect the plan.

## P095 — Detect conflicting payload per sequence

**Intermediate.** Using the provided fixture, detect conflicting payload per sequence. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[]`. Explain NULL and duplicate handling; inspect the plan.
