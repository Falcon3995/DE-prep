# joins and set operations

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/04-joins-and-set-operations.md).

## P041 — Inner join to known customers

**Intermediate.** Using the provided fixture, inner join to known customers. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[3],[4],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P042 — Left join preserves transactions

**Intermediate.** Using the provided fixture, left join preserves transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"East"],[2,"East"],[3,"East"],[4,"West"],[5,"West"],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P043 — Find transactions without dimension

**Intermediate.** Using the provided fixture, find transactions without dimension. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P044 — Find transactions with dimension

**Intermediate.** Using the provided fixture, find transactions with dimension. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[3],[4],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P045 — Find dimension without transactions

**Intermediate.** Using the provided fixture, find dimension without transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["D"]]`. Explain NULL and duplicate handling; inspect the plan.

## P046 — Full join distinct customer keys

**Intermediate.** Using the provided fixture, full join distinct customer keys. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["B"],["C"],["D"]]`. Explain NULL and duplicate handling; inspect the plan.

## P047 — Right join dimension coverage

**Intermediate.** Using the provided fixture, right join dimension coverage. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"A"],[2,"A"],[3,"A"],[4,"B"],[5,"B"],[null,"D"]]`. Explain NULL and duplicate handling; inspect the plan.

## P048 — Cross join customers and currencies

**Intermediate.** Using the provided fixture, cross join customers and currencies. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A","USD"],["A","EUR"],["B","USD"],["B","EUR"],["D","USD"],["D","EUR"]]`. Explain NULL and duplicate handling; inspect the plan.

## P049 — Union all ID subsets

**Intermediate.** Using the provided fixture, union all ID subsets. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[2]]`. Explain NULL and duplicate handling; inspect the plan.

## P050 — Union by name reordered columns

**Intermediate.** Using the provided fixture, union by name reordered columns. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"A"],[2,"A"]]`. Explain NULL and duplicate handling; inspect the plan.

## P051 — Intersect customer lists

**Intermediate.** Using the provided fixture, intersect customer lists. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["B"]]`. Explain NULL and duplicate handling; inspect the plan.

## P052 — Except distinct customer lists

**Intermediate.** Using the provided fixture, except distinct customer lists. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["C"]]`. Explain NULL and duplicate handling; inspect the plan.

## P053 — Except all multiplicities

**Intermediate.** Using the provided fixture, except all multiplicities. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["A"],["B"],["C"]]`. Explain NULL and duplicate handling; inspect the plan.

## P054 — Intersect all multiplicities

**Intermediate.** Using the provided fixture, intersect all multiplicities. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["B"]]`. Explain NULL and duplicate handling; inspect the plan.

## P055 — Null-safe self match on amount

**Intermediate.** Using the provided fixture, null-safe self match on amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,1],[2,2],[2,3],[3,2],[3,3],[4,4],[5,5],[6,6]]`. Explain NULL and duplicate handling; inspect the plan.
