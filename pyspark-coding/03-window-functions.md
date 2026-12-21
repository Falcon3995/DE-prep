# window functions

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/03-window-functions.md).

## P021 — Latest transaction per customer

**Intermediate.** Using the provided fixture, latest transaction per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[3],[5],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P022 — Earliest transaction per customer

**Intermediate.** Using the provided fixture, earliest transaction per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[4],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P023 — Exactly top two amounts per customer

**Intermediate.** Using the provided fixture, exactly top two amounts per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2],[3],[4],[5],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P024 — Highest amount including ties

**Intermediate.** Using the provided fixture, highest amount including ties. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2],[3],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P025 — Second distinct amount

**Intermediate.** Using the provided fixture, second distinct amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[4]]`. Explain NULL and duplicate handling; inspect the plan.

## P026 — Rank amounts including gaps for A

**Intermediate.** Using the provided fixture, rank amounts including gaps for A. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,3],[2,1],[3,1]]`. Explain NULL and duplicate handling; inspect the plan.

## P027 — Dense ranks for A

**Intermediate.** Using the provided fixture, dense ranks for A. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,2],[2,1],[3,1]]`. Explain NULL and duplicate handling; inspect the plan.

## P028 — Previous amount

**Intermediate.** Using the provided fixture, previous amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,null],[2,50],[3,200],[4,null],[5,25],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P029 — Next amount

**Intermediate.** Using the provided fixture, next amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,200],[2,200],[3,null],[4,100],[5,null],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P030 — Difference from previous amount

**Intermediate.** Using the provided fixture, difference from previous amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,null],[2,150],[3,0],[4,null],[5,75],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P031 — Running sum by row

**Intermediate.** Using the provided fixture, running sum by row. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,250],[3,450],[4,25],[5,125],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P032 — Trailing two records

**Intermediate.** Using the provided fixture, trailing two records. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,250],[3,400],[4,25],[5,125],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P033 — Customer total on every row

**Intermediate.** Using the provided fixture, customer total on every row. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,450],[2,450],[3,450],[4,125],[5,125],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P034 — Customer row count on every row

**Intermediate.** Using the provided fixture, customer row count on every row. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,3],[2,3],[3,3],[4,2],[5,2],[6,1]]`. Explain NULL and duplicate handling; inspect the plan.

## P035 — First amount in customer sequence

**Intermediate.** Using the provided fixture, first amount in customer sequence. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,50],[3,50],[4,25],[5,25],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P036 — Last amount in customer sequence

**Intermediate.** Using the provided fixture, last amount in customer sequence. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,200],[2,200],[3,200],[4,100],[5,100],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P037 — Calendar-day peer running sum

**Intermediate.** Using the provided fixture, calendar-day peer running sum. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,450],[3,450],[4,25],[5,125],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P038 — Trailing two calendar dates

**Intermediate.** Using the provided fixture, trailing two calendar dates. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,450],[3,450],[4,25],[5,100],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P039 — Assign two tiles to A

**Intermediate.** Using the provided fixture, assign two tiles to A. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,1],[2,1],[3,2]]`. Explain NULL and duplicate handling; inspect the plan.

## P040 — Find new maximum amounts in sequence

**Intermediate.** Using the provided fixture, find new maximum amounts in sequence. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[4],[5]]`. Explain NULL and duplicate handling; inspect the plan.
