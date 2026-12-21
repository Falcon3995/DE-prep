# date and string functions

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/09-date-and-string-functions.md).

## P096 — Extract year

**Intermediate.** Using the provided fixture, extract year. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,2026],[2,2026],[3,2026],[4,2026],[5,2026],[6,2026]]`. Explain NULL and duplicate handling; inspect the plan.

## P097 — Extract day of month

**Intermediate.** Using the provided fixture, extract day of month. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,1],[2,2],[3,2],[4,1],[5,3],[6,3]]`. Explain NULL and duplicate handling; inspect the plan.

## P098 — Add one day

**Intermediate.** Using the provided fixture, add one day. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"2026-01-02"],[2,"2026-01-03"],[3,"2026-01-03"],[4,"2026-01-02"],[5,"2026-01-04"],[6,"2026-01-04"]]`. Explain NULL and duplicate handling; inspect the plan.

## P099 — Days since January first

**Intermediate.** Using the provided fixture, days since January first. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,0],[2,1],[3,1],[4,0],[5,2],[6,2]]`. Explain NULL and duplicate handling; inspect the plan.

## P100 — Month-end date

**Intermediate.** Using the provided fixture, month-end date. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["2026-01-31"]]`. Explain NULL and duplicate handling; inspect the plan.

## P101 — Concatenate customer and ID

**Intermediate.** Using the provided fixture, concatenate customer and ID. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"A-1"],[2,"A-2"],[3,"A-3"],[4,"B-4"],[5,"B-5"],[6,"C-6"]]`. Explain NULL and duplicate handling; inspect the plan.

## P102 — Extract account digits

**Intermediate.** Using the provided fixture, extract account digits. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"001"],[2,"002"],[3,"003"],[4,"004"]]`. Explain NULL and duplicate handling; inspect the plan.

## P103 — Replace leading zeros for display only

**Intermediate.** Using the provided fixture, replace leading zeros for display only. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"1"],[2,"2"],[3,"3"],[4,"4"]]`. Explain NULL and duplicate handling; inspect the plan.

## P104 — Name length after trim

**Intermediate.** Using the provided fixture, name length after trim. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,4],[2,0],[3,null],[4,3]]`. Explain NULL and duplicate handling; inspect the plan.

## P105 — Format date as year-month

**Intermediate.** Using the provided fixture, format date as year-month. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["2026-01"]]`. Explain NULL and duplicate handling; inspect the plan.
