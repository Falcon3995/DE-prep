# data cleansing

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/07-data-cleansing.md).

## P076 — Trim raw name

**Intermediate.** Using the provided fixture, trim raw name. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"Ravi"],[2,""],[3,null],[4,"RAM"]]`. Explain NULL and duplicate handling; inspect the plan.

## P077 — Normalize name case

**Intermediate.** Using the provided fixture, normalize name case. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"ravi"],[2,""],[3,null],[4,"ram"]]`. Explain NULL and duplicate handling; inspect the plan.

## P078 — Find blank names

**Intermediate.** Using the provided fixture, find blank names. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2]]`. Explain NULL and duplicate handling; inspect the plan.

## P079 — Find missing names

**Intermediate.** Using the provided fixture, find missing names. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[3]]`. Explain NULL and duplicate handling; inspect the plan.

## P080 — Safe integer parsing

**Intermediate.** Using the provided fixture, safe integer parsing. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,10],[2,null],[3,null],[4,20]]`. Explain NULL and duplicate handling; inspect the plan.

## P081 — Quarantine invalid nonnull numeric values

**Intermediate.** Using the provided fixture, quarantine invalid nonnull numeric values. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2]]`. Explain NULL and duplicate handling; inspect the plan.

## P082 — Preserve leading zero IDs

**Intermediate.** Using the provided fixture, preserve leading zero IDs. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"001"],[2,"002"],[3,"003"],[4,"004"]]`. Explain NULL and duplicate handling; inspect the plan.

## P083 — Canonicalize blanks to NULL

**Intermediate.** Using the provided fixture, canonicalize blanks to NULL. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"Ravi"],[2,null],[3,null],[4,"RAM"]]`. Explain NULL and duplicate handling; inspect the plan.

## P084 — Find invalid or missing amounts

**Intermediate.** Using the provided fixture, find invalid or missing amounts. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2],[3]]`. Explain NULL and duplicate handling; inspect the plan.

## P085 — Replace missing names with explicit label

**Intermediate.** Using the provided fixture, replace missing names with explicit label. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1," Ravi "],[2,""],[3,"UNKNOWN"],[4,"RAM"]]`. Explain NULL and duplicate handling; inspect the plan.
