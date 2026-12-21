# basic transformations

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/01-basic-transformations.md).

## P001 — Filter successful transactions

**Beginner.** Using the provided fixture, filter successful transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[4],[5],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P002 — Select high-value IDs

**Beginner.** Using the provided fixture, select high-value IDs. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2],[3],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P003 — Project and rename

**Beginner.** Using the provided fixture, project and rename. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[3],[4],[5],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P004 — Calculate doubled amounts

**Beginner.** Using the provided fixture, calculate doubled amounts. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,100],[2,400],[3,400],[4,50],[5,200],[6,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P005 — Classify transaction amount

**Beginner.** Using the provided fixture, classify transaction amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"other"],[2,"high"],[3,"high"],[4,"other"],[5,"high"],[6,"other"]]`. Explain NULL and duplicate handling; inspect the plan.

## P006 — Replace missing amounts with zero

**Beginner.** Using the provided fixture, replace missing amounts with zero. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,50],[2,200],[3,200],[4,25],[5,100],[6,0]]`. Explain NULL and duplicate handling; inspect the plan.

## P007 — Filter two customers

**Beginner.** Using the provided fixture, filter two customers. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[3],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P008 — Select non-null amount

**Beginner.** Using the provided fixture, select non-null amount. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[2],[3],[4],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P009 — Filter by amount range inclusive

**Beginner.** Using the provided fixture, filter by amount range inclusive. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[4],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P010 — Add fixed source label

**Beginner.** Using the provided fixture, add fixed source label. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"bank"],[2,"bank"],[3,"bank"],[4,"bank"],[5,"bank"],[6,"bank"]]`. Explain NULL and duplicate handling; inspect the plan.
