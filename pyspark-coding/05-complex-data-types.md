# complex data types

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/05-complex-data-types.md).

## P056 — Get first array element

**Intermediate.** Using the provided fixture, get first array element. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"red"],[2,null],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P057 — Count array elements with null preserved

**Intermediate.** Using the provided fixture, count array elements with null preserved. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,2],[2,0],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P058 — Explode tags

**Intermediate.** Using the provided fixture, explode tags. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"red"],[1,"blue"]]`. Explain NULL and duplicate handling; inspect the plan.

## P059 — Explode outer tags

**Intermediate.** Using the provided fixture, explode outer tags. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"red"],[1,"blue"],[2,null],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P060 — Position and tag

**Intermediate.** Using the provided fixture, position and tag. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,0,"red"],[1,1,"blue"]]`. Explain NULL and duplicate handling; inspect the plan.

## P061 — Extract struct city

**Intermediate.** Using the provided fixture, extract struct city. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,"Cleveland"],[2,"Akron"],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P062 — Read map USD value

**Intermediate.** Using the provided fixture, read map USD value. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,10],[2,null],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P063 — Uppercase array entries

**Intermediate.** Using the provided fixture, uppercase array entries. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,["RED","BLUE"]],[2,[]],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P064 — Keep tags beginning with b

**Intermediate.** Using the provided fixture, keep tags beginning with b. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,["blue"]],[2,[]],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.

## P065 — Test membership in tags

**Intermediate.** Using the provided fixture, test membership in tags. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1,true],[2,false],[3,null]]`. Explain NULL and duplicate handling; inspect the plan.
