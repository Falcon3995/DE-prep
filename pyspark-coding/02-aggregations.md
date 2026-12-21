# aggregations

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/02-aggregations.md).

## P011 — Count rows per customer

**Intermediate.** Using the provided fixture, count rows per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",3],["B",2],["C",1]]`. Explain NULL and duplicate handling; inspect the plan.

## P012 — Sum amount by customer

**Intermediate.** Using the provided fixture, sum amount by customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",450],["B",125],["C",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P013 — Count non-null amounts

**Intermediate.** Using the provided fixture, count non-null amounts. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",3],["B",2],["C",0]]`. Explain NULL and duplicate handling; inspect the plan.

## P014 — Maximum per customer

**Intermediate.** Using the provided fixture, maximum per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",200],["B",100],["C",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P015 — Minimum per customer

**Intermediate.** Using the provided fixture, minimum per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",50],["B",25],["C",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P016 — Average per customer

**Intermediate.** Using the provided fixture, average per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",150],["B",62.5],["C",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P017 — Count distinct amounts per customer

**Intermediate.** Using the provided fixture, count distinct amounts per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",2],["B",2],["C",0]]`. Explain NULL and duplicate handling; inspect the plan.

## P018 — Conditional successful total

**Intermediate.** Using the provided fixture, conditional successful total. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",250],["B",125],["C",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P019 — Customers with at least two records

**Intermediate.** Using the provided fixture, customers with at least two records. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",3],["B",2]]`. Explain NULL and duplicate handling; inspect the plan.

## P020 — Global count and total

**Intermediate.** Using the provided fixture, global count and total. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[6,575]]`. Explain NULL and duplicate handling; inspect the plan.
