# advanced coding problems

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/10-advanced-coding-problems.md).

## P106 — Daily transaction totals

**Advanced.** Using the provided fixture, daily transaction totals. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["2026-01-01",75],["2026-01-02",400],["2026-01-03",100]]`. Explain NULL and duplicate handling; inspect the plan.

## P107 — Days with at least two transactions

**Advanced.** Using the provided fixture, days with at least two transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["2026-01-01"],["2026-01-02"],["2026-01-03"]]`. Explain NULL and duplicate handling; inspect the plan.

## P108 — Find transactions above customer average

**Advanced.** Using the provided fixture, find transactions above customer average. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2],[3],[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P109 — Find first successful transaction per customer

**Advanced.** Using the provided fixture, find first successful transaction per customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[1],[4],[6]]`. Explain NULL and duplicate handling; inspect the plan.

## P110 — Find customer with highest total

**Advanced.** Using the provided fixture, find customer with highest total. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",450]]`. Explain NULL and duplicate handling; inspect the plan.

## P111 — Customers with cancelled transactions

**Advanced.** Using the provided fixture, customers with cancelled transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"]]`. Explain NULL and duplicate handling; inspect the plan.

## P112 — Customers with only successful transactions

**Advanced.** Using the provided fixture, customers with only successful transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["B"],["C"]]`. Explain NULL and duplicate handling; inspect the plan.

## P113 — Pivot success and cancellation counts

**Advanced.** Using the provided fixture, pivot success and cancellation counts. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",2,1],["B",2,0],["C",1,0]]`. Explain NULL and duplicate handling; inspect the plan.

## P114 — Count unique customer-date pairs

**Advanced.** Using the provided fixture, count unique customer-date pairs. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[5]]`. Explain NULL and duplicate handling; inspect the plan.

## P115 — Find missing daily dates for B

**Advanced.** Using the provided fixture, find missing daily dates for B. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["2026-01-02"]]`. Explain NULL and duplicate handling; inspect the plan.

## P116 — Calculate region totals for matched transactions

**Advanced.** Using the provided fixture, calculate region totals for matched transactions. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["East",450],["West",125]]`. Explain NULL and duplicate handling; inspect the plan.

## P117 — Find customers with exactly one distinct amount excluding NULL

**Advanced.** Using the provided fixture, find customers with exactly one distinct amount excluding NULL. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[]`. Explain NULL and duplicate handling; inspect the plan.

## P118 — List distinct amounts in sorted arrays

**Advanced.** Using the provided fixture, list distinct amounts in sorted arrays. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A",[50,200]],["B",[25,100]],["C",[]]]`. Explain NULL and duplicate handling; inspect the plan.

## P119 — Count transactions by customer and success status

**Advanced.** Using the provided fixture, count transactions by customer and success status. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A","OK",2],["A","CANCELLED",1],["B","OK",2],["C","OK",1]]`. Explain NULL and duplicate handling; inspect the plan.

## P120 — Compute grand total and regional subtotals

**Advanced.** Using the provided fixture, compute grand total and regional subtotals. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["East",450],["West",125],[null,575]]`. Explain NULL and duplicate handling; inspect the plan.
