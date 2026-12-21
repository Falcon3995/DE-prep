# nested json

Use the [shared datasets](datasets/README.md). Expected rows are unordered; NULL means Python None. Try each question before opening [solutions](solutions/06-nested-json.md).

## P066 — Parse event ID

**Intermediate.** Using the provided fixture, parse event ID. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1"],["e2"],[null]]`. Explain NULL and duplicate handling; inspect the plan.

## P067 — Extract nested customer

**Intermediate.** Using the provided fixture, extract nested customer. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["A"],["B"],[null]]`. Explain NULL and duplicate handling; inspect the plan.

## P068 — Flatten event lines

**Intermediate.** Using the provided fixture, flatten event lines. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1","x",2],["e1","y",1]]`. Explain NULL and duplicate handling; inspect the plan.

## P069 — Preserve empty parent events

**Intermediate.** Using the provided fixture, preserve empty parent events. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1","x"],["e1","y"],["e2",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P070 — Count lines per valid event

**Intermediate.** Using the provided fixture, count lines per valid event. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1",2],["e2",0]]`. Explain NULL and duplicate handling; inspect the plan.

## P071 — Total quantity without exploding

**Intermediate.** Using the provided fixture, total quantity without exploding. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1",3],["e2",0]]`. Explain NULL and duplicate handling; inspect the plan.

## P072 — Identify invalid or missing event IDs

**Intermediate.** Using the provided fixture, identify invalid or missing event IDs. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[3]]`. Explain NULL and duplicate handling; inspect the plan.

## P073 — Count successfully identified events

**Intermediate.** Using the provided fixture, count successfully identified events. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[[2]]`. Explain NULL and duplicate handling; inspect the plan.

## P074 — Extract first SKU safely

**Intermediate.** Using the provided fixture, extract first SKU safely. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1","x"],["e2",null]]`. Explain NULL and duplicate handling; inspect the plan.

## P075 — Serialize parsed customer back to JSON

**Intermediate.** Using the provided fixture, serialize parsed customer back to JSON. Return only the columns implied by the expected result, with the same multiplicities. Expected rows: `[["e1","{\"id\":\"A\"}"],["e2","{\"id\":\"B\"}"]]`. Explain NULL and duplicate handling; inspect the plan.
