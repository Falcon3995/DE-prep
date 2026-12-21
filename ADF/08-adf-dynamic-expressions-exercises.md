# 08 — ADF dynamic expressions: 40 coding exercises

**Beginner → advanced | ASD-STE100-inspired**

Dynamic content evaluates at runtime. A whole expression beginning with @ can return a typed value; interpolation @{...} returns a string. Use pipeline parameters for immutable inputs, dataset parameters for locations, variables for mutable state, and activity outputs for dependencies. Use the correct editor context: dataset(), item() and activity() are not interchangeable. Define example parameters with the appropriate type before testing.

```mermaid
flowchart LR
 T[Trigger] --> P[Pipeline parameter] --> A[Activity binding] --> D[Dataset parameter] --> F[File path]
```

Attempt each exercise before opening the solution. Inputs and outputs are illustrative. Expressions use the ADF pipeline expression language, not Mapping Data Flow expressions.

## Level 1: Strings and references

### 1. Join two strings
**Input:** 'raw/' and 'orders'

**Expected output:** raw/orders

<details><summary>Solution</summary>

```text
@concat('raw/','orders')
```

</details>

### 2. Read pipeline parameter
**Input:** tableName = Orders

**Expected output:** Orders

<details><summary>Solution</summary>

```text
@pipeline().parameters.tableName
```

</details>

### 3. Read dataset parameter
**Input:** folder = raw/orders

**Expected output:** raw/orders

<details><summary>Solution</summary>

```text
@dataset().folder
```

</details>

### 4. Read variable
**Input:** status = READY

**Expected output:** READY

<details><summary>Solution</summary>

```text
@variables('status')
```

</details>

### 5. Uppercase
**Input:** 'orders'

**Expected output:** ORDERS

<details><summary>Solution</summary>

```text
@toUpper('orders')
```

</details>

### 6. Lowercase
**Input:** 'CSV'

**Expected output:** csv

<details><summary>Solution</summary>

```text
@toLower('CSV')
```

</details>

### 7. Remove surrounding spaces
**Input:** '  ABC  '

**Expected output:** ABC

<details><summary>Solution</summary>

```text
@trim('  ABC  ')
```

</details>

### 8. Replace file extension
**Input:** 'orders.csv'

**Expected output:** orders.parquet

<details><summary>Solution</summary>

```text
@replace('orders.csv','.csv','.parquet')
```

</details>

### 9. Extract year
**Input:** '2026-01-15'

**Expected output:** 2026 (string)

<details><summary>Solution</summary>

```text
@substring('2026-01-15',0,4)
```

</details>

### 10. Split file name
**Input:** 'orders.csv'

**Expected output:** ['orders','csv']

<details><summary>Solution</summary>

```text
@split('orders.csv','.')
```

</details>

## Level 2: Dates and collections

### 11. Get last element
**Input:** ['a','b','c']

**Expected output:** c

<details><summary>Solution</summary>

```text
@last(createArray('a','b','c'))
```

</details>

### 12. Get first element
**Input:** ['a','b','c']

**Expected output:** a

<details><summary>Solution</summary>

```text
@first(createArray('a','b','c'))
```

</details>

### 13. Count characters
**Input:** 'orders'

**Expected output:** 6

<details><summary>Solution</summary>

```text
@length('orders')
```

</details>

### 14. Check filename suffix
**Input:** 'orders.csv'

**Expected output:** true

<details><summary>Solution</summary>

```text
@endsWith('orders.csv','.csv')
```

</details>

### 15. Check prefix
**Input:** 'raw/orders'

**Expected output:** true

<details><summary>Solution</summary>

```text
@startsWith('raw/orders','raw/')
```

</details>

### 16. Format business date
**Input:** batchDate = 2026-01-15T00:00:00Z

**Expected output:** 2026/01/15

<details><summary>Solution</summary>

```text
@formatDateTime(pipeline().parameters.batchDate,'yyyy/MM/dd')
```

</details>

### 17. Previous day
**Input:** 2026-01-15T00:00:00Z

**Expected output:** 2026-01-14

<details><summary>Solution</summary>

```text
@addDays('2026-01-15T00:00:00Z',-1,'yyyy-MM-dd')
```

</details>

### 18. Next hour
**Input:** 2026-01-15T10:00:00Z

**Expected output:** 11:00

<details><summary>Solution</summary>

```text
@addHours('2026-01-15T10:00:00Z',1,'HH:mm')
```

</details>

### 19. Generate partition path
**Input:** batchDate = 2026-01-15T00:00:00Z

**Expected output:** raw/year=2026/month=01/day=15

<details><summary>Solution</summary>

```text
@concat('raw/year=',formatDateTime(pipeline().parameters.batchDate,'yyyy'),'/month=',formatDateTime(pipeline().parameters.batchDate,'MM'),'/day=',formatDateTime(pipeline().parameters.batchDate,'dd'))
```

</details>

### 20. Convert UTC to Eastern local clock
**Input:** 2026-01-15T15:00:00Z

**Expected output:** 10:00

<details><summary>Solution</summary>

```text
@convertFromUtc('2026-01-15T15:00:00Z','Eastern Standard Time','HH:mm')
```

</details>

## Level 3: Logic and conversion

### 21. Test equality
**Input:** mode = incremental

**Expected output:** true

<details><summary>Solution</summary>

```text
@equals(pipeline().parameters.mode,'incremental')
```

</details>

### 22. Select load mode
**Input:** isFull = false (Boolean)

**Expected output:** incremental

<details><summary>Solution</summary>

```text
@if(pipeline().parameters.isFull,'full','incremental')
```

</details>

### 23. Combine conditions
**Input:** rowsRead=10, rowsCopied=10

**Expected output:** true

<details><summary>Solution</summary>

```text
@and(equals(activity('Copy1').output.rowsRead,10),equals(activity('Copy1').output.rowsCopied,10))
```

</details>

### 24. Check either supported extension
**Input:** fileName = orders.json

**Expected output:** true

<details><summary>Solution</summary>

```text
@or(endsWith(pipeline().parameters.fileName,'.csv'),endsWith(pipeline().parameters.fileName,'.json'))
```

</details>

### 25. Negate a condition
**Input:** enabled=false

**Expected output:** true

<details><summary>Solution</summary>

```text
@not(pipeline().parameters.enabled)
```

</details>

### 26. Check empty array
**Input:** items=[]

**Expected output:** true

<details><summary>Solution</summary>

```text
@empty(pipeline().parameters.items)
```

</details>

### 27. Check membership
**Input:** ['SQL','REST'], REST

**Expected output:** true

<details><summary>Solution</summary>

```text
@contains(createArray('SQL','REST'),'REST')
```

</details>

### 28. Null fallback
**Input:** null

**Expected output:** unknown

<details><summary>Solution</summary>

```text
@coalesce(null,'unknown')
```

</details>

### 29. Convert number string
**Input:** '42'

**Expected output:** 42 (integer)

<details><summary>Solution</summary>

```text
@int('42')
```

</details>

### 30. Convert integer to string
**Input:** 42

**Expected output:** 42 (string)

<details><summary>Solution</summary>

```text
@string(42)
```

</details>

## Level 4: Production activity outputs

### 31. Parse JSON object
**Input:** '{"table":"orders"}'

**Expected output:** orders

<details><summary>Solution</summary>

```text
@json('{"table":"orders"}').table
```

</details>

### 32. Read Lookup single result
**Input:** output.firstRow.watermark = 2026-01-15

**Expected output:** 2026-01-15

<details><summary>Solution</summary>

```text
@activity('Lookup1').output.firstRow.watermark
```

</details>

### 33. Read Lookup array
**Input:** output.value = [{"table":"Orders"},{"table":"Customers"}]

**Expected output:** array of two objects

<details><summary>Solution</summary>

```text
@activity('Lookup1').output.value
```

</details>

### 34. Read current ForEach object
**Input:** item = {"table":"Orders"}

**Expected output:** Orders

<details><summary>Solution</summary>

```text
@item().table
```

</details>

### 35. Get file listing
**Input:** Get Metadata output.childItems = [{"name":"a.csv","type":"File"}]

**Expected output:** array of child objects

<details><summary>Solution</summary>

```text
@activity('ListFiles').output.childItems
```

</details>

### 36. Check copy counts
**Input:** rowsRead=100, rowsCopied=99

**Expected output:** false

<details><summary>Solution</summary>

```text
@equals(activity('Copy1').output.rowsRead,activity('Copy1').output.rowsCopied)
```

</details>

### 37. Get attempt identifier
**Input:** pipeline run ID = R123 (illustrative)

**Expected output:** R123

<details><summary>Solution</summary>

```text
@pipeline().RunId
```

</details>

### 38. Get trigger execution timestamp
**Input:** TriggerTime = 2026-01-15T10:00:00Z

**Expected output:** 2026-01-15

<details><summary>Solution</summary>

```text
@formatDateTime(pipeline().TriggerTime,'yyyy-MM-dd')
```

</details>

### 39. Generate stable batch directory
**Input:** tableName=Orders, batchId=B001

**Expected output:** raw/Orders/batch=B001

<details><summary>Solution</summary>

```text
@concat('raw/',pipeline().parameters.tableName,'/batch=',pipeline().parameters.batchId)
```

</details>

### 40. Parse notebook return
**Input:** RunNotebook output.runOutput is JSON string '{"status":"OK","rows":10}'

**Expected output:** 10 (number)

<details><summary>Solution</summary>

```text
@json(activity('RunNotebook').output.runOutput).rows
```

</details>

## Common production mistakes
- Use a Boolean expression for If Condition, not the text 'true'.
- ForEach requires an array. Do not interpolate an array into a string.
- Use firstRow only for Lookup with firstRowOnly enabled; use value otherwise.
- Do not mutate shared variables in parallel loops.
- Use explicit business-window parameters for reruns; utcNow() and TriggerTime may differ from the intended business interval.
- Do not build SQL with untrusted input. Use supported typed parameters or strict allowlists and validation.
- Inspect actual activity output shapes; not all connectors emit row counts, and notebook output can already be an object.
- For timestamp watermarks use UTC and consistent precision; formatting to a date can lose changes.

Reference: https://learn.microsoft.com/en-us/azure/data-factory/control-flow-expression-language-functions

Score: one point per correct expression and explanation. Target 36/40. Test in Debug against synthetic data before using in production.
