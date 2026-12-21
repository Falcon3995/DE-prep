# PySpark Data Reading and Writing — Concepts 78–88

**Basics to advanced | Apache Spark 3.5.6 | Senior Data Engineer interview and production guide**

Continuation of [DataFrame Operations](day-05-concepts-54-77-dataframe-operations.md). Scope: classic PySpark, standard Spark file sources, catalog tables and JDBC. Managed runtimes and transactional table formats can have different semantics. Examples use disposable paths; do not apply overwrite or destructive operations to production data without an appropriate publication and recovery strategy.

## Contents

| Concept | Topic |
|---|---|
| 78 | Parquet internals |
| 79 | Parquet vs ORC vs Avro vs CSV vs JSON |
| 80 | Splittable vs non-splittable files |
| 81 | Compression: Snappy, GZIP, ZSTD |
| 82 | DataFrameReader and DataFrameWriter internals |
| 83 | Append vs Overwrite vs Ignore vs ErrorIfExists |
| 84 | Static vs dynamic partition overwrite |
| 85 | partitionBy vs bucketBy vs sortBy |
| 86 | JDBC parallel reads and writes |
| 87 | Controlling output file counts and sizes |
| 88 | Handling corrupt and malformed records |

## Lab setup

```python
from pyspark.sql import SparkSession, functions as F, types as T
from pathlib import Path
from tempfile import mkdtemp
from decimal import Decimal

spark = (SparkSession.builder.master("local[4]")
         .appName("SparkIOStudyLab").getOrCreate())
spark.conf.set("spark.sql.session.timeZone", "UTC")
root = Path(mkdtemp(prefix="spark-io-study-"))

schema = "txn_id long, customer_id string, txn_date string, amount decimal(18,2)"
tx = spark.createDataFrame([
    (1, "A", "2026-01-01", Decimal("100.00")),
    (2, "A", "2026-01-02", Decimal("200.00")),
    (3, "B", "2026-01-01", Decimal("50.00")),
    (4, "C", "2026-01-03", Decimal("75.00"))
], schema).withColumn("txn_date", F.to_date("txn_date"))
```

Each lab uses a fresh destination or an explicitly disposable overwrite target. JDBC requires a database and matching JDBC driver. Avro may require the corresponding Spark Avro module. Output order and file names are not guaranteed.

---

## Concept 78 — Parquet internals

### Basic English

Parquet is a binary, column-oriented file format. Instead of storing entire records consecutively like typical CSV, it organizes values of the same column together within groups of rows. This permits efficient analytical reads and compression.

```text
Rows:
  1, A, 100
  2, B, 200
  3, A, 300

Conceptual column buffers:
  txn_id:      1, 2, 3
  customer_id: A, B, A
  amount:      100, 200, 300
```

Real Parquet files are not simply three arrays: row groups, column chunks, pages, encodings and metadata provide the actual physical structure.

### Physical file layout

```text
Parquet file
├── Magic bytes: PAR1 (ordinary unencrypted file)
├── Row group 0
│   ├── Column chunk: txn_id
│   │   ├── Optional dictionary page
│   │   └── Data pages
│   ├── Column chunk: customer_id
│   └── Column chunk: amount
├── Row group 1
│   ├── Column chunk: txn_id
│   ├── Column chunk: customer_id
│   └── Column chunk: amount
├── File metadata/footer
├── Footer length
└── Magic bytes: PAR1
```

| Structure | Meaning |
|---|---|
| File | Persistent storage object containing one or more row groups |
| Row group | Horizontal subset of records |
| Column chunk | Values of one leaf column within a row group |
| Page | Encoded/compressed unit within a column chunk |
| Footer | Schema, row-group metadata, locations, statistics when present |

Nested data uses definition and repetition levels to reconstruct optional and repeated structures. A NULL does not require an ordinary value payload in every representation. Parquet logical types annotate physical types, allowing readers to interpret decimals, dates and timestamps appropriately.

### How Spark reads a Parquet query

```python
path = str(root / "parquet_lab")
tx.write.partitionBy("txn_date").parquet(path)

q = (spark.read.parquet(path)
     .filter((F.col("txn_date") == F.lit("2026-01-01").cast("date"))
             & (F.col("amount") > Decimal("75.00")))
     .select("txn_id", "amount"))
q.explain("formatted")
q.show()
assert q.count() == 1
```

Expected record: txn_id=1, amount=100.00.

Execution can involve:

1. Discover files and directory partition values.
2. Read metadata and determine schema.
3. Prune directories using partition filters.
4. Plan input splits and assign eligible row groups to tasks.
5. Read only required column chunks where supported.
6. Skip eligible row groups based on available statistics and pushed predicates.
7. Decode/decompress data; apply residual filters and produce rows or columnar batches.

Look for PartitionFilters, PushedFilters, ReadSchema and scan metrics in the physical plan. A pushed filter is not proof that every unwanted row was skipped at storage level.

### Statistics example

| Row group | Minimum amount | Maximum amount | Query: amount > 500 |
|---|---:|---:|---|
| RG0 | 10 | 300 | Can skip if trustworthy statistics support it |
| RG1 | 100 | 900 | Must consider reading |
| RG2 | 600 | 1200 | All non-null values satisfy range, subject to reader behavior |

Clustering similar values may improve skipping by narrowing min/max ranges. Randomly distributing values can make most row-group statistics overlap, limiting benefits. Metadata availability, data types, writer and reader implementations affect skipping.

### Encoding vs compression

Encoding transforms values into compact representations (dictionary, run-length/bit-packing, delta encodings, etc.). Compression codecs compress encoded page data. Low-cardinality strings can benefit from dictionary encoding; dictionary use may fall back when inefficient. Neither encoding nor compression guarantees fixed compression ratios.

### Vectorized reader

Spark's vectorized Parquet reader processes batches of column values rather than building every row individually at the scan boundary.

```text
Parquet page → decode into column vectors → columnar batch
                                      → compatible operator or ColumnarToRow
```

spark.sql.parquet.enableVectorizedReader defaults to true in Spark 3.5.6. Supported schemas and execution paths affect usage. A vectorized scan is not necessarily an entirely columnar end-to-end query.

### File vs row group vs Spark partition

A 1 GiB Parquet file can contain several row groups. Spark may create several input tasks for one file, based on planned splits and row-group boundaries. Multiple small files can also share one task.

A row group is not universally identical to a Spark execution partition. A row group can be much larger than the configured target split size; the reader does not necessarily divide that row group's work evenly across tasks.

### Inspecting metadata with optional PyArrow

```python
# Requires pyarrow installed locally; local filesystem example only.
import pyarrow.parquet as pq
files = list(Path(path).rglob("*.parquet"))
pf = pq.ParquetFile(files[0])
print(pf.metadata.num_rows, pf.metadata.num_row_groups)
for i in range(pf.metadata.num_row_groups):
    rg = pf.metadata.row_group(i)
    print("row group", i, "rows", rg.num_rows, "uncompressed bytes", rg.total_byte_size)
    for j in range(rg.num_columns):
        col = rg.column(j)
        print(col.path_in_schema, col.compression, col.statistics)
```

### Interview questions

**Why is Parquet efficient for selecting 5 of 100 columns?** A reader can avoid unneeded column chunks rather than parsing every field of a text record. Actual savings depend on column sizes and filters.

**Does Parquet provide transactions?** No. A file format alone does not provide table-level ACID transactions, concurrent-write isolation, or time travel.

**Why might a Parquet filter still read many row groups?** Statistics may be missing, ranges may overlap, predicates may be unsupported or the data may not be clustered.

---

## Concept 79 — Parquet vs ORC vs Avro vs CSV vs JSON

### Basic comparison

| Format | Organization | Schema | Typical use |
|---|---|---|---|
| Parquet | Column-oriented | Embedded | Analytics, lake storage |
| ORC | Column-oriented, stripes | Embedded | Analytics, especially Hive ecosystems |
| Avro | Record-oriented binary container | Embedded writer schema | Event exchange, record-oriented processing |
| CSV | Delimited text records | Usually external/inferred | Simple interchange |
| JSON | Text objects/records | Usually external/inferred | APIs, nested semi-structured data |

Parquet and ORC support analytical column projection and metadata-assisted filtering. Avro object container files contain blocks of encoded records, a schema and synchronization markers; they can support splitting and schema resolution. A raw Avro message is not identical to an Avro container file.

### Physical comparison

```text
Parquet: row groups → column chunks → pages
ORC: stripes → column streams / indexes → file footer
Avro OCF: header + schema → record blocks separated by sync markers
CSV: textual rows with delimiters and escaping
JSON Lines: one JSON value per record line
```

### Read/write examples

```python
tx.write.parquet(str(root / "format_parquet"))
tx.write.orc(str(root / "format_orc"))
tx.write.option("header", True).csv(str(root / "format_csv"))
tx.write.json(str(root / "format_json"))

p = spark.read.parquet(str(root / "format_parquet"))
o = spark.read.orc(str(root / "format_orc"))
c = (spark.read.schema(tx.schema).option("header", True)
     .csv(str(root / "format_csv")))
j = spark.read.schema(tx.schema).json(str(root / "format_json"))

for other in (o, c, j):
    assert p.exceptAll(other.select(*p.columns)).count() == 0
    assert other.select(*p.columns).exceptAll(p).count() == 0
```

Avro example, with the appropriate Spark 3.5.6 Avro package and matching Scala binary version installed:

```python
# Requires spark-avro module.
# tx.write.format("avro").save(str(root / "format_avro"))
# a = spark.read.format("avro").load(str(root / "format_avro"))
```

CSV cannot represent arbitrary complex Spark types directly. JSON handles nested data but text parsing and repeated field names add cost. Serialization of decimals and timestamps requires explicit round-trip validation.

### Choosing formats

| Requirement | Likely choice | Reason |
|---|---|---|
| Repeated aggregations on a few columns | Parquet/ORC | Column-oriented scans |
| Typed record interchange | Avro | Writer schema and record-oriented representation |
| Spreadsheet/business export | CSV | Broad interoperability |
| API payload or nested text exchange | JSON | Flexible human-readable structure |
| Updates, deletes, time travel | Transactional table format above data files | File format alone insufficient |

### Advanced: schema evolution

Parquet/ORC store schema information, but files in a directory can have incompatible schemas. Avro has writer-reader schema resolution rules, including compatible evolution and defaults. CSV header changes and JSON drift require explicit contracts.

Do not assume schema evolution means arbitrary types can be changed without a migration. Renames, decimal scale changes, timestamps and nested fields deserve dedicated tests.

**Interview:** Parquet is usually a strong analytical choice, but it is not universally better. Choose based on read/write pattern, supported systems, schema compatibility and measured performance.

---

## Concept 80 — Splittable vs non-splittable files

### Basic English

A splittable file can be read by multiple tasks over different portions of the same file, provided its format, compression and reader support independent access. An unsplittable file generally must be processed as a single input unit by one scan task.

```text
One 1 GiB splittable file:
  task A reads region 0
  task B reads region 1
  task C reads region 2
  ...

One 1 GiB ordinary gzip-compressed CSV:
  one task reads the compressed stream sequentially
  downstream repartition only happens after reading
```

### Splittability comparison

| Input | Typical behavior |
|---|---|
| Uncompressed line-oriented CSV/text | Splittable with supported reader |
| Ordinary gzip CSV/text | Generally unsplittable per file |
| BZIP2 text | Codec supports splitting in Hadoop ecosystem |
| Parquet with Snappy/GZIP/ZSTD page compression | Format remains independently readable by row groups |
| ORC | Stripe-based splitting supported |
| Avro object container file | Block/sync-based splitting supported |
| Multi-line JSON/CSV | Often unsplittable per file in Spark readers |

The container format matters as much as the codec. GZIP-compressed pages inside Parquet are not equivalent to gzip-wrapping an entire CSV stream. External indexes or special compression formats can change behavior.

### Numerical example

Eight workers × four task slots = 32 concurrent tasks.

- One unsplittable 32 GiB gzip CSV: one input unit, potentially one busy scan slot.
- Thirty-two independently readable 1 GiB gzip CSV files: up to 32 scan tasks, depending on planning.
- A splittable Parquet dataset: multiple row-group/split opportunities; actual parallelism depends on file layout.

A repartition(200) after the gzip scan distributes parsed records for downstream work, but cannot retroactively parallelize the first read.

### Local diagnostic

```python
data = spark.range(100000).select(F.col("id").cast("string").alias("value"))
plain = str(root / "plain_text")
gz = str(root / "gzip_text")
data.coalesce(1).write.text(plain)
data.coalesce(1).write.option("compression","gzip").text(gz)

spark.conf.set("spark.sql.files.maxPartitionBytes", 65536)
for p in (plain, gz):
    df = spark.read.text(p)
    print(p, "planned partitions:", df.rdd.getNumPartitions())
    df.explain("formatted")
    assert df.count() == 100000
```

The exact counts depend on file sizes, reader planning and Spark configuration. Restore spark.sql.files.maxPartitionBytes after the lab.

### File planning controls

| Setting | Upstream Spark 3.5.6 default | Meaning |
|---|---|---|
| spark.sql.files.maxPartitionBytes | 128 MiB | Target maximum bytes for packing file splits in applicable scans |
| spark.sql.files.openCostInBytes | 4 MiB | Estimated cost of opening a file |
| spark.sql.files.minPartitionNum | Unset | Suggested minimum scan partition count |
| spark.sql.files.maxPartitionNum | Unset | Suggested maximum scan partition count |

The suggested minimum/maximum are not guarantees. These are planning controls, not universal caps on execution or shuffle partitions.

**Interview:** Why do 100 executors remain idle while reading one huge gzip file? The source lacks independent splits. Fix upstream layout or convert to a splittable format; repartition can help only subsequent stages.

---

## Concept 81 — Compression: Snappy, GZIP and ZSTD

### Basic English

Compression reduces stored bytes and often network transfer. Decompression consumes CPU. The best codec balances storage, transfer, latency and compatibility.

| Codec | Typical trade-off | Common use |
|---|---|---|
| Snappy | Fast compression/decompression; moderate ratio | General Parquet analytics |
| GZIP | Often stronger compression; higher CPU cost | Text exchange/archive, Parquet where appropriate |
| ZSTD | Tunable ratio/speed trade-off; often efficient | Modern analytical storage |
| Uncompressed | No codec CPU overhead; larger bytes | Specific benchmarks or already-compressed payloads |

These are tendencies, not guaranteed rankings. Actual results depend on data entropy, encoding, codec implementation, compression level and hardware.

### Write and compare

```python
data = (spark.range(200000)
        .withColumn("category", F.concat(F.lit("category_"), F.col("id") % 100))
        .withColumn("description", F.repeat(F.lit("example payload "), 20)))

def data_bytes(directory):
    return sum(p.stat().st_size for p in Path(directory).rglob("*.parquet"))

for codec in ("snappy", "gzip", "zstd", "uncompressed"):
    out = str(root / ("codec_" + codec))
    data.repartition(4).write.option("compression", codec).parquet(out)
    print(codec, data_bytes(out))
    assert spark.read.parquet(out).count() == 200000
```

Local size comparison is useful, but count alone is not a complete decode benchmark; force representative column values to be evaluated, compare equal outputs and repeat cold/warm runs separately.

### Worked calculation

Suppose uncompressed output is 600 GiB:

- Codec A yields 300 GiB: ratio 2:1.
- Codec B yields 200 GiB: ratio 3:1.
- At effective 1 GiB/s transfer, ideal transfer times are 300 vs 200 seconds.
- If codec B adds 150 seconds of CPU work on the critical path, it may be slower despite saving 100 GiB.

Real I/O and CPU often overlap. Measure wall-clock time and resource cost rather than simply adding ideal times.

### Spark configuration

spark.sql.parquet.compression.codec defaults to snappy in upstream Spark 3.5.6. Writer compression options can override the default. ORC has separate compression settings. Spark shuffle compression is separate from persistent file compression.

```python
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")
# Explicit per-write override:
tx.write.option("compression", "snappy").parquet(str(root / "override_codec"))
```

### Interview traps

- Changing shuffle compression does not rewrite existing Parquet files.
- Smaller compressed files do not imply smaller decoded in-memory working sets.
- Whole-file gzip and Parquet page compression have different split behavior.
- A codec cannot fix a hot join key or a many-to-many explosion.

**Senior answer:** Benchmark representative scans and writes using storage size, CPU, elapsed time and compatibility. Use Snappy as a common baseline; evaluate ZSTD or GZIP if storage/network benefits justify their CPU costs.

---

## Concept 82 — DataFrameReader and DataFrameWriter internals

### Reader API

```python
df = (spark.read.format("parquet")
      .option("mergeSchema", "false")
      .load(str(root / "format_parquet")))
```

read is a DataFrameReader builder. format selects a data source; schema supplies an optional expected schema; option/options configure source behavior; load creates a DataFrame plan. Schema inference, metadata discovery, file listing or relation analysis can perform work before an ordinary action, so saying every part of reading is completely lazy is inaccurate.

### Reader execution flow

```text
Reader options / paths / schema
  → resolve data source and relation
  → discover metadata / infer schema if necessary
  → logical query plan
  → Catalyst optimization (projection, filters, pruning)
  → physical scan planning
  → scheduler assigns input tasks
  → reader decodes records
```

A query may combine several inputs or reuse cached data. DataSource V1 and V2 expose different capabilities; V2 sources may support additional pushdowns and distribution reporting. Supported capabilities are not universal.

### Explicit CSV schema and options

```python
csv_path = str(root / "format_csv")
reader = (spark.read.format("csv")
          .schema(tx.schema)
          .option("header", "true")
          .option("mode", "PERMISSIVE"))
csv_df = reader.load(csv_path)
```

With CSV enforceSchema=true (default), schema is applied positionally; with header=true, enforceSchema=false can validate headers against schema according to case-sensitivity settings. Test reordered headers and differing producer formats instead of assuming names always match automatically.

### Generic file-source options

| Option | Purpose / caution |
|---|---|
| pathGlobFilter | Filter file names; does not itself disable partition discovery |
| recursiveFileLookup | Recursively read files; disables normal partition inference |
| basePath | Preserve partition discovery when reading subdirectories |
| ignoreCorruptFiles | Skip certain unreadable files; data loss risk |
| ignoreMissingFiles | Continue for certain files missing after planning; completeness risk |
| modifiedBefore / modifiedAfter | Filter by file modification timestamp in supported batch reads |

File modification time is not necessarily a trustworthy business-event watermark. Do not use ignore options as silent data-quality policies.

### Writer API

```python
(tx.repartition(2)
 .write.format("parquet")
 .mode("errorifexists")
 .option("compression", "snappy")
 .save(str(root / "writer_lab")))
```

Writing is an execution-triggering operation. Spark plans transformations, distribution and writer tasks; each task writes output according to the source and commit protocol. Successful task outputs are committed, and job-level publication follows the source/committer's semantics.

```text
DataFrame plan → execute stages → writer tasks
  → task attempt outputs → task commit/abort
  → job commit/abort → destination
```

A common Hadoop file committer uses temporary output and commits selected attempts. Object stores have different rename and commit behavior. Transactional table formats have their own publication mechanisms. Ordinary DataFrameWriter.save does not guarantee atomic replacement or exactly-once business effects.

### Path vs catalog table

```python
# File location:
tx.write.parquet(str(root / "path_example"))

# Catalog table (use a disposable unique name):
import uuid
table = "io_lab_" + uuid.uuid4().hex[:10]
tx.write.format("parquet").saveAsTable(table)
spark.table(table).show()
spark.sql(f"DROP TABLE {table}")
```

saveAsTable creates or writes catalog-managed metadata, subject to catalog semantics. insertInto targets an existing table and resolves columns by position rather than name. Align columns explicitly to prevent silent misplacement. saveAsTable append uses column names for supported existing tables. Managed vs external table deletion behavior depends on catalog and table configuration.

**Interview:** A write is an action, but successful completion does not automatically imply safe reruns, transactional commits or correct schema evolution. Those depend on the sink.

---

## Concept 83 — Append vs Overwrite vs Ignore vs ErrorIfExists

### Basic semantics

| Mode | Destination exists | Main risk |
|---|---|---|
| append | Add output | Duplicate records on rerun |
| overwrite | Replace according to source/write semantics | Unintended deletion or replacement |
| ignore | Skip write | Silent stale data |
| error / errorifexists | Fail | Requires explicit rerun policy |

Default DataFrameWriter save mode is errorifexists for ordinary path saves. Some operations, including insertInto, have different handling of modes. JDBC and catalog tables may implement overwrite differently.

### Disposable path lab

```python
p = str(root / "save_modes")
tx.write.mode("errorifexists").parquet(p)
assert spark.read.parquet(p).count() == 4

tx.write.mode("append").parquet(p)
assert spark.read.parquet(p).count() == 8

tx.write.mode("ignore").parquet(p)
assert spark.read.parquet(p).count() == 8

tx.write.mode("overwrite").parquet(p)
assert spark.read.parquet(p).count() == 4
```

### Production failure scenario

Daily job appends five million rows and crashes after the destination has been partially modified. Rerun appends the same five million rows.

Without a transactional or idempotent design, duplicates or partial outputs may persist. A normal append does not deduplicate based on transaction ID. Even a successful overwrite can leave an inconsistent target if readers observe non-atomic replacement or failure occurs mid-operation.

### Safer pattern

1. Write to a unique run-specific staging location.
2. Validate schema, counts, business-key uniqueness and reconciliation totals.
3. Publish through an appropriate transactional catalog/table commit or controlled pointer/version mechanism.
4. Record batch identity and published version.
5. Retry safely and clean abandoned staging outputs according to policy.

Do not replace a live path by assuming object-store rename is atomic. Do not overwrite the same path from which the current DataFrame lazily reads. Plain file output is not equivalent to a database transaction.

### JDBC caveat

JDBC overwrite may drop/recreate a table or use supported truncate behavior when explicitly enabled and compatible. Dropping can remove indexes, constraints or privileges. Verify database dialect behavior and avoid production overwrite unless approved and designed for it.

**Interview:** Which save mode ensures exactly-once? None universally. Idempotency is an end-to-end property involving stable batch identity, sink transactions, recovery and deduplication.

---

## Concept 84 — Static vs dynamic partition overwrite

### Basic English

A partitioned table has directories such as day=2026-01-01 and day=2026-01-02. Static overwrite can remove a broader target set before writing. Dynamic overwrite replaces only partitions to which the current write actually produces rows, when supported.

```text
Existing:
 day=01 → old A
 day=02 → old B
 day=03 → old C

Incoming:
 day=02 → new B

Dynamic overwrite:
 day=01 → old A
 day=02 → new B
 day=03 → old C
```

### Local partitioned Parquet example

```python
p = str(root / "dynamic_overwrite")
tx.write.partitionBy("txn_date").parquet(p)

replacement = tx.filter("txn_id = 2").withColumn(
    "amount", F.lit(Decimal("250.00")).cast("decimal(18,2)"))

(replacement.write.mode("overwrite")
 .option("partitionOverwriteMode", "dynamic")
 .partitionBy("txn_date").parquet(p))

result = spark.read.parquet(p)
assert result.count() == 4
assert result.filter("txn_id=2").first()["amount"] == Decimal("250.00")
```

spark.sql.sources.partitionOverwriteMode defaults to STATIC in upstream Spark 3.5.6. The per-write partitionOverwriteMode option can take precedence for applicable data source writes. Hive SerDe tables and DataSource V2 providers can use different semantics; consult their specific behavior.

### Static SQL example

```sql
-- Illustrative existing partitioned table:
INSERT OVERWRITE TABLE transactions
PARTITION (txn_date = '2026-01-02')
SELECT txn_id, customer_id, amount
FROM replacement_rows;
```

A fully specified static partition restricts the target scope. A broader or unspecified partition target can remove more data depending on command and source. Do not infer static mode always deletes every table partition, or that dynamic mode is a universal feature.

### Important edge cases

- Dynamic overwrite replaces entire touched partitions, not just matching rows.
- If a touched partition contains existing records absent from incoming data, those records can be lost.
- An empty dynamic write does not generally delete an existing partition just because the job intended to refresh it.
- Unexpected late dates can overwrite unintended partitions.
- Concurrent writers targeting the same partition need isolation or conflict management.
- Some cloud committers do not support dynamic overwrite or impose restrictions.

### Validation before writing

```python
allowed = ["2026-01-02"]
unexpected = replacement.filter(
    F.col("txn_date").isNull() |
    ~F.col("txn_date").cast("string").isin(allowed))
assert unexpected.count() == 0
```

This checks target dates only; also validate that the complete intended partition contents are present.

**Interview:** Dynamic partition overwrite is suitable for rebuilding complete affected partitions. It is not a row-level upsert mechanism.

---

## Concept 85 — partitionBy vs bucketBy vs sortBy

### Three different layout controls

| Writer operation | Physical effect | Main goal |
|---|---|---|
| partitionBy("day") | Directory per partition value/combination | Partition pruning |
| bucketBy(64,"id") | Fixed hash bucket identifiers in catalog table layout | Potential shuffle avoidance |
| sortBy("id") with bucketBy | Sort records within written bucket data | Improve ordering/layout opportunities |

DataFrame.repartition is a separate runtime operation. DataFrame.sortWithinPartitions is a runtime local ordering operation; writer sortBy belongs to bucketing support in the classic writer API.

```text
Partitioned and bucketed table:
  txn_date=2026-01-01/
    bucket 0 files
    bucket 1 files
    ...
  txn_date=2026-01-02/
    bucket 0 files
    bucket 1 files
    ...
```

### Example

```python
import uuid
name = "layout_lab_" + uuid.uuid4().hex[:8]
(tx.write.format("parquet")
 .partitionBy("txn_date")
 .bucketBy(8, "customer_id")
 .sortBy("customer_id")
 .saveAsTable(name))
spark.sql(f"DESCRIBE EXTENDED {name}").show(100, truncate=False)
spark.sql(f"DROP TABLE {name}")
```

Classic bucketBy is supported with saveAsTable for appropriate file-based catalog tables, not arbitrary path-only save. Spark's bucket hash is not Hive-compatible. The tiny dataset is illustrative; three customers and three dates do not justify eight buckets in production.

### Shuffle avoidance conditions

For a repeated large-table join, compatible recognized bucketing can satisfy distribution requirements. Bucket counts, join keys, catalog metadata, planner settings and operator requirements matter. A later plan may still sort or shuffle. Multiple files per bucket can prevent a simple ordering guarantee. Path-only reading can lose catalog bucketing information.

Inspect physical plans for Bucketed scan metadata, Exchange and Sort operators.

### Design example

A 2 TiB fact table has frequent day filters and repeated joins by customer_id. Consider day storage partitions if per-day volume is healthy; evaluate bucketing if compatible catalog scans and repeated joins justify maintenance. Do not choose customer_id as a directory partition if it creates millions of tiny paths.

**Interview:** partitionBy improves selective scans; bucketBy can help compatible joins; sortBy organizes bucket output. None guarantees globally ordered query results or balanced work for hot keys.

---

## Concept 86 — JDBC parallel reads and writes

### Basic English

JDBC lets Spark communicate with a relational database. Without partitioning options, a typical JDBC read uses one Spark partition/connection for data retrieval. Large reads may need parallel queries, but concurrency can overload the source database.

```text
Spark task 0 → JDBC connection → range 0
Spark task 1 → JDBC connection → range 1
Spark task 2 → JDBC connection → range 2
Spark task 3 → JDBC connection → range 3
```

### Parallel read template

```python
import os

url = os.environ.get("LAB_JDBC_URL")
user = os.environ.get("LAB_JDBC_USER")
password = os.environ.get("LAB_JDBC_PASSWORD")

# Requires a disposable database, matching driver, credentials and network.
# Run only after DBA-approved concurrency and query scope.
if url and user and password:
    accounts = (spark.read.format("jdbc")
        .option("url", url)
        .option("dbtable", "accounts")
        .option("user", user)
        .option("password", password)
        .option("partitionColumn", "account_id")
        .option("lowerBound", "1")
        .option("upperBound", "1000001")
        .option("numPartitions", "4")
        .option("fetchsize", "1000")
        .load())
    accounts.explain("formatted")
```

partitionColumn must be an eligible numeric, date or timestamp column. lowerBound and upperBound determine partition stride; **they do not restrict the overall table rows returned**. Spark generates predicates that cover values outside the bounds as well, including a NULL-handling branch.

### Illustrative predicates

For bounds 0–100 and 4 partitions, a conceptual split is:

| Task | Predicate |
|---|---|
| 0 | id < 25 OR id IS NULL |
| 1 | id >= 25 AND id < 50 |
| 2 | id >= 50 AND id < 75 |
| 3 | id >= 75 |

Exact generated boundaries depend on Spark's stride calculations and type conversion. Values outside 0–100 are not automatically excluded.

### Incremental read

To restrict data, use a supported source filter or a trusted, bounded subquery as dbtable:

```python
# Illustrative, trusted fixed query; adapt SQL to database dialect.
subquery = "(SELECT account_id, updated_at, balance FROM accounts WHERE updated_at >= '2026-01-01' AND updated_at < '2026-01-02') src"
# Set dbtable=subquery and partitionColumn=account_id as appropriate.
```

The query option cannot be combined with partitionColumn in the standard JDBC reader; a dbtable subquery with alias is the usual alternative. Never concatenate untrusted values into SQL. Validate pushdown and database query plans. Avoid generating a nondeterministic row_number in independent partition queries: rows can be duplicated or omitted if each connection sees a different ordering or snapshot.

### JDBC skew

Suppose 90% of accounts have IDs between 0 and 25. Equal numeric ranges do not imply equal row counts. Choose a reasonably distributed indexed column, derive range boundaries from statistics, or use explicit disjoint predicates.

```python
# Example only: predicate ranges must be mutually exclusive and collectively complete.
predicates = [
    "account_id < 10 OR account_id IS NULL",
    "account_id >= 10 AND account_id < 50",
    "account_id >= 50"
]
# df = spark.read.jdbc(url, "accounts", predicates=predicates,
#                      properties={"user": user, "password": password})
```

### JDBC write

```python
# Illustrative staging write; do not run against a production database.
# (tx.coalesce(4).write.format("jdbc")
#  .option("url", url).option("dbtable", "transactions_staging")
#  .option("user", user).option("password", password)
#  .option("numPartitions", "4").option("batchsize", "1000")
#  .mode("append").save())
```

numPartitions limits write parallelism; Spark may coalesce before writing if needed. batchsize controls rows per insert batch, with upstream default 1000. fetchsize is a driver-dependent read hint, default 0. isolationLevel controls supported JDBC write transaction isolation, not a global transaction across every Spark partition.

### Advanced production risks

- Each partition may create its own database connection and transaction.
- Independent read connections may observe different snapshots during concurrent updates.
- Retries can repeat inserts if a transaction committed before Spark observed success.
- Too many concurrent queries can exhaust database CPU, I/O or connection limits.
- Pushed filters and aggregates vary by source implementation and configuration.
- Secrets should come from approved secret management, not code, logs or Git.

Use a database-approved consistent extraction strategy (snapshot, replica, CDC or other appropriate mechanism) and write to staging followed by a database transaction or idempotent merge. Test source load.

**Interview:** Does numPartitions=100 make a JDBC extract 100× faster? No. Parallelism is limited by database capacity, range balance, query plans, network and Spark resources.

---

## Concept 87 — Controlling output file counts and sizes

### Basic English

One output task can write one or more files. A partitioned write can create files for multiple storage keys in each task. Empty tasks, bucket layout, record limits, writer behavior and AQE affect final file counts.

```text
4 execution partitions
  task 0 → day A file, day B file
  task 1 → day A file
  task 2 → day B file, day C file
  task 3 → no data
Possible result: 5 data files, not 4
```

### File count inspection

```python
p = str(root / "file_count_lab")
(tx.repartition(4).write.partitionBy("txn_date").parquet(p))
files = list(Path(p).rglob("*.parquet"))
for f in files:
    print(f.relative_to(p), f.stat().st_size)
print("data files:", len(files))
```

Local Path listing is for lab data; use supported filesystem APIs or storage inventory for distributed storage. Do not count _SUCCESS, CRC or metadata files as data files.

### Techniques

| Technique | Behavior |
|---|---|
| coalesce(n) | Reduce execution partitions without full redistribution in typical use |
| repartition(n) | Shuffle rows into a new distribution |
| repartition(n, keys) | Hash distribute by keys; hot keys remain a risk |
| write.partitionBy(keys) | Organize storage directories |
| maxRecordsPerFile | Cap rows per file, not bytes |
| Compaction | Rewrite existing small files to larger files |
| AQE | Can change eligible runtime shuffle partition counts |

```python
p2 = str(root / "record_limit")
(spark.range(10000).repartition(2)
 .write.option("maxRecordsPerFile", 1000).parquet(p2))
```

A record cap can create multiple files per task. It does not guarantee files are exactly 1,000 rows or a specific size. spark.sql.files.maxRecordsPerFile defaults to 0 (no configured record cap) in Spark 3.5.6.

### Worked sizing calculation

Observed compressed output: 512 GiB/day. Desired starting file size: 256 MiB.

```text
512 × 1024 / 256 = 2048 estimated files
```

If one storage partition receives 400 GiB while another receives 1 GiB, they need very different numbers of files. A global estimate is insufficient for skewed storage keys. Measure per-key output volumes.

```python
from math import ceil
def file_targets(compressed_gib_by_key, target_mib=256):
    return {k: ceil(v * 1024 / target_mib)
            for k, v in compressed_gib_by_key.items() if v > 0}
assert file_targets({"large_day": 400, "small_day": 1}) == {
    "large_day": 1600, "small_day": 4}
```

### Sharded write example

```python
data = (spark.range(100000)
        .withColumn("day", F.when(F.col("id") < 90000, F.lit("A"))
                    .otherwise(F.lit("B"))))
# Distribute hot storage key by an independent row identifier.
sharded = data.withColumn("shard", F.pmod(F.xxhash64("id"), F.lit(16)))
(sharded.repartition(32, "day", "shard").drop("shard")
 .write.partitionBy("day").parquet(str(root / "sharded_write")))
```

This can spread hot day output across more tasks without introducing shard directories. Hash collisions, row sizes and compression still affect file count and balance. A fixed shard count for every day can create too many small files for low-volume days; tune based on per-key volume.

### Avoid the coalesce(1) trap

coalesce(1) can create a serial write bottleneck, increase task memory pressure, and produce a huge file. Use only for deliberately bounded exports or genuinely small data. A requirement for one named CSV is a separate delivery constraint; Spark normally writes a directory of generated part files.

**Interview:** spark.sql.shuffle.partitions=200 does not guarantee 200 output files, and changing it does not compact files that already exist.

---

## Concept 88 — Handling corrupt and malformed records

### Basic distinctions

| Issue | Example | Treatment |
|---|---|---|
| Missing file | Object deleted after planning | Retry or reconcile manifest |
| Corrupt file | Truncated Parquet file | Quarantine file; restore upstream |
| Malformed record | Invalid JSON syntax | Parse mode / quarantine |
| Invalid field | "abc" in numeric field | Safe conversion and explicit validation |
| Business-invalid record | Negative amount when prohibited | Domain rule validation |
| Schema drift | Producer adds/removes/changes field | Contract and migration policy |

These are different failure classes. A successfully parsed row is not necessarily valid business data.

### CSV and JSON parse modes

| Mode | Behavior for supported malformed-record handling |
|---|---|
| PERMISSIVE | Preserve recoverable data and represent malformed information according to schema/options |
| DROPMALFORMED | Drop malformed records for supported file readers |
| FAILFAST | Fail on malformed records |

from_json does not support DROPMALFORMED in Spark 3.5. For CSV, too few/many tokens do not necessarily count as corrupt records; missing fields may become NULL and extra fields may be discarded. Column pruning can affect CSV corrupt-record detection. Test actual reader behavior.

### JSON quarantine lab

```python
raw = spark.createDataFrame([
    ('{"id":"A","amount":"10.25"}',),
    ('{"id":"B","amount":"not-a-number"}',),
    ('{"id":"C","amount":"20.00"',),
    ('{"amount":"4.00"}',)
], "payload string")

schema = "id string, amount string, _corrupt_record string"
parsed = (raw.withColumn("doc", F.from_json(
    "payload", schema,
    {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"}))
    .select("payload", "doc.*")
    .withColumn("amount_decimal", F.expr("try_cast(amount AS DECIMAL(18,2))")))

classified = parsed.withColumn(
    "error_reason",
    F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_json"))
     .when(F.col("id").isNull(), F.lit("missing_id"))
     .when(F.col("amount_decimal").isNull(), F.lit("invalid_or_missing_amount"))
)
valid = classified.filter(F.col("error_reason").isNull())
quarantine = classified.filter(F.col("error_reason").isNotNull())
assert valid.count() == 1
assert quarantine.count() == 3
assert raw.count() == valid.count() + quarantine.count()
```

Retain payload and provenance under appropriate access and retention controls. Avoid dumping sensitive customer data to logs. Malformed detection can vary with schema and parser; use explicit corrupt-record field plus required-field checks.

### CSV field validation pattern

Read risky fields as strings when necessary, then parse explicitly:

```python
strings = spark.createDataFrame([
    ("001", "100.25"), ("002", "bad"), ("003", None)
], "account_id string, raw_amount string")

clean = strings.withColumn(
    "amount", F.expr("try_cast(raw_amount AS DECIMAL(18,2))"))
bad_casts = clean.filter(
    F.col("raw_amount").isNotNull() & F.col("amount").isNull())
assert bad_casts.count() == 1
```

Preserve leading zeros in account IDs. Define rounding, allowed scale, overflow and missing-value policy. try_cast returning NULL is not enough to distinguish absent values from invalid non-null input.

### Corrupt-file options

```python
# Example of explicitly choosing partial availability over completeness:
# df = (spark.read.option("ignoreCorruptFiles", "true")
#       .parquet("/approved/diagnostic/input"))
```

ignoreCorruptFiles can allow reads to continue past certain corrupt files; ignoreMissingFiles can tolerate certain missing files. Both risk partial data. They are not substitutes for quarantine, manifests, reconciliation or upstream recovery. Behavior is source- and failure-dependent.

### Production error strategy

1. Maintain expected input inventory and batch identity.
2. Record file/object provenance, source version and ingestion time where appropriate.
3. Parse with explicit schema and controlled options.
4. Classify parser errors, conversion errors and business-rule failures.
5. Route invalid records/files to protected quarantine.
6. Reconcile expected versus observed file counts, records and financial totals.
7. Fail or publish according to approved thresholds; never silently discard material records.
8. Replay corrected inputs idempotently.

### Interview scenario

A pipeline expected 10 million transactions. With ignoreCorruptFiles=true, Spark finishes successfully but only processes 9.2 million.

A strong response: identify skipped files, compare the input manifest and source totals, halt or mark the output incomplete according to SLA, recover missing data and replay safely. A successful Spark job status is not proof of completeness.

---

## Integrated production case study — Daily banking ingestion

### Scenario

A pipeline reads transactions from a database and JSON files. Volume is 1 TiB/day. Inputs contain duplicate transaction IDs, malformed amounts and schema drift. The existing output has 300,000 small Parquet files. Daily reruns currently use append and create duplicates.

### Proposed design

```text
Source database / file manifest
    → consistent bounded extraction
    → raw staging with provenance
    → explicit parse and validation
       ├─ invalid → quarantine + metrics
       └─ valid → deterministic business-key reconciliation
                    → partition-aware write to staging
                    → validate totals and completeness
                    → safe publication
                    → audit batch/version and enable replay
```

- Choose JDBC concurrency with source database capacity and snapshot consistency in mind.
- Convert unsplittable or excessively small source files to an appropriate analytical layout.
- Prefer typed Parquet for repeatable analytical scans when transactional table semantics are not independently required.
- Preserve exact monetary precision and define timestamp/time-zone contracts.
- Partition storage by a useful low-to-moderate-cardinality time key.
- Size runtime partitions from measured shuffle bytes; size output files separately from compressed output estimates.
- Treat day replacement as a complete rebuild of the intended partition, not an incremental row update.
- Avoid blind append on reruns; use an idempotent publication design.
- Compact existing files through a separate validated rewrite and prevent new small-file accumulation.
- Reconcile source/target counts, duplicate IDs, rejected counts and monetary totals before publication.

A transactional table format can address some publication and concurrent-write issues, but its detailed APIs are outside this guide.

## Senior interview questions and answers

| Question | Strong answer |
|---|---|
| Why is Parquet faster than CSV for analytics? | Typed column chunks, compression, vectorized reads and metadata-assisted skipping reduce unnecessary work. |
| What is a row group? | A horizontal subset of rows containing column chunks for that subset. |
| Is one Parquet row group one Spark partition? | Not necessarily; scan split planning determines execution tasks. |
| What is the difference between encoding and compression? | Encoding represents values efficiently; compression reduces encoded bytes. |
| Why can gzip CSV underutilize a cluster? | Ordinary gzip streams are generally unsplittable per file. |
| Why is gzip Parquet different? | Compression is within the structured file, allowing independent row-group reads. |
| Is ZSTD always better than Snappy? | No; measure CPU, I/O, data ratio and compatibility. |
| Is spark.read entirely lazy? | Data processing is generally deferred, but schema inference, metadata and planning can do work earlier. |
| Does write.mode("append") deduplicate? | No; it adds data according to sink semantics. |
| Does overwrite guarantee atomic replacement? | No; source and commit protocol determine guarantees. |
| What does dynamic overwrite replace? | Entire touched storage partitions for supported writes. |
| Can dynamic overwrite update one record safely? | Not unless the incoming data contains the complete intended partition or the sink provides separate row-level semantics. |
| partitionBy vs bucketBy? | Directory pruning versus fixed hash layout that may satisfy join distribution. |
| Does JDBC lowerBound filter records? | No; bounds determine partition stride. Use a real filter/subquery to restrict rows. |
| Why can JDBC parallel reads be inconsistent? | Separate connections may see different snapshots during concurrent writes. |
| What is fetchsize vs batchsize? | Read fetch hint versus write insert batch row count. |
| Does repartition(200) produce exactly 200 files? | No; writer keys, record limits, empty tasks and runtime behavior affect count. |
| Can maxRecordsPerFile cap bytes? | No; it caps records, not file size. |
| Why is ignoreCorruptFiles dangerous? | It may hide lost input and publish incomplete outputs. |
| What is the difference between malformed and invalid data? | Parsing failure versus valid syntax/types that fail business rules. |
| How do you make ingestion safe to retry? | Stable batch identity, validated staging, transactional/idempotent publication and replay logic. |
| Why preserve raw payload? | Supports diagnosis, reprocessing and audit, subject to privacy controls. |

## Hands-on practice checklist

- [ ] Inspect Parquet footer, row-group metadata, column chunks and statistics with PyArrow.
- [ ] Compare CSV, JSON, Parquet and ORC round trips including decimal precision.
- [ ] Compare projected Parquet scan with full-column scan.
- [ ] Observe scan partition counts for ordinary gzip vs uncompressed text.
- [ ] Compare Snappy, GZIP and ZSTD file sizes and representative read/write times.
- [ ] Read CSV with explicit schema and test header mismatch.
- [ ] Reproduce all four save modes in disposable paths.
- [ ] Demonstrate dynamic overwrite preserving untouched dates.
- [ ] Demonstrate why dynamic overwrite loses omitted rows within a touched partition.
- [ ] Inspect a disposable bucketed and partitioned catalog table.
- [ ] Design JDBC predicates and verify full, nonoverlapping coverage.
- [ ] Compare output files from coalesce, repartition and partitionBy.
- [ ] Quarantine malformed JSON and invalid numeric fields.
- [ ] Reconcile accepted, rejected and expected input records.
- [ ] Explain the integrated case study in under three minutes.

## Devil's advocate / top-tier engineering approach

Parquet, compression, partitioning and parallel JDBC reads can improve performance but introduce their own failure modes. An aggressive partition overwrite may delete valid records; a highly parallel extract may overwhelm an operational database; skipping corrupt files may hide financial losses. Choose the output grain and correctness guarantees first, then optimize measurable bottlenecks. Prove equivalence with counts, duplicate checks, schema validation and financial reconciliation. Benchmark realistic data and document rollback/replay before deployment.

## Official references

- [Spark 3.5.6 configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [Generic data source load/save](https://spark.apache.org/docs/3.5.6/sql-data-sources-load-save-functions.html)
- [Parquet data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-parquet.html)
- [ORC data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-orc.html)
- [Avro data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-avro.html)
- [CSV data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-csv.html)
- [JSON data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-json.html)
- [Generic file source options](https://spark.apache.org/docs/3.5.6/sql-data-sources-generic-options.html)
- [JDBC data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-jdbc.html)
- [SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Apache Parquet format](https://parquet.apache.org/docs/file-format/)
- [Apache ORC specification](https://orc.apache.org/specification/)
- [Apache Avro specifications](https://avro.apache.org/docs/)

Verification scope: examples and numerical expectations were reasoned from the documented APIs and sample data, not executed in a Spark runtime or against a database. Versioned references are included for further verification. JDBC, optional codecs/modules and catalog behavior require environment-specific testing.
