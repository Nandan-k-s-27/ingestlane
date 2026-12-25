# Compared with dlt

[dlt](https://dlthub.com/docs/intro) does this job, is maintained by a company, and is what I would propose at work.
This library exists to show what such a tool has to get right.

## The same job, measured

250,000 rows with four columns, from a local SQLite file to Parquet files on disk, 50,000 rows per batch. One run
each on 23 December 2026, i5-1135G7 with 8 GB, Windows 11, Python 3.12, dlt 1.34.0. The laptop was busy and short of
memory, so read the processor time and ignore small differences.

| | Processor time | Wall time | Peak memory |
|---|---|---|---|
| ingestlane | 9.5 s | 11.0 s | 163 MB |
| dlt, default backend | 36.5 s | 50.7 s | 222 MB |
| dlt, `backend="pyarrow"` | 20.8 s | 40.0 s | 422 MB |

This is not "faster than dlt". dlt does more in that time: it infers and versions a schema, normalizes the data and
writes load packages with their own state. A tool that skips this work finishes earlier.

Reproduce it with [benchmarks/database_to_parquet.py](../benchmarks/database_to_parquet.py) and
[benchmarks/dlt_equivalent.py](../benchmarks/dlt_equivalent.py).

## Differences that matter

| | ingestlane | dlt |
|---|---|---|
| Definition | YAML, checked before anything runs | Python, or a declarative REST configuration |
| Columns | Listed by you; anything else is reported, not loaded | Inferred; new columns appear by themselves |
| Bad records | Rejects file with the rule that was broken | Schema contracts decide per column or type |
| Writing | Append to Parquet; the warehouse merges | Append, replace or merge into many destinations |
| Connectors | Three | Very many |

I did not test how dlt behaves when it is killed, so this page makes no claim about it.

**Choose dlt** for almost everything: many sources, loading straight into a warehouse, nested data.
**This approach fits** when a few sources must follow an agreed schema and somebody has to explain each rejected
record.
