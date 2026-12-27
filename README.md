# Ingestlane

Adding a data source should mean writing 25 lines of YAML, not another script. Ingestlane is a typed Python library
that reads REST APIs, databases and object storage, checks every record, and writes Parquet. If it dies in the
middle, run it again: nothing is lost, and nothing is written twice.

> For real work, look at [dlt](https://dlthub.com/docs/intro) first. I built this to understand what such a tool has
> to get right. See [the comparison](docs/dlt-comparison.md).

## Quick start

You need [uv](https://docs.astral.sh/uv/). Nothing else, no Docker, no account.

```bash
git clone https://github.com/Nandan-k-s-27/ingestlane
cd ingestlane
uv sync
uv run python -m examples.crash_demo
```

This starts a small API that fails one request in five, kills the run in the middle, runs it again and counts:

```text
The API holds 1000 orders, 10 of them invalid. One request in five fails.
Killed after 7 batches. On disk: 347 rows.
Same command again, 5 seconds.
Valid orders delivered: 990 of 990. Missing: 0.
Rejected with a reason: 10 of 10.
Delivered twice: 11, all within the last 0:10:00. That is `overlap` at work.
Correct.
```

To try it by hand, start `uv run python examples/demo_api/server.py --flaky` in one terminal. In another one, set the
variable `PARTNER_API_TOKEN` to `demo-token` and run `uv run ingestlane run examples/partner_orders.yml`.

## What you write

```yaml
name: partner_orders

source:
  type: rest
  base_url: https://partner.example.com
  path: /v1/orders
  token: {env: PARTNER_API_TOKEN}      # the name of a variable; there is no field for the secret itself
  records_path: data
  next_cursor_path: meta.next_cursor
  rate_limit: {requests: 5, per_seconds: 1}

cursor:
  field: updated_at
  initial: "2026-01-01T00:00:00Z"
  overlap: PT10M                       # read ten minutes again, because records can arrive late

key: [order_id]

columns:
  order_id: string
  amount: decimal
  updated_at: timestamp

destination:
  type: object_storage
  url: s3://landing/partner_orders
```

```bash
ingestlane validate partner_orders.yml     # check the file without calling anything
ingestlane run partner_orders.yml          # logs on stderr, one line of JSON on stdout
ingestlane state partner_orders            # how far it has read; --reset starts again
ingestlane connectors                      # installed source types
```

| Exit code | Meaning |
|---|---|
| 0 | Done |
| 1 | The source, the destination or the data had a problem. Safe to run again |
| 2 | The definition or the environment is wrong |
| 3 | This pipeline is already running |
| 130, 143 | Stopped by Ctrl+C or SIGTERM. Run again to continue |

From Python: `run_pipeline(load_pipeline("partner_orders.yml"))`. All settings are in
[docs/configuration.md](docs/configuration.md).

**Repeats and `overlap`.** With an overlap, records in that range arrive again on the next run, on purpose. Merge by
`key` in the warehouse. With `overlap: PT0S` every record arrives exactly once, and late ones are missed. Files can be
late too: see `min_age` in [docs/configuration.md](docs/configuration.md#object_storage).

## Running it in production

[docs/operations.md](docs/operations.md) covers the container image, scheduling, checkpoints, alerts, timeouts and
what to do when a run fails. To report a vulnerability, see [SECURITY.md](SECURITY.md). To work on the code, see
[CONTRIBUTING.md](CONTRIBUTING.md).

## Architecture

```mermaid
flowchart LR
  Y["YAML definition"] --> C["Config models<br/>Pydantic, strict"]
  C --> R["Runner"]
  subgraph src["Sources (plugins)"]
    S1["REST"]
    S2["Database"]
    S3["Object storage"]
  end
  R --> src
  src -->|"batches"| V["Validation<br/>and window filter"]
  V -->|"valid"| D["Destination<br/>replaces by batch id"]
  V -->|"invalid"| Q["Rejects file<br/>with reasons"]
  D --> K[("Checkpoint store")]
  K -->|"resume here"| R
```

The rule that carries it: **save the window, write the data, save the checkpoint**, in that order, and name a batch
by its place in the window. A crash can only leave the checkpoint one batch behind, and the next run replaces that
batch. [docs/design.md](docs/design.md) explains why each part is needed and lists the known limits.

## Edge cases it handles

| What happens | What it does |
|---|---|
| Killed between writing and saving the checkpoint | Removes that batch and reads it again |
| A row changes between the crash and the replay | No duplicate, because the batch id does not depend on the content |
| Many rows share a timestamp at a page boundary | Pages by timestamp and key |
| The key is not unique | Stops, instead of losing one of the rows |
| One row is dated 2099 | Leaves it for later; the cursor does not jump past everything else |
| The API asks for a pause | Follows `Retry-After`, as seconds or as a date. Ends the run if it is very long |
| A saved page cursor has expired | Reads that window again without repeating anything |
| The API returns the same page forever | Stops |
| "Next page" points to another host | Follows it without the token |
| The schema changes and most records fail | Stops, and the checkpoint never moves past the bad records |
| The path to the next page is misspelled | Stops, instead of reading only the first page |
| The columns or the destination change after a crash | Reads the unfinished window again, so one window never mixes two definitions |
| A record is broken | Goes to the rejects file with the column and the rule |
| `0.1`, `1e999999999`, `NaN`, half an emoji | Kept exactly or rejected; never rounded, never a crash |
| Two runs start at once | The second one exits with code 3 |
| The definition now points to another table | Refuses to continue from the old checkpoint |
| A file is younger than `min_age` (2 seconds), or replaced during the run | Leaves it for the next run |
| A Parquet file has none of the columns | Stops, instead of taking it for an empty file |
| A key appears twice in the YAML | An error with the line number |

## What was measured

23 December 2026, i5-1135G7 with 8 GB, Windows 11, Python 3.12. The laptop was busy and short of memory, so wall
time is pessimistic; processor time and memory are the useful numbers.

| Measure | Value |
|---|---|
| Database to Parquet, 250,000 rows | 11.0 s, 9.5 s of processor time |
| Database to Parquet, 1,000,000 rows | 94.1 s, 42.4 s of processor time |
| Peak memory, 250,000 and 1,000,000 rows | 163 MB and 163 MB |
| Coverage | 98% overall; runner 98%, connectors 97%, destination 98%, checkpoints 97% |
| YAML for the [demo REST source](examples/partner_orders.yml) | 24 lines |

Memory does not grow with the number of rows. 10 million rows were not measured. Measure on your machine with
`uv run --with psutil python -m benchmarks.database_to_parquet 1000000`.

## Tests

```bash
uv run pytest --ignore tests/integration         # no Docker, no network
uv run pytest tests/integration                  # Postgres and an S3-compatible store in Docker
```

| Kind | What it proves |
|---|---|
| Property | Hypothesis picks the data, the batch size and the crash points. The output is the input, once |
| Every step | One crash before and after each step of a run, on a real disk |
| Killed process | The operating system kills the command line three times |
| Contract | The same suite for every connector, also for yours |
| Recorded HTTP | Real GitHub responses without a network |
| Integration | Postgres and S3, with crashes, moving rows and lost connections |

They run on Python 3.12, 3.13 and 3.14. CI fails if the runner, the connectors or the storage code drop below 90%
coverage.

## Add a connector

Any package can add a source type without changing this one. [docs/write-a-connector.md](docs/write-a-connector.md)
shows how, and [examples/custom_connector](examples/custom_connector) is a complete one.

## Release

Push a tag `v0.1.0`. The workflow checks the version, tests, builds, and publishes to TestPyPI with
[trusted publishing](https://docs.pypi.org/trusted-publishers/), so no token is stored. Before the first release,
register the workflow `release.yml` and the environment `testpypi` as a trusted publisher on TestPyPI.

## What I would change next

- Fetch pages ahead in the background. The order of writes and checkpoints would stay as it is.
- Validate Arrow columns instead of Python rows. Checking rows one by one takes about half of the processor time.
- A checkpoint store in Postgres, so that several machines can share the work.

MIT license.
