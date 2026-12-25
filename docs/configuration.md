# Configuration

An unknown setting is an error. Durations are ISO 8601 (`PT10M`) or a number of seconds.

## Pipeline

| Setting | Default | Meaning |
|---|---|---|
| `name` | required | Lower case letters, digits and `_`. The checkpoint is stored under this name |
| `schedule` | none | A cron line for your scheduler. The library does not run a clock |
| `source` | required | See below |
| `cursor.field` | required | A timestamp or integer column. Leave it out for `object_storage` |
| `cursor.initial` | required | Where the first run starts, inclusive. Timestamps need a time zone |
| `cursor.overlap` | `0` | How far to read back for late records. Needs a timestamp cursor |
| `key` | none | Columns that identify a record. Never null. The warehouse merges on them |
| `columns` | required | `name: type`, or `name: {type: …, required: true, path: a.b}` for nested values |
| `rejects.max_fraction` | `0.5` | Stop if a larger part of a batch is invalid |
| `rejects.min_records` | `20` | Smaller batches never trigger that stop |
| `destination.type` | required | `object_storage` |
| `destination.url` | required | A folder or an [fsspec](https://filesystem-spec.readthedocs.io) URL such as `s3://bucket/path` |

Types: `string`, `integer` (64 bit), `decimal` (38 digits, 9 after the point), `decimal(p,s)`, `boolean`, `timestamp`
(UTC, microseconds).

## `rest`

| Setting | Default | Meaning |
|---|---|---|
| `base_url`, `path` | required, empty | The token is sent only to the host of `base_url` |
| `params` | none | Sent with every request. For a secret write `{env: NAME}` |
| `token` | none | `{env: NAME}` |
| `token_header`, `token_scheme` | `Authorization`, `Bearer` | For example `X-Api-Key` and `null` |
| `records_path` | `data` | Where the list is. Empty if the response is the list |
| `pagination` | `cursor` | `cursor`, `next_url`, `link_header` or `none` |
| `next_cursor_path` | `next_cursor` | For `cursor` and `next_url` |
| `page_param` | `cursor` | Query parameter for the page cursor |
| `pages_per_batch` | `1` | Join small pages into one file |
| `since_param`, `until_param` | `updated_since`, none | Query parameters for the window. `null` if the API cannot filter |
| `rate_limit` | 5 per second | `requests`, `per_seconds`, `burst` |
| `retry` | 5 attempts | `attempts`, `base_seconds`, `cap_seconds`, `max_retry_after_seconds` |
| `timeout_seconds` | `30` | Per request |

Whatever the API returns, records outside the window are dropped, so a filter that includes its boundary does no harm.

## `database`

| Setting | Default | Meaning |
|---|---|---|
| `dsn` | required | `{env: NAME}`, holding a [SQLAlchemy URL](https://docs.sqlalchemy.org/en/21/core/engines.html) |
| `table` | required | `table` or `schema.table`. Views work if `key` is set |
| `batch_size` | `10000` | Rows per page and per file |

`key` defaults to the primary key. Add an index on the cursor followed by the key. For Postgres install
`ingestlane[postgres]`; other databases need their own driver.

## `object_storage`

| Setting | Default | Meaning |
|---|---|---|
| `url` | required | A file, a folder (recursive) or a pattern such as `s3://bucket/orders/*.csv` |
| `format` | required | `parquet`, `csv` or `jsonl`. Text may be compressed (`.gz`) |
| `batch_size` | `10000` | Rows per file written. A batch never spans two source files |
| `min_age` | 2 seconds | Leave newer files for the next run |

Names that start with `_` or `.` are ignored. CSV needs a header, and an empty field means null.

## Environment

| Variable | Meaning |
|---|---|
| `INGESTLANE_STATE_DIR` | Folder for checkpoints. The default is `.ingestlane` **in the current folder**, so set it when a scheduler runs the pipeline |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL`, … | Read by `ingestlane[s3]`. The endpoint selects an S3-compatible store |
