# Operations

`ingestlane run` reads what is new and exits. Your scheduler starts it, and alerts you when it fails.

## Container

```bash
docker build -t ingestlane .
docker run --rm \
  -e PARTNER_API_TOKEN \
  -v ingestlane-state:/var/lib/ingestlane \
  -v "$PWD/pipelines:/pipelines:ro" \
  ingestlane run /pipelines/partner_orders.yml
```

The image includes the Postgres and S3 extras and runs as user 10001. Other database drivers and connectors need an
image of your own. To write to a local folder instead of object storage, mount one that user 10001 may write to and
use its path in `destination.url`.

## Scheduling

```cron
*/15 * * * * INGESTLANE_STATE_DIR=/var/lib/ingestlane /opt/ingest/.venv/bin/ingestlane run /etc/ingest/orders.yml
```

A run that starts while the last one is still working exits with code 3 and does nothing. In Kubernetes use a
`CronJob` with `concurrencyPolicy: Forbid`, a persistent volume for the checkpoints, and `activeDeadlineSeconds` as
the limit for a run that hangs. Stopping a run at any moment is safe.

## Checkpoints

- They are in `state.db` inside `--state-dir` or `INGESTLANE_STATE_DIR`. Always set one of them: the default depends
  on the current folder.
- Use a local disk or a block volume. SQLite locks are not reliable on network drives, and the lock does not work
  across machines. Run each pipeline on one machine.
- Back up the folder while no run is active. A restored older copy reads the data since then again, so merge by `key`.
  Restore only a recent one: a window that was unfinished in the copy is read again from a source that may have changed.
- Without a checkpoint the pipeline starts at `cursor.initial` and writes everything a second time.

## Monitoring

Logs go to stderr, as JSON when it is not a terminal (`--log-json` forces it). The summary of a successful run is one
line of JSON on stdout. An error is also printed as a plain `error:` line, so let your log collector accept lines that
are not JSON.

| Event | Meaning |
|---|---|
| `run_complete` | With `rows`, `rejected`, `deferred`, `watermark` and `seconds` |
| `run_failed` | With `pipeline`, `error` and, for an expected failure, `message` |
| `retrying` | The API asked to wait or did not answer |
| `fields_not_in_definition`, `columns_never_received` | The source may have changed its schema |
| `token_withheld_from_other_host` | A next page is on another host and was read without the token |

A definition that cannot be loaded fails before there is a `run_failed` event; only the exit code reports it. So alert
on:

- an exit code other than 0 (3 only if it repeats);
- no `run_complete` for longer than a few schedule intervals, which also catches a scheduler that stopped;
- `rejected` above what is normal for the source;
- a `watermark` that no longer moves although the source has new data.

## Timeouts

`rest` has `timeout_seconds` (for each wait for data) and limits for retries. For a database put the limits into the
URL, because they differ between drivers. For Postgres:

```text
postgresql+psycopg://user:password@host/db?connect_timeout=10&options=-c%20statement_timeout%3D600000
```

Also give the whole run a deadline in your scheduler.

## When a run fails

The checkpoint never runs ahead of the data, so for most failures the answer is to fix the cause and run again.

| Message | What to do |
|---|---|
| Source or destination not reachable | Nothing, unless it repeats. The next run continues |
| `… records in … are invalid` | Read `_rejects/`. Fix the source or the definition, or change `rejects` |
| `made for a different source, cursor or key` | Use a new `name`, or follow the message to reset and go on from the watermark |
| `the saved checkpoint is damaged` | Restore `state.db`, or `state NAME --reset --yes` and accept that data is written again |
| `is already running` | Wait. The lock goes away when its process ends; never delete lock files while one runs |
| A traceback | A bug. Please open an issue, without secrets or records |

`ingestlane state NAME` shows the watermark and any unfinished window.

## Destination

- Nothing deletes old files. Set a retention rule that fits your warehouse loads.
- The account needs to list, read, write and delete below the destination: a replay removes unfinished files.
- `_rejects/` holds real records. Give it the same access rules and retention as the data.

## Upgrading

Pin a version range such as `ingestlane>=0.1,<0.2`: before 1.0 a minor version may change the API. Read the
[changelog](../CHANGELOG.md), back up the state folder, and run `ingestlane validate` on every definition. A newer
checkpoint format is refused by an older version, so a rollback needs that backup.
