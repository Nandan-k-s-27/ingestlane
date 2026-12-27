# Design

This page explains what must hold for the output to be right, and where each rule lives in the code.

## The order of steps

A **window** is one slice of the source, for example everything changed between two moments.

1. Save the window, including its fixed upper bound, before reading anything.
2. Write a batch.
3. Save the checkpoint: the position after that batch.
4. After the last batch, write the manifest, then move the watermark and close the window.

At any moment a crash leaves the checkpoint equal to the data or one batch behind it. Never ahead. On the next run
the destination first removes whatever the checkpoint does not know about (`rollback`), and reading continues from
the saved position. The code is `Runner` in [runner.py](../src/ingestlane/runner.py).

`tests/property/test_exactly_once.py` crashes a run before and after every step, and also lets Hypothesis choose the
data, the batch size and several crash points. `tests/unit/test_cli.py` kills a real process.

## Why a batch is named by its place

The usual advice is to derive a batch id from the cursor at the *end* of the batch. That works only if a replay
reads exactly the same records. It often does not:

1. A batch holds records A, B and C. It is written, and the process dies before the checkpoint.
2. B is updated, so it leaves the window.
3. The replay reads A, C and D. The end is different, so the id is different, and A and C now exist twice.

Here the id is `<window>-<number of the batch>`. The replay replaces the file whatever is in it. B is not lost,
because its new version belongs to the next window.

## Stable boundaries

Continuing from a position is only correct if the same position always means the same place.

| Rule | What goes wrong without it |
|---|---|
| The upper bound is fixed and saved when the window opens | New records join the last pages, and a resumed run sees a different window |
| Databases are paged by (cursor, key), not by cursor alone | Records that share a timestamp across a page boundary are lost |
| Never by offset or page number | One new record shifts every later page |
| Keys go through a lossless codec into the checkpoint | A decimal becomes a float, and `key > last` compares the wrong value |

The database connector also checks what it can: it reads one row more than it needs, and stops if the key turns out
not to be unique at the boundary. The database itself compares the two keys, because `a` and `A` may be equal there.

A window also remembers what its files look like: the columns and the destination. If one of them changes while a
window is unfinished, the window starts again with the same bounds. The source must still hold its records.
If the crash came after the last file and the destination has changed since, both folders hold that window completely.

## The watermark

After a window the watermark moves to the highest cursor value **that was seen**, not to the upper bound. A record
between the two may still be on its way.

Records newer than the start of the run are left for a later run. Records that an API sends anyway are counted as
`deferred`; a database is not asked for them, so there the count is 0 and a warning is logged. Without this rule, one
row dated 2099 would move the watermark past everything that follows, and the pipeline would look healthy while
loading nothing.

## Overlap repeats records on purpose

Records can appear late with an older timestamp: a long transaction, a replica that lags, an API with a cache. No
client can see that. `cursor.overlap` reads the last part again, so those records are found, and the others in that
range arrive **twice**.

- With `overlap: PT0S`, every record is delivered exactly once, and late records are missed.
- With an overlap, every record is delivered at least once. The warehouse must merge by `key`.

`_ingestlane_loaded_at` says which copy is newer. In SQL:

```sql
SELECT * FROM landing
QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _ingestlane_loaded_at DESC) = 1
```

An overlap at least as long as your longest transaction plus the clock difference between machines is a good start.

## Reading while a run is in progress

Files of an unfinished window can be replaced after a crash. A reader that must never see that starts from
`_manifests/`: a manifest is written last and lists the files of one finished window.

## Validation

- A value is converted only if nothing is lost. `"12"` becomes the integer 12; `1.5` is rejected.
- JSON numbers are parsed as decimals, not floats. `0.1` stays `0.1`.
- A timestamp in text without a time zone is rejected, because nobody can know which moment it means.
- A database column without a time zone is read **as UTC**. If yours holds local time, convert it in a view.
- If more than half of a batch of 20 or more is invalid, the run stops and the checkpoint stays. That is usually a
  changed schema, and moving on would throw the data away politely. The same limit applies to the window up to there,
  so small batches do not hide it. If only that total is too high, the next run reads the window from its start.
  Change the limit with `rejects.max_fraction`.
- Rejected records move the watermark too. They wait in `_rejects/`, not in the source.

## Locks

Two runs of one pipeline would overwrite each other. The lock is an exclusive SQLite lock on a small file, so the
operating system releases it when the process dies. A lock row with a timeout would stay behind after `kill -9`.

This works on one machine. On network drives SQLite locks are not reliable. To run on several machines, implement
the four methods of `CheckpointStore` on top of a database you already have.

## Secrets

- The definition holds names of environment variables. A literal in a parameter called `api_key` is an error.
- Validation errors do not repeat the input, so a token pasted into the wrong field does not reach a log.
- The token and secret parameters go only to the scheme, host and port of `base_url`. A "next page" on another host is
  read without them. It is followed, because some APIs keep their pages on a storage service.
- Secret parameters are removed from a "next page" link before it is saved in the checkpoint.
- httpx2 logs the address of each request. The query is cut from the requests of this library. At DEBUG level its lower
  layer also logs the headers of each answer, so keep that level off if an API repeats secrets there.
- Redirects are not followed.
- Error messages leave out query strings, SQL parameters and record values. They do pass on the first line of what a
  database or a storage service answers, and that text is not under our control. The rejects file does contain the
  records, so protect it like the data.

## Known limits

- One process per pipeline, and one page at a time.
- A batch is held in memory, and for Parquet input one row group if that is larger. Memory does not depend on the
  number of rows.
- Deletes in the source are not seen. That needs change data capture.
- A record whose cursor value is itself invalid cannot be placed in a window. It is rejected again on every run in
  which the API returns it.
- Rows whose cursor is NULL are never read. The run warns about them.
- An integer cursor misses rows that are committed out of order.
- A date cursor without an overlap delivers the rows of a day on the next day.
- SQL Server `datetime2(7)` is more precise than Python. The connector stops instead of skipping rows.
- Files are found by modification time. A copy that keeps an old time (`cp -p`) is missed, and so is a file that
  appears later than `min_age` and `cursor.overlap` allow. A list of delivered files would solve this.
- `state --reset` reads everything again and leaves the old files in place.
