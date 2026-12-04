# Query performance

## Candles over 30 days

`GET /symbols/{exchange}/{symbol}/bars?tf=4h` builds higher timeframes from
`bars_1m` on the fly. For 30 days that is 43 200 minute rows of one symbol.

### Setup

- `tools/seed_perf.py`: 50 symbols on 2 exchanges, 30 days, 4.32 million synthetic
  bars in daily partitions, written minute by minute across all series.
- PostgreSQL 18.7 in Docker Desktop on Windows, default settings
  (`shared_buffers` 128MB, `work_mem` 4MB).
- Times are the median of 10 runs of `EXPLAIN ANALYZE` after a warm-up run. The
  table does not fit into `shared_buffers`, so part of the reads come from the OS
  cache; a cold disk would be slower.

Reproduce:

```
uv run python tools/seed_perf.py
uv run python tools/explain_bars.py --tf 4h --days 30
```

The seeder applies all migrations. To get the "before" numbers, downgrade the
`_perf` database to revision `0001` and run `VACUUM ANALYZE bars_1m`.

### Before

Median 668-700 ms. Excerpt of one partition out of 31:

```
GroupAggregate  (actual time=532.017..554.655 rows=181 loops=1)
  Buffers: shared read=43652, temp read=734 written=735
  ->  Sort  (actual time=531.906..534.364 rows=43200 loops=1)
        Sort Method: external merge  Disk: 5872kB
        ->  Append  (actual time=0.369..497.101 rows=43200 loops=1)
              ->  Bitmap Heap Scan on bars_1m_20261104  (actual time=0.369..16.366 rows=1108 loops=1)
                    Heap Blocks: exact=1108
                    Buffers: shared read=1120
                    ->  Bitmap Index Scan on bars_1m_20261104_pkey  (rows=1108)
                          Buffers: shared read=12
Execution Time: 556.617 ms
```

Partition pruning and the primary key already find the right rows. The time goes
into fetching them: 100 series are written every minute, so one heap page never
holds two minutes of the same symbol, and every row costs a page read.

### What was tried

| Variant | 4h over 30 days, median |
|---|---|
| as is | 701 ms |
| `work_mem` 32MB, to keep the sort in memory | 686 ms |
| rewrite: `generate_series` of intervals with a `LATERAL` aggregate | 246 ms |
| covering index, same query | 59 ms |
| covering index and the rewrite | 40 ms |

The sort spilling to disk looked suspicious but is not what hurts. The rewrite
replaces bitmap heap scans with plain index scans and drops the global sort, yet
reads the same number of pages.

### After

Migration `0002` puts the aggregated columns into the primary key
(`INCLUDE (...)`) instead of adding a second index next to it.

```
GroupAggregate  (actual time=30.373..53.802 rows=181 loops=1)
  Buffers: shared hit=1050, temp read=734 written=735
  ->  Sort  (actual time=30.259..32.851 rows=43200 loops=1)
        Sort Method: external merge  Disk: 5872kB
        ->  Append  (actual time=0.023..8.823 rows=43200 loops=1)
              ->  Index Only Scan Backward using bars_1m_20261104_pkey  (rows=1108 loops=1)
                    Heap Fetches: 0
                    Buffers: shared hit=27
Execution Time: 55.710 ms
```

| Request | Before | After |
|---|---|---|
| `tf=4h`, 30 days | 668 ms | 56 ms |
| `tf=1h`, 30 days | 665 ms | 59 ms |
| `tf=1m`, 3 days | 13 ms | 11 ms |

Pages touched for 30 days dropped from 43 652 to 1 050.

### The price

- The database grew from 1.3 GB to 1.7 GB; the key went from 352 MB to 756 MB.
- Updating a bar can no longer be a HOT update. Bars are written once and only
  rewritten for late events, so this costs little.
- An index only scan skips the heap only for pages the visibility map knows
  about. The newest rows are read from the heap until autovacuum gets to them.

### Not done

The rewrite would save another 19 ms at the cost of a harder query, so the simple
one stays. A rollup table is not justified at this size.

## Screener

`symbol_state` holds one row per exchange and symbol, so it is scanned and sorted
without an index.
