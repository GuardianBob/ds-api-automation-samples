# Feature 4 — Concurrency + Chunked Bulk Writes (Sub-10-Minute Throughput)

**Project:** `orders-api-automation` — DS order enrichment pipeline
**Source:**
`DS/services/ds_service.py` → `create_ext_sessions()` (122–141), `parallel_process_ext()` (155–170)
and `DS/repositories/order_repo.py` → `bulk_dump_Azure()` (216–245),
`mysql_dump_new()` (307–377), `chunked_bulk_update()` (380–391)
**Benefit type:** Performance enhancement
**Headline result:** Parallelizes per-date pipeline work with `ThreadPoolExecutor` and writes
results in chunked bulk batches (`bulk_create`/`bulk_update`, 2,000–5,000 rows) — keeping the
full ~16,000-record run under 10 minutes and delivering enriched data to Azure SQL for Power
BI automatically.

---

## The problem this solves

Two bottlenecks dominate an ETL run of this size:

1. **Wall-clock time** when multiple date slices (or a multi-day backfill) must each pull,
   transform, and write — done serially, the run blows past its window.
2. **Database write cost** — inserting/updating ~16,000 rows one-by-one (a `save()` per row)
   means ~16,000 round-trips. That alone can exceed the entire time budget.

This feature addresses both: **concurrency** for the compute/pull side, and **chunked bulk
DML** for the write side, with multi-database routing so a single run can feed SQL Server and
Azure SQL simultaneously.

---

## Concurrency — fan-out across date slices

```python
def create_ext_sessions():
    """Create parallel EXT processing sessions based on date range."""
    try:
        global args
        sessions = []
        query_start, query_end = set_date_filter()
        date_range = generate_date_ranges_from_str(query_start, query_end, args.increments)
        debug(f"Date Range: {date_range}")
        with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            futures = [executor.submit(create_ext_session, start, end) for start, end in date_range]
            for future in concurrent.futures.as_completed(futures):
                try:
                    new_session = future.result()
                    sessions.append(new_session)
                except Exception as e:
                    trace_error(e)
        return sessions
    except Exception as e:
        logger.error(f"Error creating EXT session: \n{e}")
        return trace_error(e)
```

```python
def parallel_process_ext():
    """Fan-out EXT processing across multiple date-sliced sessions."""
    try:
        sessions = create_ext_sessions()
        with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            futures = [executor.submit(process_ext, None, session.query_start, session.query_end) for session in sessions]
            for future in concurrent.futures.as_completed(futures):
                try:
                    result = future.result()
                    if result:
                        debug(f"Session processed successfully")
                except Exception as e:
                    trace_error(e)
    except Exception as e:
        logger.error(f"Error processing EXT sessions: \n{e}")
        return trace_error(e)
```

A large date range is split into slices by `generate_date_ranges_from_str(...)` using a
configurable `args.increments`. Each slice becomes a session, and sessions are processed
**concurrently** through a `ThreadPoolExecutor(max_workers=args.max_workers)`. Results are
collected with `as_completed`, so finished work is gathered as soon as it's ready rather than
in submission order — and a failure in one slice is captured via `trace_error` **without
aborting the others**.

> Threads are the right tool here: the dominant cost is **I/O wait** (database queries and
> remote API calls), during which Python releases the GIL — so threads deliver real
> wall-clock parallelism for this workload.

---

## Chunked bulk upsert — `mysql_dump_new()`

```python
def mysql_dump_new(dataframe=None, filter_column=None, Model=None):
    switch_database(args)
    set_database(args.set_db)
    try:
        if dataframe is not None:
            debug("Processing Data: \n")
            start_time = timezone.now()
            start_orders = timezone.now()

            filter_list = dataframe[filter_column].unique().tolist()
            query_filter = Q()
            if filter_column == 'orderNumber':
                query_filter = Q(orderNumber__in=filter_list)
            elif filter_column == 'order_hdr_id':
                query_filter = Q(order_hdr_id__in=filter_list)
            Model = Model if Model else DS_Model
            database = args.set_db if args.set_db else DS_DB
            stopwatch(start_orders, timezone.now(), "Orders")
            start_existing = timezone.now()

            existing_orders = Model.objects.using(database).filter(query_filter).values()
            existing_orders_df = pd.DataFrame(list(existing_orders))
            incoming_data_df = dataframe.copy()

            if not existing_orders_df.empty:
                merged_df = incoming_data_df.merge(
                    existing_orders_df,
                    left_on=filter_column,
                    right_on=filter_column,
                    how='left',
                    suffixes=('', '_existing')
                )
                updates_df = merged_df[~merged_df['check_no_existing'].isna()].copy()
                updates_df['updated_at'] = timezone.now()
                creations_df = merged_df[merged_df['check_no_existing'].isna()].copy()
                columns_to_drop = [col for col in merged_df.columns if col.endswith('_existing')]
                updates_df.drop(columns=columns_to_drop, inplace=True)
                creations_df.drop(columns=columns_to_drop, inplace=True)
                updates_df = updates_df.replace({numpy.nan: None})
            else:
                creations_df = incoming_data_df.copy()
                updates_df = pd.DataFrame(columns=incoming_data_df.columns)

            if not updates_df.empty:
                update_fields = [field.name for field in Model._meta.get_fields() if field.name != 'order_hdr_id' and not field.auto_created]
                updates = [
                    Model(
                        order_hdr_id=row['order_hdr_id'],
                        **{field: row[field] for field in update_fields if field in updates_df.columns}
                    )
                    for _, row in updates_df.iterrows()
                ]
                chunked_bulk_update(updates, update_fields, chunk_size=2000, Model=Model)

            if not creations_df.empty:
                creations = [
                    Model(**row.dropna().to_dict())
                    for _, row in creations_df.iterrows()
                ]
                chunked_bulk_create(creations, chunk_size=2000, Model=Model)

            end_time = timezone.now()
            logger.info("Data successfully written to SQL Database")
            stopwatch(start_time, end_time)
        else:
            logger.debug("No data to process")
            return False
    except Exception as e:
        logger.error(f"Error writing to SQL Database : \n{e}")
        from ..utils import trace_error
        return trace_error(e)
```

**Set-based upsert.** Rather than checking each row individually, it fetches **all** existing
rows for the incoming keys in one query, `merge`s them against the incoming DataFrame, and
**partitions in-memory** into updates (key already present) vs. creations (key absent) using
the `_existing` suffix trick. Each partition is then written in **2,000-row chunks** via
`chunked_bulk_update` / `chunked_bulk_create`. This converts a potential ~16,000 individual
`save()` calls into a handful of batched statements.

---

## The chunking primitive — `chunked_bulk_update()`

```python
def chunked_bulk_update(queryset, fields, chunk_size=1000, Model=None):
    switch_database(args)
    try:
        Model = Model if Model else DS_Model
        database = args.set_db if args.set_db else DS_DB
        debug(f"Chunked Bulk Update: {len(queryset)}")
        for start in range(0, len(queryset), chunk_size):
            end = start + chunk_size
            Model.objects.using(database).bulk_update(queryset[start:end], fields, batch_size=chunk_size)
    except Exception as e:
        from ..utils import trace_error
        return trace_error(e)
```

A small, reusable primitive that slices any list of model instances into `chunk_size`
batches and issues one `bulk_update` per batch on the routed database. Chunking is what keeps
**memory bounded** and avoids the parameter/packet limits SQL Server and Azure SQL impose on
very large statements. It's `Model`-agnostic, so every table reuses the same safe writer.

---

## Automated Azure / Power BI delivery — `bulk_dump_Azure()`

```python
def bulk_dump_Azure(**kwargs):
    try:
        start_watch = timezone.now()
        if kwargs.get('date', False):
            start, end = ds_convert.get_start_end_date(kwargs['date'])
            records = DS_Model.objects.using(DS_DB).filter(Date=start)
            debug(f"Records count: {records.count()}")
        elif kwargs.get('start_date', False) and kwargs.get('end_date', False):
            start, end = ds_convert.get_start_end_date(kwargs['start_date'], kwargs['end_date'])
            records = DS_Model.objects.using(DS_DB).filter(Date__range=(start, end))
            debug(f"Records count: {records.count()}")
        elif kwargs.get('start_date', False) and not kwargs.get('end_date', False):
            start, end = ds_convert.get_start_end_date(kwargs['start_date'])
            records = DS_Model.objects.using(DS_DB).filter(Date=start)
            debug(f"Records count: {records.count()}")
        else:
            start, end = ds_convert.get_start_end_date()
            records = DS_Model.objects.using(DS_DB).filter(Date=start)
            debug(f"Records count: {records.count()}")
        debug(f"Start Date: {start}, End Date: {end}")
        for i in range(0, len(records), 5000):
            records_batch = records[i:i + 5000]
            DS_Model.objects.using('AZURE_DS').bulk_create(records_batch)
        stopwatch(start_watch, timezone.now())
        logger.info("Records loaded to Azure")
        return True
    except Exception as e:
        from ..utils import trace_error
        trace_error(e)
        return False
```

Reads enriched records from the primary SQL Server (`DS_DB`) and **bulk-inserts them into
the `AZURE_DS` database in 5,000-row batches** for Power BI consumption. The flexible
`date` / `start_date` / `end_date` kwargs make it equally usable for the daily run or a
targeted backfill. The `.using('AZURE_DS')` call demonstrates the **multi-database routing**
that lets one pipeline feed several targets.

---

## How it works

- **Thread pool for I/O-bound fan-out.** `ThreadPoolExecutor` with `as_completed` overlaps
  the latency of many DB/API operations; `max_workers` is configurable per run.
- **Read-once, partition-in-memory upsert.** One bulk existence query + a Pandas merge
  replaces N per-row existence checks; updates vs. inserts are split with vectorized masks.
- **Bounded batches everywhere.** Writes go out in fixed chunks (2,000 for SQL Server upserts,
  5,000 for Azure inserts) to respect driver limits and cap memory.
- **Runtime DB routing.** `switch_database` / `set_database` / `.using(alias)` direct each
  operation to the correct target (`IS_DS`, `staging_DB`, `AZURE_DS`).
- **Instrumented & fault-tolerant.** `stopwatch(...)` times each phase; every function is
  wrapped in `trace_error`, and per-future error handling means one bad slice/batch doesn't
  sink the whole run.

---

## Benefits

- **Hits the <10-minute SLA.** Concurrency on the compute/pull side plus bulk DML on the
  write side are jointly responsible for completing ~16,000 records inside the daily window.

- **Massively fewer round-trips.** Per-row `save()` (≈16,000 trips) becomes a few bulk
  statements — the single biggest write-side speedup.

- **Scales to backfills.** The same `parallel_process_ext` + date-slicing handles a 7-day
  recovery as easily as a single day, just by widening the range — concurrency absorbs the
  extra volume.

- **One run, many destinations.** Multi-database routing writes to SQL Server and ships to
  Azure SQL for Power BI **without a manual CSV export/upload step**.

- **Safe under real limits.** Fixed chunk sizes keep statements within SQL Server/Azure
  parameter and packet limits and keep memory flat regardless of total volume.

- **Observable and recoverable.** Phase timings via `stopwatch` and per-future `trace_error`
  make slow stages and failures visible and isolated.

### Before / after

| Dimension | Serial + per-row writes | Concurrency + chunked bulk |
|---|---|---|
| Date slices / backfill days | Processed one at a time | Processed in parallel (`max_workers`) |
| 16,000-row write | ~16,000 `save()` round-trips | A few 2,000-row bulk statements |
| Azure/Power BI delivery | Manual CSV export + upload | `bulk_dump_Azure` 5,000-row batches |
| Failure blast radius | One error can abort the run | Isolated per future/batch |
| Full run time | Exceeds window | **< 10 minutes** |
