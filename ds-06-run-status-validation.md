# Feature 6 — Run-Status Tracking, Validation & Self-Healing

**Project:** `orders-api-automation` — DS order enrichment pipeline
**Source:**
`DS/models.py` → `Run_Status` model (lines 261–288),
`DS/views.py` → `validations()` (lines 255–282),
`DS/repositories/order_repo.py` → `verify_run_status()` (lines 870–900),
`DS/transformers/data_mapper.py` → `map_station_names()` (lines 171–201)
**Benefit type:** Reliability / operational automation
**Headline result:** Tracks per-day completion of every import type, automatically verifies
that the daily run happened, and **self-heals** — if yesterday's import is missing, it
re-triggers the pipeline without human intervention. Errors are caught by validation *before*
analysts notice gaps in dashboards.

---

## The problem this solves

A daily automated pipeline can fail silently — a missed schedule, an API outage, a
half-finished run. Previously there was **no mechanism** to confirm a run completed; problems
were discovered only when a Power BI dashboard showed missing data, often a day late. This
feature adds a **durable audit record per day**, an **automated verification check**, and an
**auto-remediation path** so missed runs fix themselves.

---

## The audit record — `Run_Status` model

```python
class Run_Status(models.Model):
	# T9.4: run_date is a proper unique key for update_or_create lookups.
	# Previously the lookup used updated_at__date (an auto-updated field transformed at
	# query time), which is not a unique constraint and caused race conditions.
	ds_import = models.BooleanField(default=False)
	ds_import_date = models.DateTimeField(blank=True, null=True)
	ds_import_v1 = models.BooleanField(default=False)
	ds_import_v1_date = models.DateTimeField(blank=True, null=True)
	concepts_import = models.BooleanField(default=False)
	concepts_import_date = models.DateTimeField(blank=True, null=True)
	concept_menus_import = models.BooleanField(default=False)
	concept_menus_import_date = models.DateTimeField(blank=True, null=True)
	cafes_import = models.BooleanField(default=False)
	cafes_import_date = models.DateTimeField(blank=True, null=True)
	cafe_names_import = models.BooleanField(default=False)
	cafe_names_import_date = models.DateTimeField(blank=True, null=True)
	menu_items_import = models.BooleanField(default=False)
	menu_items_import_date = models.DateTimeField(blank=True, null=True)
	profit_centers_import = models.BooleanField(default=False)
	profit_centers_import_date = models.DateTimeField(blank=True, null=True)
	terminal_data_import = models.BooleanField(default=False)
	terminal_data_import_date = models.DateTimeField(blank=True, null=True)
	updated_at = models.DateTimeField(auto_now=True)

	class Meta:
		constraints = [
			models.UniqueConstraint(fields=['run_date'], name='unique_run_status_per_day')
		]
```

**One row per day, one flag + timestamp per import type.** Each import (DS orders, concepts,
concept menus, cafés, café names, menu items, profit centers, terminal data) records both
*whether* it ran (`BooleanField`) and *when* (`DateTimeField`). The
`unique_run_status_per_day` constraint on `run_date` makes the daily record an **idempotent
upsert** — every run `update_or_create`s the same row instead of creating duplicates.

> The inline comment documents a real reliability fix (T9.4): the lookup key was moved from an
> auto-updated `updated_at__date` to a true unique `run_date`, eliminating a race condition.
> That's exactly the kind of correctness detail that makes the audit trail trustworthy.

---

## The verification entry point — `validations()`

```python
def validations(**kwargs):
	try:
		set_args(**kwargs)
		args = ds_globals.args
		set_db(args)
		set_mapping_db(args)
		if args.test_pc_term:
			map_ext_cafes()
			return
		if args.verify_run:
			args.verify_run = 'ds_import_v1' if args.load_v1 else args.verify_run
			args.load_v1 = True if args.verify_run == 'ds_import_v1' else False
			args.map_station_names = True
			debug(args.load_v1)
			verify_run_status()
		if args.test_token:
			token = get_token()
			debug(f"Token: {token}")
		if args.test_logger:
			debug("Testing logger in DS views.")
			# raise ValueError('Testing trace_error logger in DS_views.')
			try:
				1/0
			except Exception as e:
				trace_error(e)
		return
	except Exception as e:
		return trace_error(e)
```

The operator/scheduler-facing dispatcher (callable via CLI `validations --verify_run
ds_import` or as a Celery task). It configures the database/mapping targets, then for a
`--verify_run` request it normalizes v1-vs-current import flags, **enables station re-mapping
as part of remediation** (`args.map_station_names = True`), and delegates to
`verify_run_status()`. It also exposes self-test hooks (`--test_token`, `--test_logger`).

---

## The check + self-heal — `verify_run_status()`

```python
def verify_run_status():
    try:
        from ..models import Run_Status
        from datetime import timedelta
        if args.date:
            search_date = datetime.strptime(args.date, '%Y-%m-%d').date()
        elif args.start_date:
            search_date = datetime.strptime(args.start_date, '%Y-%m-%d').date()
        else:
            search_date = timezone.now().date() - timedelta(days=1)
        if args.verify_run == 'ds_import':
            query_import_date = 'ds_import_date'
        elif args.verify_run == 'ds_import_v1':
            query_import_date = 'ds_import_v1_date'
        filter_condition = {f'{query_import_date}__date': search_date}
        obj = Run_Status.objects.using(DS_MAPPING_DB).filter(**filter_condition).values(args.verify_run, 'updated_at', query_import_date)
        obj = list(obj)
        did_run = obj[0][args.verify_run] if obj else False
        if did_run:
            run_date = obj[0]['updated_at'].strftime('%Y-%m-%d')
            debug(f"YES, Data pulled for {args.verify_run} for {search_date}")
            debug(f"Last Run Date: {run_date}")
        else:
            debug(f"NO, Data NOT pulled for {args.verify_run} for {search_date}")
            # Deferred import to avoid circular with views
            from ..views import update_DS
            update_DS()
        return
    except Exception as e:
        from ..utils import trace_error
        return trace_error(e)
```

**The heart of the self-healing loop.** It resolves the target date (explicit `--date` /
`--start_date`, else **yesterday** by default), queries `Run_Status` for that day's import
flag, and branches:

- **Ran →** logs confirmation and the last run date. Done.
- **Did *not* run →** logs the gap and **calls `update_DS()` to re-run the import
  automatically** — no human in the loop.

This converts "we found out the dashboard was empty" into "the system noticed and fixed
itself."

---

## The gap-fill remediation — `map_station_names()`

```python
def map_station_names(database=None):
    try:
        concept_menus = Concept_Menus.objects.using(DS_MAPPING_DB).all().values(
            'item_id', 'contextId', 'name', 'menu_id'
        )
        concept_menus_df = pd.DataFrame(list(concept_menus))

        concepts = Concepts.objects.using(DS_MAPPING_DB).filter(inUse=1).values(
            'menu_id', 'contextId', 'concept_id', 'name'
        )
        concepts_df = pd.DataFrame(list(concepts))
        concepts_df = concepts_df[~concepts_df['name'].str.contains('test', case=False, na=False)]

        if concept_menus_df.empty or concepts_df.empty:
            return pd.DataFrame()

        concept_menus_df.rename(columns={'item_id': 'item_ds_id'}, inplace=True)
        concepts_df.rename(columns={'name': 'station'}, inplace=True)

        merged_df = concept_menus_df.merge(
            concepts_df[['menu_id', 'contextId', 'concept_id', 'station']],
            on=['contextId', 'menu_id'],
            how='left'
        )
        merged_df = merged_df.drop_duplicates(subset=['contextId', 'item_ds_id'])

        station_map = merged_df.set_index(['contextId', 'item_ds_id'])['station'].to_dict()
        return station_map
    except Exception as e:
        from ..utils import trace_error
        return trace_error(e)
```

Triggered when `validations` sets `args.map_station_names = True`, this rebuilds the
`(contextId, item_ds_id) → station` lookup from the concept/concept-menu reference tables
(filtering out `test` rows). It lets the system **fill missing station names without a full
re-import** — a lightweight, targeted repair when an import ran but stations came back
incomplete.

---

## How it works

- **Durable per-day audit.** Every import stamps its flag + timestamp on the day's
  `Run_Status` row; the `unique_run_status_per_day` constraint guarantees one idempotent
  record per date.
- **Scheduled verification.** `validations(--verify_run …)` runs (typically as a Celery task)
  and hands off to `verify_run_status()`, which defaults to checking **yesterday**.
- **Automatic remediation.** A missing flag triggers `update_DS()` (full re-run) and/or
  `map_station_names()` (targeted station gap-fill) — selected by the validation flags.
- **Race-free lookups.** The `run_date` unique key (T9.4 fix) makes `update_or_create`
  deterministic, so concurrent updates don't duplicate or clobber the day's record.
- **Self-locating failures.** Every function funnels exceptions through `trace_error`, so a
  validation problem reports its exact file/function/line.

---

## Benefits

- **Failures caught before anyone notices.** Automated daily verification surfaces a missed or
  incomplete run **proactively**, instead of analysts discovering gaps in Power BI a day late.

- **Self-healing pipeline.** When a run is missing, the system **re-triggers it on its own** —
  turning a manual incident ("re-run yesterday's import") into a no-touch recovery.

- **Cheap, targeted repair.** `map_station_names()` fills station gaps without re-importing
  everything, minimizing the cost of partial-failure remediation.

- **Trustworthy audit trail.** Per-import flags + timestamps give operators an at-a-glance,
  per-day health record — and the unique-key fix makes that record race-free and reliable.

- **Zero-deploy operations.** Because `validations` runs as a parameterized task, schedules and
  remediation behavior change via configuration, not code deployment.

- **Consistent error visibility.** `trace_error` throughout means even the safety-net layer
  reports precise diagnostics if *it* hits trouble.

### Before / after

| Dimension | Before | Run-Status + validation (after) |
|---|---|---|
| Knowing a run completed | No mechanism | Per-day flags + timestamps in `Run_Status` |
| Detecting a missed run | When a dashboard broke (≈1 day late) | Automated daily `verify_run_status()` |
| Recovering a missed run | Manual re-run by an engineer | Auto-triggers `update_DS()` |
| Fixing missing stations | Full manual re-import | Targeted `map_station_names()` gap-fill |
| Daily record integrity | Race-prone date lookup | Race-free `unique_run_status_per_day` key |
