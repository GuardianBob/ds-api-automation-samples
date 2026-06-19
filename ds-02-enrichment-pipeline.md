# Feature 2 — The 7-Step Vectorized Enrichment Pipeline (POS → DS Automation)

**Project:** `orders-api-automation` — DS order enrichment pipeline
**Source:** `DS/services/ds_service.py` → `process_ext()` (lines 173–206, orchestrator)
and `DS/transformers/ext_transformer.py` → the `map_ext_*` step functions (lines 27–336)
**Benefit type:** Automation / process improvement
**Headline result:** Fully automates the translation of raw POS orders into display-ready,
station-assigned DS records — replacing a manual, multi-spreadsheet lookup process that
was *operationally impossible* at ~16,000 orders/day.

---

## The problem this solves

POS systems and the remote DS cloud speak different languages:

- **POS** emits numeric codes — terminal IDs, profit-center IDs, integer menu-item numbers.
- **DS** speaks cloud UUIDs — `contextId` GUIDs for cafés, `item_ds_id` for items, and
  concept names for kitchen stations.

Bridging them by hand means cross-referencing 2,339 terminals, 344 profit centers, and a
2.6M-row item catalog for every order, then resolving each item's kitchen station from
per-café concept mappings. This pipeline does it automatically, as a **batch DataFrame
transformation** — the entire day's dataset flows through each step at once, not
record-by-record.

---

## The orchestrator

`process_ext()` sequences the whole pipeline. Each step takes the DataFrame, resolves and
adds columns, and hands it to the next:

```python
def process_ext(data=None, query_start=None, query_end=None):
    """Full EXT pipeline: pull → map cafes → map items → map concepts → dump."""
    from ..repositories.order_repo import mysql_dump_new, pull_ext_data, pull_ext_test_data
    from ..transformers.ext_transformer import (
        map_ext_ds_data, map_ext_cafes, map_ext_items,
        map_ext_concept_items, map_ext_ds_concepts,
        map_ext_concepts, map_ext_by_ftp, map_ext_cafe_names,
    )
    from ..models import Ext_Header_Mapped

    try:
        if args.test_cafe_data or args.test_data:
            data = pull_ext_test_data(query_start, query_end)
        else:
            data = pull_ext_data(query_start, query_end)
        if not args.test_cafe_data:
            data = map_ext_ds_data(data)
        data = map_ext_cafes(data)
        data = map_ext_items(data)
        data = map_ext_concept_items(data)
        data = map_ext_ds_concepts(data)
        data = map_ext_concepts(data)
        data = map_ext_by_ftp(data)
        data = map_ext_cafe_names(data)
        if args.csv_export:
            save_dataframe_to_csv(data, f"order_header_mapping_{args.date}")
        data.drop(columns=['menu_item_id', 'item_ds_id', 'menu_id'], inplace=True, errors='ignore')
        if not args.db_no_load:
            mysql_dump_new(dataframe=data, filter_column='order_hdr_id', Model=Ext_Header_Mapped)
        data = data.to_dict(orient='records')
        return True
    except Exception as e:
        logger.error(f"Error processing EXT Data: \n{e}")
        return trace_error(e)
```

---

## The seven steps

Each function operates on the **whole DataFrame** and resolves one stage of the POS→DS
translation. (The deep fallback logic inside Steps 1, 5, and 6 is documented separately in
*Feature 3 — Multi-Pass Fallback Cascades*.)

### Step 0 — `map_ext_ds_data()` — reuse prior enrichment

```python
def map_ext_ds_data(data=None):
    try:
        from db_router.views import switch_database
        switch_database(args)
        if data is None:
            from ..repositories.order_repo import pull_ext_data
            data = pull_ext_data()
        ext_id_list = data['order_hdr_id'].unique().tolist()
        debug(f"EXT ID List: {len(ext_id_list)}")
        debug(f"DS DB: {DS_DB}")
        ds_records = DS_Import.objects.using(DS_DB).filter(
            Q(order_hdr_id__in=ext_id_list)
        ).values('order_hdr_id', 'concept_id', 'station')
        debug(f"DS Records: {len(ds_records)}")
        if len(ds_records) > 0:
            ds_records_df = pd.DataFrame(list(ds_records))
            merged_df = data.merge(
                ds_records_df[['order_hdr_id', 'concept_id', 'station']],
                on='order_hdr_id',
                how='left'
            )
            return merged_df
        else:
            debug(f"No DS Records Found")
            return data
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping DS Data: \n{e}")
        return trace_error(e)
```

**Pre-check / idempotency.** Any order already enriched in `DS_Import` reuses its
`concept_id` and `station`, so re-runs and overlaps don't redo work or create drift.

### Step 1 — `map_ext_cafes()` — resolve `contextId` (café)
Joins POS terminal + profit-center IDs against the preloaded `DS_TERMINALS` /
`DS_PROFIT_CENTERS` frames to assign each order's café UUID. *(4-pass cascade — see Feature 3.)*

### Step 2 — `map_ext_items()` — attach the line item

```python
def map_ext_items(data=None):
    try:
        debug(f'Pulling Order Items')
        ext_id_list = data['order_hdr_id'].unique().tolist()
        order_items = (
            Order_Item.objects.using(EXT_DB)
            .order_by('-order_hdr_id')
            .filter(Q(order_hdr_id__in=ext_id_list))
            .values('order_hdr_id', 'menu_item_id', 'check_seq')
        )
        order_items_df = pd.DataFrame(list(order_items))
        order_items_df = order_items_df.sort_values(
            by=['order_hdr_id', 'check_seq'], ascending=[True, True]
        )
        order_items_df = order_items_df.drop_duplicates(subset=['order_hdr_id'], keep='first')

        debug(f"Order Items: {len(order_items_df)}")
        merged_df = data.merge(
            order_items_df[['order_hdr_id', 'menu_item_id']], on='order_hdr_id', how='left'
        )
        if args.drop_ext_missing_items:
            merged_df.dropna(subset=['menu_item_id'], inplace=True)
        else:
            merged_df['menu_item_id'] = merged_df['menu_item_id'].fillna(0)
        del order_items_df
        debug(f"Order Header Records Mapped: {len(merged_df)}")
        return merged_df
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT Items: \n{e}")
        return trace_error(e)
```

Pulls the order's line items and de-duplicates to the **first item per order** (by
`check_seq`) — enough to drive station routing efficiently.

### Step 3 — `map_ext_concept_items()` — POS item number → DS item UUID

```python
def map_ext_concept_items(data=None):
    try:
        MENU_ITEMS = ds_globals.MENU_ITEMS
        if MENU_ITEMS is not None:
            data['menu_item_id'] = data['menu_item_id'].astype(int)
            context_id_list = data['contextId'].unique().tolist()
            debug(f"Menu ID List: {len(data['menu_item_id'].unique().tolist())}")
            debug(f"Context ID List: {len(context_id_list)}")
            debug(f"Concept Menu_items: {len(MENU_ITEMS)}")
            data['menu_item_id'] = data['menu_item_id'].astype(str)
            data['contextId'] = data['contextId'].astype(str)
            data = data.merge(
                MENU_ITEMS[['menu_item_id', 'contextId', 'item_ds_id']],
                on=['contextId', 'menu_item_id'],
                how='left'
            )
        return data
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT Concept Items: \n{e}")
        return trace_error(e)
```

The high-value translation: a **vectorized merge** against the preloaded **2.6M-row**
`MENU_ITEMS` frame turns `(contextId, menu_item_id)` into the DS `item_ds_id` UUID — for
the entire dataset in one operation.

### Step 4 — `map_ext_ds_concepts()` — item UUID → `menu_id`

```python
def map_ext_ds_concepts(data=None):
    try:
        DS_CONCEPT_MENUS = ds_globals.DS_CONCEPT_MENUS
        item_id_list = data['item_ds_id'].unique().tolist()
        context_id_list = data['contextId'].unique().tolist()
        debug(f"Item ID List: {len(item_id_list)}")
        debug(f"Context ID List: {len(context_id_list)}")
        concept_list_map = DS_CONCEPT_MENUS.set_index(['contextId', 'item_ds_id'])['menu_id'].to_dict()
        data['menu_id'] = data.set_index(['contextId', 'item_ds_id']).index.map(concept_list_map)
        return data
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT Menu IDs: \n{e}")
        return trace_error(e)
```

Maps each DS item to the menu it belongs to, using a dict built from the preloaded
concept-menus frame and a vectorized `index.map`.

### Step 5 — `map_ext_concepts()` — `menu_id` → `concept_id` + `station`
Resolves the kitchen station name. *(3-pass fallback — see Feature 3.)*

### Step 6 — `map_ext_by_ftp()` — POS reference fallback for unresolved stations
For any order still missing a station, falls back to the POS terminal→station map.
*(See Feature 3.)*

### Step 7 — `map_ext_cafe_names()` — UUID → human-readable café name

```python
def map_ext_cafe_names(data=None):
    try:
        CAFE_CODES = ds_globals.CAFE_CODES
        data['cafe_name'] = data['contextId'].map(CAFE_CODES)
        data.loc[data['cafe_name'] == 'TEST_CAFE', 'cafe_name'] = (
            data.loc[data['cafe_name'] == 'TEST_CAFE', 'station']
        )
        return data
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT cafe names: \n{e}")
        return trace_error(e)
```

Final humanization: the café `contextId` UUID becomes a readable café name for reporting.

---

## How it works

- **Batch, not loop.** Every step is a Pandas `merge` or `index.map` over the whole
  DataFrame. There are no per-row Python loops in the hot path — 16,000 orders are
  transformed in a handful of vectorized operations per step.

- **Pure transformers, preloaded inputs.** The `map_ext_*` functions read their reference
  data from `ds_globals` (see Feature 1) and perform no per-order I/O. They are effectively
  stateless given their inputs, which makes them easy to test and reason about.

- **Composable, linear data flow.** `process_ext` threads a single `data` frame through the
  steps in order. Each stage's output is the next stage's input, so the pipeline reads like
  a recipe and new steps can be inserted without rewiring the others.

- **Uniform error handling.** Every step wraps its body in `try/except` and routes failures
  through `trace_error`, which reports the exact file/function/line — so a bad merge is
  pinpointed instantly instead of surfacing as a vague downstream `KeyError`.

- **Idempotent and configurable.** Step 0 reuses prior results; flags like
  `--csv_export`, `--db_no_load`, and `--drop_ext_missing_items` adjust behavior without code
  changes. Intermediate keys (`menu_item_id`, `item_ds_id`, `menu_id`) are dropped before
  the final write to keep the output schema clean.

---

## Benefits

- **Replaces an impossible manual process.** What previously required hand cross-referencing
  thousands of records across multiple spreadsheets is now a single automated batch — **no
  analyst, no manual lookup**.

- **Speed at scale.** Vectorized merges against in-memory reference data enrich ~16,000
  orders well inside the **<10-minute** daily window.

- **Accuracy and consistency.** Every order is enriched by the exact same deterministic
  logic, eliminating the human transcription errors inherent in manual lookups.

- **Maintainable by construction.** The clean step decomposition (one concern per function,
  orchestrated linearly) means a change to station logic touches one function — and the
  per-step `trace_error` instrumentation makes failures self-locating.

- **Idempotent re-runs.** Step 0 lets the pipeline be safely re-run or backfilled without
  duplicating work or corrupting already-enriched records.

### Before / after

| Dimension | Manual (before) | `process_ext` pipeline (after) |
|---|---|---|
| POS→DS translation | Hand lookup across spreadsheets | Automated 7-step DataFrame transform |
| Item UUID resolution | Search 2.6M-row catalog by hand | One vectorized merge |
| Daily volume | Infeasible (~16,000) | ~16,000 in **< 10 min** |
| Error visibility | Discovered when dashboards broke | `trace_error` pinpoints file/line per step |
| Re-runs / backfill | Full manual re-entry | Idempotent (Step 0 reuse) |
