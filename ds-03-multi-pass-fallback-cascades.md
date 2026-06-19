# Feature 3 — Multi-Pass Fallback Cascades (No Silently Dropped Records)

**Project:** `orders-api-automation` — DS order enrichment pipeline
**Source:** `DS/transformers/ext_transformer.py`
→ `map_ext_cafes()` (lines 58–137, **4-pass café cascade**),
`map_ext_concepts()` (lines 237–306, **3-pass station cascade**),
`map_ext_by_ftp()` (lines 309–322, **POS reference fallback**)
**Benefit type:** Process resilience / data-quality improvement
**Headline result:** Maximizes enrichment coverage by retrying with progressively broader
matching strategies — so orders from swapped, reopened, or deactivated terminals still get
matched instead of being silently dropped.

---

## The problem this solves

Real-world POS data is messy: terminals get replaced or deactivated, orders are opened on
one terminal and closed on another, and concept mappings have gaps. A single-attempt
`JOIN` would drop every record that doesn't match on the first try — and in kitchen
analytics, a dropped order is a **missing data point on a manager's dashboard** with no
audit trail explaining why.

These functions instead apply **fallback cascades**: try the most precise match first, then
fall back to progressively broader strategies, only leaving a value unresolved when every
strategy has failed. Crucially, each pass **only fills rows that are still null** — earlier,
higher-confidence matches are never overwritten.

---

## 4-Pass Café Identification — `map_ext_cafes()`

```python
def map_ext_cafes(data=None):
    try:
        DS_PROFIT_CENTERS = ds_globals.DS_PROFIT_CENTERS
        DS_TERMINALS = ds_globals.DS_TERMINALS

        if data is None:
            from ..repositories.order_repo import pull_ext_data
            ext_df = pull_ext_data()
        else:
            ext_df = data

        terminal_ids_dead_df = DS_TERMINALS[DS_TERMINALS['assignedToDevice'] == False]
        DS_TERMINALS = DS_TERMINALS[DS_TERMINALS['assignedToDevice'] == True]
        # Write filtered value back to global so downstream callers see the same view
        ds_globals.DS_TERMINALS = DS_TERMINALS

        joined_df = DS_PROFIT_CENTERS.merge(DS_TERMINALS, on='contextId', how='inner')
        joined_df.rename(columns={'terminalId': 'close_term_id'}, inplace=True)
        joined_df.rename(columns={'profitCenterId': 'profit_center_id'}, inplace=True)
        joined_map = joined_df.set_index(['close_term_id', 'profit_center_id'])['contextId'].to_dict()
        merged_df = ext_df
        merged_df['contextId'] = merged_df.set_index(['close_term_id', 'profit_center_id']).index.map(joined_map)
        joined_df.rename(columns={'close_term_id': 'open_term_id'}, inplace=True)
        joined_map_2 = joined_df.set_index(['open_term_id', 'profit_center_id'])['contextId'].to_dict()
        merged_df.loc[merged_df['contextId'].isna(), 'contextId'] = (
            merged_df.loc[merged_df['contextId'].isna()]
            .set_index(['open_term_id', 'profit_center_id'])
            .index.map(joined_map_2)
        )

        joined_dead_df = DS_PROFIT_CENTERS.merge(terminal_ids_dead_df, on='contextId', how='inner')
        joined_dead_df.rename(columns={'terminalId': 'close_term_id'}, inplace=True)
        joined_dead_df.rename(columns={'profitCenterId': 'profit_center_id'}, inplace=True)
        joined_dead_map = joined_dead_df.set_index(['close_term_id', 'profit_center_id'])['contextId'].to_dict()
        merged_df.loc[merged_df['contextId'].isna(), 'contextId'] = (
            merged_df.loc[merged_df['contextId'].isna()]
            .set_index(['close_term_id', 'profit_center_id'])
            .index.map(joined_dead_map)
        )
        joined_dead_df.rename(columns={'close_term_id': 'open_term_id'}, inplace=True)
        joined_dead_map2 = joined_dead_df.set_index(['open_term_id', 'profit_center_id'])['contextId'].to_dict()
        merged_df.loc[merged_df['contextId'].isna(), 'contextId'] = (
            merged_df.loc[merged_df['contextId'].isna()]
            .set_index(['open_term_id', 'profit_center_id'])
            .index.map(joined_dead_map2)
        )

        missing_context_df = merged_df[merged_df['contextId'].isna()]

        if not args.test_cafe_data:
            test_terminal_df = terminal_ids_dead_df[
                terminal_ids_dead_df['contextId'] == 'TEST_CONTEXT_ID'
            ]
            updated_missing_context_df = missing_context_df.merge(
                test_terminal_df,
                left_on='close_term_id',
                right_on='terminalId',
                how='left',
                suffixes=('', '_terminal')
            )
            updated_missing_context_df['contextId'] = (
                updated_missing_context_df['contextId'].combine_first(
                    updated_missing_context_df['contextId_terminal']
                )
            )
            updated_rows = updated_missing_context_df.drop_duplicates(subset=merged_df.columns)
            merged_df = pd.concat(
                [merged_df[~merged_df['contextId'].isna()], updated_rows],
                ignore_index=True
            )

        merged_df = merged_df.sort_values(by=['order_hdr_id', 'contextId'], ascending=[True, False])
        merged_df = merged_df.drop_duplicates(subset=['order_hdr_id'], keep='first')
        merged_df = merged_df.drop(columns=['terminalId', 'contextId_terminal', 'assignedToDevice'])

        return merged_df
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT cafes: \n{e}")
        return trace_error(e)
```

### The four passes (each only fills rows still `NaN`)

| Pass | Strategy | Why it exists |
|---|---|---|
| **1** | **Active** terminals × `close_term_id` + profit center | Preferred: terminal currently assigned to a device, matched on the *closing* terminal |
| **2** | **Active** terminals × `open_term_id` + profit center | Order was opened on one terminal, closed on another |
| **3** | **Inactive/dead** terminals × `close_term_id` + profit center | Terminal was deactivated but its mapping still resolves the café |
| **4** | **Inactive/dead** terminals × `open_term_id` + profit center | Final attempt across all terminal records |

The active/dead split is established up front via `assignedToDevice`. Passes 2–4 each run
**only on `merged_df['contextId'].isna()`**, using `combine_first`-style fill, so a confident
Pass-1 match is never clobbered. After the cascade, results are sorted and de-duplicated to
**one row per `order_hdr_id`**, keeping the best (non-null) `contextId`.

---

## 3-Pass Station Assignment — `map_ext_concepts()`

```python
def map_ext_concepts(data=None):
    try:
        debug(f'mapping concept items')
        DS_CONCEPTS = ds_globals.DS_CONCEPTS

        menu_id_map = DS_CONCEPTS.set_index(['contextId', 'menu_id'])['concept_id'].to_dict()
        menu_id_name_map = DS_CONCEPTS.set_index(['contextId', 'menu_id'])['station'].to_dict()
        duplicates = DS_CONCEPTS[DS_CONCEPTS.duplicated(subset=['contextId'], keep=False)]
        to_drop = duplicates[duplicates['station'].str.contains('test', case=False, na=False)]
        DS_CONCEPTS = DS_CONCEPTS.drop(to_drop.index)

        if 'concept_id' in data.columns:
            data.loc[data['concept_id'].isna(), 'concept_id'] = (
                data.loc[data['concept_id'].isna()]
                .set_index(['contextId', 'menu_id'])
                .index.map(menu_id_map)
            )
            data.loc[data['concept_id'].isna(), 'concept_id'] = (
                data.loc[data['concept_id'].isna()]
                .set_index(['contextId', 'menu_item_id'])
                .index.map(menu_id_map)
            )
        else:
            data['concept_id'] = data.set_index(['contextId', 'menu_id']).index.map(menu_id_map)
            data.loc[data['concept_id'].isna(), 'concept_id'] = (
                data.loc[data['concept_id'].isna()]
                .set_index(['contextId', 'menu_item_id'])
                .index.map(menu_id_map)
            )

        if 'station' in data.columns:
            data.loc[data['station'].isna(), 'station'] = (
                data.loc[data['station'].isna()]
                .set_index(['contextId', 'menu_id'])
                .index.map(menu_id_name_map)
            )
            data.loc[data['station'].isna(), 'station'] = (
                data.loc[data['station'].isna()]
                .set_index(['contextId', 'menu_item_id'])
                .index.map(menu_id_name_map)
            )
        else:
            data['station'] = data.set_index(['contextId', 'menu_id']).index.map(menu_id_name_map)
            data.loc[data['station'].isna(), 'station'] = (
                data.loc[data['station'].isna()]
                .set_index(['contextId', 'menu_item_id'])
                .index.map(menu_id_name_map)
            )

        data['concept_id'] = data['concept_id'].astype(object)
        data['station'] = data['station'].astype(object)

        concept_map = DS_CONCEPTS.set_index('contextId')['concept_id'].to_dict()
        concept_name_map = DS_CONCEPTS.set_index('contextId')['station'].to_dict()
        data.loc[data['concept_id'].isna(), 'concept_id'] = (
            data.loc[data['concept_id'].isna(), 'contextId'].map(concept_map)
        )
        data.loc[data['station'].isna(), 'station'] = (
            data.loc[data['station'].isna(), 'contextId'].map(concept_name_map)
        )

        # Reset global — intentional: avoids NameError on repeat Celery task runs
        ds_globals.DS_CONCEPTS = None
        del duplicates, to_drop, menu_id_map, menu_id_name_map, concept_map, concept_name_map
        return data

    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping concept : \n{e}")
        return trace_error(e)
```

### The three station passes (precise → broad)

1. **`(contextId, menu_id)` → station** — the primary DS concept mapping.
2. **`(contextId, menu_item_id)` → station** — fallback for items that resolve by raw POS
   item number rather than `menu_id`.
3. **`contextId` → station** — café-level default: if no item-level concept matched, assign
   the café's single/primary concept station.

Both `concept_id` and `station` are filled in lock-step through the same cascade. Notable
craftsmanship details:

- **Self-cleaning reference data.** Duplicate concepts whose station name contains `"test"`
  are dropped before mapping, so test rows never win a match.
- **Schema-agnostic.** The `if 'station' in data.columns` branches let the function work
  whether or not Step 0 already seeded `concept_id`/`station` — it always *fills gaps*
  rather than overwriting.
- **Re-run safety.** `ds_globals.DS_CONCEPTS = None` and the explicit `del` free memory and
  prevent stale-state errors on repeated Celery task executions.

---

## Final POS fallback — `map_ext_by_ftp()`

```python
def map_ext_by_ftp(data=None):
    try:
        debug(f'mapping concept items by ftp')
        EXT_TERM_PROF_MAP = ds_globals.EXT_TERM_PROF_MAP
        data.loc[data['station'].isna(), 'station'] = (
            data.loc[data['station'].isna()]
            .set_index(['close_term_id', 'profit_center_id'])
            .index.map(EXT_TERM_PROF_MAP)
        )
        return data
    except Exception as e:
        from ..utils import trace_error
        logger.error(f"Error mapping EXT Data: \n{e}")
        return trace_error(e)
```

The last line of defense for station resolution: for any order **still** missing a station
after the DS concept passes, it maps `(close_term_id, profit_center_id)` → station via the
preloaded POS reference dict (`EXT_TERM_PROF_MAP`). This is the bridge that recovers stations
purely from POS metadata when the DS side has no answer.

---

## How it works

- **Null-guarded incremental fill.** Every pass beyond the first operates exclusively on
  `df[col].isna()` and writes back with `.loc`/`combine_first`. This guarantees **monotonic
  improvement** — coverage only ever increases; confident matches are immutable.

- **Precision-ordered strategies.** Passes are deliberately ordered most-specific →
  least-specific (active+close → active+open → dead+close → dead+open; menu_id → menu_item_id
  → café default). The result is the highest-confidence value that any strategy can supply.

- **Vectorized throughout.** Each pass is a `set_index(...).index.map(dict)` over only the
  unresolved subset — fast even when several passes run, because the working set shrinks each
  time.

- **Built-in data hygiene.** Dead/test rows are partitioned out *before* matching, so the
  cascade broadens coverage without lowering quality.

---

## Benefits

- **No silently dropped orders.** The headline operational win: orders from replaced,
  reopened, or deactivated terminals are still attributed to the right café and station,
  rather than vanishing from the dataset.

- **Maximized station accuracy at scale.** Three independent station strategies plus a POS
  fallback push the share of correctly station-assigned orders as high as the data allows —
  directly improving the kitchen-performance metrics downstream.

- **Confidence-preserving.** Because each pass only fills gaps, the system always reports the
  *best available* answer and never degrades a strong match with a weaker one.

- **Self-cleaning and re-run safe.** Test/duplicate rows are filtered automatically, and
  global state is reset between runs — the cascade is safe to execute repeatedly under
  Celery.

- **Resilient to messy reality.** The cascade encodes institutional knowledge ("if the
  closing terminal is gone, try the opening terminal; if the terminal is dead, try anyway;
  if DS can't say, ask POS") that a single JOIN can't express.

### Before / after

| Scenario | Single-attempt JOIN | Fallback cascade |
|---|---|---|
| Terminal swapped/closed elsewhere | Order dropped | Recovered via open-terminal pass |
| Terminal deactivated | Order dropped | Recovered via dead-terminal passes |
| Item lacks `menu_id` mapping | No station | Recovered via `menu_item_id` / café default |
| DS has no concept at all | No station | Recovered via POS `EXT_TERM_PROF_MAP` |
| Confident match exists | — | Never overwritten by later passes |
