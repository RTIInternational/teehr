# Prototype: importing a local TEEHR v0 evaluation into a v1 project

Status: exploratory, 2026-12-22. Not part of the package. We may not pursue it.

The question: can people who built a local evaluation with `teehr` 0.x move their data into a
project on the TEEHR platform, without Spark and without installing v0 `teehr` (which has
the same package name as v1)?

## What was tested

Ten real local evaluations: nine from the user-guide tutorials (made with 0.6.0-dev) and one
built with `teehr` v0.8.0 (`make_v08.py`: the HEFS example, plus a materialized
`joined_timeseries` and a user table).

| Script | What it checks |
|---|---|
| `probe.py` | Opens the evaluation's catalog with PyIceberg and reads every table |
| `parity.py` (after `reload_v08.py`) | Row counts and value sums match Spark after a v0 upsert |
| `plan.py` | Proposes what each table becomes in a v1 project; read-only |

Run with uv (no project environment needed), from this directory:

```
uv run --no-project --with 'pyiceberg[sql-sqlite,pyarrow]' --with pandas python plan.py /tmp/v0work ~/temp/08_calculated_fields
```

`make_v08.py` and `reload_v08.py` need a separate environment with `teehr @ v0.8.0`, Java 17,
and `PYSPARK_PYTHON` set to that environment's Python.

## Findings

Reading works:

- A v0 evaluation is an Iceberg JDBC catalog in SQLite at `<dir>/local/local_catalog.db`.
  PyIceberg's `SqlCatalog` (0.10.0) reads it directly: all ten evaluations, every table.
- After a v0 upsert (`load_parquet` with changed values), PyIceberg and Spark agree exactly.
  v0 tables are copy-on-write, so there are no delete files.
- Timestamps read back as UTC.
- The catalog and Iceberg metadata store absolute paths, so a copied or moved evaluation
  fails to open. `remapio.RemapFileIO` rewrites the old root to the new one on read; the
  evaluation itself is not modified.
- Schemas vary between v0 versions (e.g. `configurations.type` vs `timeseries_type`; no
  `created_at`/`properties` in older ones), so a reader must not assume 0.8's.

Translating is the hard part:

- v0 → v1 is mostly mechanical: each (configuration, variable, unit) becomes a timeseries
  dataset; `locations` + `location_attributes` a layer; `location_crosswalks` a crosswalk per
  secondary dataset; keys lose their v0 prefix except `usgs-` (ADR-0010 native keys).
- Most tutorial data was platform data downloaded with `ev.download`. Of 11 timeseries,
  8 could reference a `public` dataset instead of being uploaded.
- `joined_timeseries`, calculated fields and user tables have no v1 home; they become
  evaluation specs.
- Places where the prototype guesses, and could mislead someone:
  - v0 `<var>_<interval>_<stat>` → v1 variable, period and statistic. The tables in `plan.py`
    are unreviewed.
  - Matching to `public` by configuration name. A real tool must check the live dataset
    list (`/v1/projects/public/datasets`) and whether it covers the user's locations and
    dates. Gridded/forcing data is not in v1 yet.
  - Platform data changes after download (e.g. USGS approvals), so an imported evaluation
    compares against values that differ from the local copy.
  - Units with no v1 alias (`mm/s` rainfall rates, `C`) need the user.

## If we pursue it

1. `teehr import v0 <dir> --plan` as a read-only report first. It writes a mapping file the
   user can review and edit.
2. Try it with the first internal users being migrated, and fix the mapping from what their
   evaluations contain.
3. Add `--apply` (create datasets, upload, reference `public`) only once the plan matches
   what we would do by hand. The upload side already exists: `client.create_dataset`,
   `upload_file` and `ingest_upload` with a mapping.
