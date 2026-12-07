# Dashboards

A dashboard is a page of panels (maps, charts, tables, numbers) over the results of a project's
evaluations. Each panel shows the latest succeeded run of the evaluation it reads, so a dashboard
stays current as runs land. Dashboards are made and viewed in the TEEHR web app, under a project's
Dashboards; the web app's editor works on the grid or as YAML.

From the command line, a dashboard is its spec: a YAML (or JSON) file you can keep in git, copy
between projects, or edit by hand.

```
teehr dashboards list -p my_project                     # name, title, version, evaluations
teehr dashboards show skill -p my_project               # the spec, and the run each evaluation shows
teehr dashboards show skill -p my_project > skill.yaml  # just the spec goes to the file
teehr dashboards save skill skill.yaml -p my_project    # needs the write role
teehr dashboards delete skill -p my_project             # its evaluations and runs stay
```

**Saving checks the spec first**, and lists every problem: the spec's own, and any evaluation or
pinned run it names that isn't in the project. Nothing is saved until it checks out.

**Versions:** each save that changes what the dashboard means makes a new version; saving a spec
that means the same (reformatted, keys reordered) keeps the version.

**Copying a dashboard to another project:** `show` it from one, change the evaluation names if
they differ, and `save` it to the other.

`show` prints each evaluation the dashboard reads with the run it shows. "No succeeded run yet"
means that evaluation's panels are empty until a run succeeds; a run older than the evaluation's
latest version means the latest version hasn't run yet.

Comments in a YAML spec aren't kept: dashboards are stored as JSON.

## Writing a dashboard spec

A spec has a `title`, an optional `description` and `unit` (the panels' unit unless a panel
gives one), `variables` and `panels`. The full JSON Schema is `DashboardSpec` in the API's
`/docs` (for agents, `teehr mcp`'s `teehr://dashboard/schema`).

```yaml
title: NWM 3.1 short range at USGS gages
variables:
  metric:
    label: Metric
    options: [kling_gupta_efficiency, nash_sutcliffe_efficiency, relative_bias]
  gage:
    label: Gage
    from: {evaluation: nwm31_sr, column: primary_series_key, where: {grouping: all}}
panels:
  - id: median
    type: stat
    title: Median KGE across gages
    source: {evaluation: nwm31_sr}
    where: {grouping: all}
    value: {column: kling_gupta_efficiency, reduce: median}
    layout: {x: 0, y: 0, w: 3, h: 3}
  - id: map
    type: map
    source: {evaluation: nwm31_sr}
    where: {grouping: all}
    color: $metric
    select: $gage
    layout: {x: 3, y: 0, w: 9, h: 8}
  - id: by_lead
    type: line
    title: $metric by lead time at $gage
    source: {evaluation: nwm31_sr}
    where: {grouping: lead_time_bin, primary_series_key: $gage}
    x: lead_time_bin
    y: $metric
    layout: {x: 0, y: 8, w: 6, h: 6}
  - id: hydrograph
    type: line
    title: Flow at $gage
    source:
      values:
        primary: public.usgs_inst_streamflow
        secondary: [public.nwm31_short_range]
        relation: public.usgs_nwm31
        series: $gage
        period: P10D
        issues: 3
    layout: {x: 6, y: 8, w: 6, h: 6}
```

### Results columns

Panels read an evaluation's results, so they name its results columns. Two things to know:

- **Metrics are named in full:** `kling_gupta_efficiency`, not `kge` (a spec accepts the alias,
  and so does a dashboard, but the column is the full name). `teehr metrics` lists both.
- **Results often stack several summary levels** in one table. The `grouping` column names each
  row's level (for example `all`, or `lead_time_bin`), and a level puts `(all)` in the columns it
  rolls up. Give each panel one level with `where: {grouping: …}`, so its rows don't mix levels.
  `teehr runs distinct <run-id> -c grouping` lists the levels.

### Variables

Choices at the top of the page. Panels refer to them as `$name`: in `where` filters, in
encodings (`y: $metric`), in a `stat`'s `value.column`, and in titles.

- `options`: a fixed list. Or `from: {evaluation, column, where}`: the distinct values of a column
  in an evaluation's latest results; its `where` may refer to variables defined above it, so
  choices cascade.
- `label`; `default` (the first option when omitted); `multi: true` to allow several values (a
  `where` then matches any of them).

### Panels

Each panel has an `id` (letters, digits and `_`), a `type`, an optional `title`, a `source`
(every type but `text`), an optional `where`, and a `layout`: `{x, y, w, h}` on a 12-column grid
(`x` from 0 to 11, `x + w` at most 12; panels can't overlap).

| Type | Draws | Its fields |
| --- | --- | --- |
| `line` | a metric across an ordered column (such as `lead_time_bin`); with a `values` source, a hydrograph | `x`, `y` (one column or a list), `series`, `interval` |
| `bar` | a metric across categories | `x`, `y`, `series` |
| `scatter` | one column against another | `x`, `y`, `series` |
| `cdf` | the share of gages at or below each value of a metric | `x` (the metric), `series` (a curve each), `over` (what a curve pools; default the gage), `range_boxes`, `range_slider` |
| `map` | a metric at each place (the evaluation needs `output.geometry`) | `color` (the metric), `select: $gage` (clicking a place sets the variable), `range_boxes`, `range_slider` |
| `table` | results rows | `columns`, `sort: {kling_gupta_efficiency: desc}`, `limit` |
| `stat` | one number | `value: {column, reduce, over}`: `reduce` is median, mean, min, max, sum, count or first; `over` is what it pools (default the gage) |
| `text` | Markdown notes | `text` |

`where` keeps matching rows: `column: value`, `column: [several, values]`, or a range,
`column: {min: -10}`, to leave out outliers. `unit` on a panel converts its values.

Each point, bar, place or number shows one row. If a column still varies within one (several
forecasts, or lead times, per gage on a map), the panel offers it as a choice. Fix it with the
panel's `where`, or share it across panels with a variable (`where: {lead_time_bin: $lead}`).

Columns a panel doesn't name are chosen for it: `secondary_dataset` as the series, an ordered
grouping column across, and the first of KGE, NSE, RMSE, MAPE, CRPS or MAE the results have as
the metric.

### Sources

- `{evaluation: <name>}`: the latest succeeded run of a saved evaluation in the project, so new
  runs refresh the panel. `run: <id>` pins one run.
- `{values: {...}}`: time series values for a hydrograph (`line` panels): one `series` (a key,
  or a variable such as `$gage`) of the `primary` dataset, and its matching series in the
  `secondary` datasets, matched by a crosswalk (`relation`) or a shared attribute
  (`on_attribute`). Over `period` back from the latest value (`P30D`), or `start` and `end`;
  `issues`: how many of the latest forecasts to draw (1 to 20).

Datasets in another project are named `<project>.<name>`, such as `public.usgs_inst_streamflow`.
