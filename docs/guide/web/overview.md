# Overview

TEEHR Cloud compares simulated and forecast hydrologic timeseries against observations and
reports how well they did as skill metrics: bias, Nash-Sutcliffe efficiency, Kling-Gupta
efficiency and many more. You say what to compare and which metrics to compute; TEEHR Cloud
pairs the series, computes the metrics and keeps the results, so you can browse them as
tables or lay them out on a dashboard.

## How the pieces fit

```mermaid
flowchart LR
    data["Datasets<br/>observations, forecasts,<br/>layers, crosswalks"]
    eval["Evaluation<br/>a saved, versioned spec"]
    run["Run<br/>computes one version"]
    results["Results<br/>a table of metrics"]
    dash["Dashboard<br/>maps, charts, tables"]

    data --> eval --> run --> results --> dash
```

### Projects

A **project** is a workspace you share with other people. It holds its own datasets,
evaluations, runs and dashboards, and has its own members, each with a role (**read**,
**write** or **admin**). Projects you create are *tenant* projects.

Two *system* projects are shared by everyone:

- **public** holds the shared data: observations, model output and crosswalks, such as
  `usgs_inst_streamflow`, `nwm31_short_range` and `usgs_nwm31`. Everyone signed in can read
  it; the platform keeps it up to date.
- **platform** holds the platform's own evaluations and their results. Everyone signed in can
  read it.

You can't change either; you read from them in your own projects. See
[Projects and members](projects.md).

### Datasets

A **dataset** is one table in a project. The kinds you'll meet:

| Kind | What it holds | Example |
| --- | --- | --- |
| Timeseries | Values over time from one source: one variable, in one unit, with a role of observed, simulated or forecast | `usgs_inst_streamflow`, `nwm31_short_range` |
| Layer | Locations with geometry (gages, reaches, basins), keyed by a location key | `usgs_gages` |
| Crosswalk | Which series of one timeseries go with which series of another | `usgs_nwm31` (a USGS gage to its NWM reach) |
| Derived | Tables made by the platform: a timeseries' series table and inventory, and the results of runs | `results_forecast_by_gage_v1` |

Your own data arrives through [uploads](uploads.md). In a spec, `public.<name>` names a dataset in
the public project and a bare `<name>` one in the current project, so comparing your own model
output with public observations is an ordinary evaluation in your project.

### Evaluations

An **evaluation** is a spec saved under a name: which observations (the *primary* dataset) to
compare with which simulations or forecasts (the *secondary* datasets), how their series pair
up, and which metrics to compute for which groups. Saving a changed spec makes a new
**version**; versions never change, so every result says exactly what produced it. See
[Evaluations and runs](evaluations.md).

### Runs

A **run** computes one version of an evaluation as a job in the cloud. Its results go in a
table named after the evaluation and version, such as `results_forecast_by_gage_v1`, which you
can read on the run's page or on the project's **Data** page.

The first run computes everything. Later runs are **incremental** when they can be: they
recompute only the months whose input data changed since the last run, so a daily rerun after
new observations arrive is quick. You can also ask a run to recompute everything.

### Dashboards

A **dashboard** is a page of panels (maps, charts, tables, numbers, notes) over evaluations'
results. Each panel shows the latest succeeded run of the evaluation it reads, so a dashboard
stays current as new runs finish. See [Dashboards](dashboards.md).

## Where to start

1. [Projects and members](projects.md): create a project and add the people you work with.
2. [Uploading data](uploads.md): load your own timeseries, locations and crosswalks, or skip this
   and use the public data.
3. [Evaluations and runs](evaluations.md): start from a template, save it and run it.
4. [Dashboards](dashboards.md): turn a run's results into maps and charts.
5. [Metrics](https://github.com/RTIInternational/teehr-core/blob/main/docs/metrics.md): what each metric measures.

## Other ways in

Everything in the web app can also be done from the `teehr` command line tool or from Python,
which suit scripting, large uploads and keeping specs in files. See
[Install and sign in](../getting-started.md) and [Writing evaluation specs](../evaluations.md).
AI assistants can work with TEEHR Cloud through the [MCP server](../agents.md).
