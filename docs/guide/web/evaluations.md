# Evaluations and runs

An evaluation is a saved spec: what to compare, how to pair it and what to compute. A run
computes one version of it and writes the results. This page covers doing that in the web app;
the spec language itself is in [Writing evaluation specs](../evaluations.md), and every metric is
described in [Metrics](https://github.com/RTIInternational/teehr-core/blob/main/docs/metrics.md).

## The Evaluations page

A project's **Evaluations** page lists each evaluation with its latest **Version**, when it was
**Saved**, **By** whom, and its **Last run** status (or *never run*). Click one to open it.
Writers see **New evaluation**.

## Creating an evaluation

**New evaluation** starts from a template. Pick one, and its spec appears in the editor below:

| Template | What it compares |
| --- | --- |
| **Forecasts by gage** | NWM 3.1 short range (`public.nwm31_short_range`) vs USGS (`public.usgs_inst_streamflow`): each gage's scores, by 6-hour lead time bin and overall. |
| **Skill by lead time** | NWM 3.1 medium range (`public.nwm31_medium_range`): how error grows with lead time, and skill against persistence. |
| **Compare models** | Penn State's differentiable models vs USGS daily flow (`public.usgs_daily_streamflow`): which scores best where. |
| **Retrospective benchmark** | NWM 3.0 retrospective (`public.nwm30_retrospective`) vs USGS, hourly, per gage over the whole record. |
| **Blank** | The parts every evaluation has, to fill in. |

Then:

1. Set the **Name**: lower case letters, digits and `_`, starting with a letter. The name in
   the spec follows it. The hint under the field shows the results table the first version
   will write, such as `results_forecast_by_gage_v1`.
2. Edit the spec as you like (see below).
3. Click **Save as version 1**. It's enabled once the name is valid and the spec checks out.

You can run it once it's saved.

## The spec editor

Specs are YAML. The editor helps as you type:

- **Completion:** press **Ctrl-Space** for the keys that fit where you are, and for values:
  metric names, dataset names (this project's, and `public.` ones), and evaluation names.
- **Help on hover:** hover over a key to see what it does.
- **Checking as you type:** YAML mistakes are flagged at once. Then the spec is checked against
  the project's data, the same way a run would plan it: that the datasets exist, the crosswalk
  links the right series, the metrics are real, and so on. Under the editor you see
  **Checking…**, **✓ Valid**, or the number of problems.
- **Problems** are listed under **Invalid spec**, each with its line. Click **line N** to jump to
  it.
- **Warnings** (**Valid, but check this**) don't stop you saving. One to watch for says every run
  will be full: that happens when a metric or setting can't be computed incrementally.

Comments in the YAML aren't kept: specs are stored as JSON, so a saved spec comes back without
them.

## An evaluation's page

The page shows a plain-words summary of what the spec does above the spec itself, and the
evaluation's recent **Runs** beside it. Readers see the spec read-only.

### Saving a new version

Edit the spec and click **Save as vN** (the next version number). **Discard changes** returns
to the saved spec, and **Diff with saved** shows what you've changed. If the spec you save means
the same as the saved one, nothing is saved and you're told **No changes to save.** If you try to
leave the page with unsaved changes, your browser asks first.

### Versions and diffs

The version menu in the page header lists every version with when and by whom it was saved.
Choose an older one to see its spec (read-only); **Diff with vN** compares it with the latest
version. To build on an older version, click **Edit from vN**: its spec goes into the editor
as unsaved changes to the latest, ready to save as the next version.

Each version writes its own results table: `results_<name>_v1`, `results_<name>_v2`, and so on.

### Running

Writers see **Run vN**, which runs the latest saved version. If you have unsaved edits, the run
uses the saved version, not your edits; the page reminds you.

- By default the run is **incremental** when it can be: it recomputes only the months whose
  input data changed since the last run and merges them with the rest. The first run of a
  version computes everything.
- Tick **Recompute everything** to make it a full run.

Starting a run takes you to its page.

### Deleting

Admins see **Delete evaluation**. It deletes the evaluation, its versions and its runs. With
**Keep results as datasets** ticked (the default), the results tables stay in the project as
datasets of their own; untick it to delete them too.

## The Runs page

**Runs** lists every run in the project, newest first. The menu in the header shows **All**
runs, or only those **Going** (queued or running), **Succeeded**, **Failed** or **Cancelled**.

Each row shows the run, its **Evaluation** and version, **Status**, **Recomputed**
(**Everything** or **Changed months**; hover for why or which months), how long it **Took**,
who started it, when it **Started**, and its result **Rows**. The list refreshes while runs are
going.

## A run's page

The top of the page shows the run's status and:

| Item | Meaning |
| --- | --- |
| **Evaluation** | The evaluation and version it ran. |
| **Started by** | Who started it, and when. |
| **Running for** / **Took** | How long it's been going, or how long it took. |
| **Recomputed** | **Everything** (with why, such as no earlier run to build on) or **Changed months only** (with which months, or *nothing changed*). |
| **Result rows** | How many rows of results it produced. |
| **Run id** | The run's full id. |

While a run is queued or running, writers can **Cancel** it. If it failed, **The run failed**
shows the error.

Once it has succeeded, **Results** shows its results a page at a time. Type a filter such as
`primary_series_key = 'usgs-01347000'` and click **Apply** (**Clear** removes it); **Load more**
fetches the next page. The footer links the results table, which holds every run's results for
that version.

The **Log** at the bottom shows the job's messages; it's open while the run is going or if it
failed.

## Next

- [Dashboards](dashboards.md): show a run's results as maps and charts.
- [Writing evaluation specs](../evaluations.md): inputs, pairing, fields, filters, groups and
  output, in full.
- [Metrics](https://github.com/RTIInternational/teehr-core/blob/main/docs/metrics.md): what each metric measures.
