# Dashboards

A dashboard is a page of panels (maps, charts, tables, numbers and notes) over the results of
a project's evaluations. Each panel shows the latest succeeded run of the evaluation it reads,
so the dashboard stays current as new runs finish.

A dashboard can also have **variables**: choices at the top of the page, such as which metric
or which gage to show. Panels refer to a variable as `$name`, so changing a choice changes
every panel that uses it. Your choices are kept in the page's address, so a link you copy opens
with the same choices.

## The Dashboards page

A project's **Dashboards** page lists each dashboard with its title and name, the evaluations it
**Reads**, its **Version**, and when it was **Saved** and by whom. Click one to view it. Writers
see **New dashboard**.

If the evaluations a dashboard reads are gone, or it no longer checks out, its page says it
shows nothing; edit it to fix it.

## Creating a dashboard

**New dashboard** has three steps.

### 1. The evaluation it shows

Choose an evaluation. Templates are built from its latest succeeded run's results, so it needs
one; if it hasn't run successfully yet, you're told to run it first. You can skip this step if
you start from **Blank**.

### 2. Start from

| Template | What you get |
| --- | --- |
| **Blank** | A note to start from: you add the panels yourself. |
| **Overview** | Headline numbers, a map of the metric, its spread over sites, and the sites ranked. |
| **Site explorer** | Click a site on the map to see its hydrograph, its skill by lead time, and its results. |
| **Compare forecasts** | Each forecast's spread over sites, two metrics against each other, and a table. |

The templates are built for the evaluation you chose: they use its metrics, and add variables
for the columns its results vary by (such as the forecast, or the lead time). A template is
greyed out, with the reason underneath, when it doesn't fit:

| Reason shown | Which templates | What it means |
| --- | --- | --- |
| *Choose an evaluation first.* | all but Blank | No evaluation is chosen in step 1. |
| *its results aren't by site (primary_series_key)* | all but Blank | The evaluation doesn't group its metrics by gage. |
| *its results have no metrics* | all but Blank | The results have no metric columns to show. |
| *its results aren't placed on a map (its primary dataset has no layer)* | Site explorer | The results have no locations to put on a map. |
| *it has one forecast (secondary_dataset)* | Compare forecasts | There's only one secondary dataset to compare. |

If you've edited the dashboard and then pick another template or evaluation, you're asked
before your edits are replaced.

### 3. Name it, change anything, save

Picking a template fills in the **Name** (for example `forecast_by_gage_overview`); change it
if you like. Names are lower case letters, digits and `_`, starting with a letter. Edit the
dashboard in the editor (below), then click **Save dashboard**. It's enabled once the name is
valid and the dashboard checks out.

## The editor

The editor has two modes, switched with **Visual** and **YAML** at its top. Both edit the same
dashboard.

### Visual

The visual editor shows the dashboard as it will look, with its settings above:

- **Title**, **Description** and **Unit** (the unit to show values in; left empty, each run's
  own unit is used).
- **Variables** (choices at the top; panels use them as `$name`). For each variable you set its
  **Name**, its **Label**, where its **Choices from**: **a list** (typed in **Options**,
  separated by commas) or **an evaluation's results** (the values in one column), and its
  **Default**. Tick **several** to allow choosing more than one. **Add variable** adds one;
  **Remove** deletes one.

Working with panels:

- **Add panel** adds one below the others: a table of an evaluation the dashboard already
  shows (or a text panel if the project has no evaluations yet).
- **Drag** a panel by its title to move it; **resize** it from its lower right corner. The grid
  is 12 columns wide.
- Each panel has **Edit**, **Duplicate** and **Remove**. **Edit** opens the panel's form beside
  the grid; changes show on the panel as you make them. Click **Done** to close it.

The panel form starts with **Type**, **Title** (which can use variables, such as
`$metric by gage`) and **ID**, then the fields that type needs. Most panels show an evaluation's
results (pick the **Evaluation** under **Shows**); a line panel can instead show time series
values, as a hydrograph. You can narrow any results panel with **Keep rows where** and
**Keep values in range**.

| Type | Shows |
| --- | --- |
| **Line** | A metric across lead time, or a hydrograph of observed and forecast values for a series. |
| **Bar** | A metric by category. |
| **Scatter** | One metric against another. |
| **CDF** | A metric's distribution across gages. |
| **Map** | A metric at each place. Clicking a place can set a variable, such as the gage other panels show. |
| **Table** | Results rows, with chosen columns, sort and row limit. |
| **Number** | One number from the results, such as the median of a metric over gages, or a count. |
| **Text** | Markdown notes. |

If a panel's results still vary in ways it can't draw (say, several lead times per gage on a
map), the form lists those columns. For each one, **fix to…** a single value, or
**make a variable** to choose it at the top of the page for every panel.

The dashboard is checked as you edit: **Checking…**, then **✓ Valid**, warnings, or a list of
problems.

### YAML

The YAML mode is the dashboard's spec as text, with the same help as the evaluation spec
editor: **Ctrl-Space** completion (including evaluation and dataset names), help on hover, and
checking as you type. Every field is described in
[Dashboard specs](../dashboards.md#writing-a-dashboard-spec). When it's valid, a **Preview** of
the dashboard shows below. If the YAML can't be read, **Visual** is unavailable until you fix it.

Editing visually rewrites the YAML, so comments you add in YAML mode aren't kept. Saved
dashboards don't keep comments either: they're stored as JSON.

## Editing and deleting

On a dashboard's page, writers see **Edit** and **Delete**.

**Edit** opens the editor on the saved dashboard. Click **Save as vN** to save it as the next
version, or **Cancel** to leave it as it was. Saving a dashboard that means the same as before
(reformatted, say) keeps the version number.

**Delete** removes the dashboard after you confirm. The evaluations and runs it reads stay.

## Managing dashboards as files

A dashboard is its spec, so you can also keep it as a YAML file, copy it between projects and
save it from the command line. See [Dashboards from the command line](../dashboards.md).
