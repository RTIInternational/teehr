# Uploading data

Uploads load your own files into a project as datasets: observations or model output to
evaluate, locations to put them on a map, and crosswalks to pair them. You need the **write**
role. Uploads go to tenant projects; the `public` data is loaded by the platform.

## What you can upload

On the project's **Uploads** page, choose what the file is:

| Kind | What it is | File types |
| --- | --- | --- |
| **Timeseries** | A series key, times and values in long layout, or one column per series in wide layout. | CSV, Parquet |
| **Geospatial Layer** | Features with a key and attributes: gages, reaches, basins. | GeoJSON, a zipped Shapefile, a GeoPackage, or CSV / Parquet with a geometry column (WKT or WKB) or coordinate columns |
| **Crosswalk** | Links from primary series keys (usually observations) to secondary ones. | CSV, Parquet |

Files can be up to 5 GB. Load the layer before the timeseries whose series are at its
locations, and load both timeseries before the crosswalk that links them: each form chooses
from datasets that already exist.

## The steps

1. **Choose the kind and the file.** Under **New upload**, pick **Timeseries**,
   **Geospatial Layer** or **Crosswalk**, then choose the file.
2. **Upload.** Click **Upload and inspect**. A progress bar shows the file going up; then the
   button reads **Inspecting…** while TEEHR Cloud reads the file. When it's done you're taken
   to the upload's page.
3. **Look at the preview.** **The file** shows its columns (each with its type and, where it
   can tell, what it looks like, such as a time) and a sample of rows.
4. **Fill in the mapping form.** Inspecting proposes as much as it can: which column is which,
   the dataset's name, often its unit. Check it and fill in the rest. Anything still missing
   is listed as **Still needed**, along with notes on what inspecting found.
5. **Ingest.** Click **Ingest** (**Load layer** or **Load crosswalk** for the other kinds). The
   load runs as a job, and the whole file is checked before anything is written, so a bad row
   doesn't leave half a dataset behind.
6. **Read the result.** The page follows the load: **Loading…** with the rows so far, then
   a summary (rows loaded, new series, and the dataset, with **(new)** if it was created) or
   **The load failed** with the reasons. The **Log** below shows the job's messages.

Naming an existing timeseries dataset adds to it, and it keeps its role, variable, statistic
and period. Loading again is safe: rows with the same series key and times are replaced and
the rest added, so reloading a corrected file fixes it and loading the next month adds it.

## The timeseries form

**Dataset** describes the dataset the rows go into:

| Field | What to enter |
| --- | --- |
| **Name** | The dataset's name: lower case letters, digits and `_`, starting with a letter. |
| **Role** | **observed**, **simulated** or **forecast**. |
| **Variable** | What's measured, such as streamflow. Evaluations pair only datasets of the same variable. Choose **+ a new variable…** to add one to the project: give its name, its canonical unit and a description, then click **Add to the project**. |
| **Unit (of the file's values)** | The unit the file's values are in. Only units the platform or project knows are listed, grouped by dimension. It must convert to the variable's canonical unit; values are converted as they're stored. |
| **Statistic** | What each value is: **inst** (a reading at each time), or the **mean**, **sum**, **min** or **max** over its period. |
| **Period** | Shown for anything but inst: what span each value covers, such as an hour starting at the value's time. Values pair only when they cover the same span. |
| **Locations layer** | Optional: the layer the series are at, from this project or `public`. |
| **Time partitions** | **month** (the default) or **year**, for long, sparse series. |
| **Description** | Optional. |

**Mapping** says which columns hold what:

| Field | What to enter |
| --- | --- |
| **Layout** | **long**: one row per value, with a series key column. **wide**: a column per series. |
| **value_time** | The column of times the values are for. |
| **series_key** | (long) The column naming each row's series. If the file is one series and has no such column, leave it at **(none)** and type the key under **One series key for every row**. |
| **value** | (long) The column of values. |
| **reference_time** | Forecasts: the column of issue times. |
| **member** | Ensembles: the member column. |
| **quantile** | Probabilistic forecasts: the quantile column. |
| **qualifier** | Optional: a column of the source's quality codes. |
| **location_key** | Optional: a column naming each series' location in the locations layer. |
| **Time zone (times without one)** | An IANA name such as `America/New_York`, for times written without a zone. Required when inspecting finds such times. |
| **Time format (text times not in ISO 8601)** | A format such as `%m/%d/%Y %H:%M`, for times written some other way. Required when inspecting can't read them. |
| **Series columns** | (wide) Tick the columns that are series; each column's name becomes its series key. |

## The layer form

| Field | What to enter |
| --- | --- |
| **Name** | The layer's dataset name. |
| **Location key column** | The column that identifies each feature, such as the gage number. |
| **Name column** | Optional: a readable name for each feature. |
| **Geometry column (WKT or WKB)** | CSV or Parquet only: the column holding each feature's geometry. |
| **Longitude column**, **Latitude column** | CSV or Parquet without a geometry column: point coordinates. |
| **GeoPackage layer** | A GeoPackage with more than one layer: which to load. Changing it inspects the file again. |
| **Coordinate system** | Not for GeoJSON: the coordinate system, such as `EPSG:4326`. |
| **Description** | Optional. |

The form shows how many features the file has and their geometry types.

## The crosswalk form

| Field | What to enter |
| --- | --- |
| **Name** | The crosswalk's dataset name. |
| **Primary key column** | The column of primary series keys (usually the observations'). |
| **Secondary key column** | The column of secondary series keys. |
| **Primary dataset (its keys are series of)** | The observed timeseries the primary keys belong to, from this project or `public`. |
| **Secondary dataset** | The simulated or forecast timeseries the secondary keys belong to. |
| **Description** | Optional. |

When it's loaded, the result tells you how to pair through it in an evaluation spec:
`pair: {relation: <name>}`.

## Cancelling, retrying and deleting

- **Cancel load** stops a load that's queued or running. The upload is then **cancelled**; you
  can change the mapping and ingest again, or delete it.
- If a load fails or is cancelled, the form stays on the page: fix what the errors point to and
  click **Ingest again** (or **Load layer again**, **Load crosswalk again**).
- If the page says **The file hasn't arrived in storage yet**, click **Inspect again** once the
  upload has finished.
- **Delete upload** deletes the upload and its staged file. Data already loaded stays in the
  dataset.

The **Uploads** page lists every upload with its **File**, **Kind**, **Status**, the
**Dataset** it loaded into, **Rows**, who uploaded it and when. A status of **needs mapping**
means the file has been inspected and is waiting for you to fill in the form.

## Browsing datasets

The project's **Data** page lists its datasets with their **Kind**, **Role**, **Variable**,
**Unit**, **Description** and when they were **Created**. Type in **Filter datasets…** to narrow
the list by name, kind, description, variable or role. Series tables and inventories, which
are kept with each timeseries, are hidden until you tick **Show series tables and
inventories**. **Upload data** (writers) goes to the Uploads page.

To browse the shared data, open the `public` project's **Data** page; a project's **Overview**
has a **Browse public data** button for that.

Click a dataset to open it. Its page has four tabs:

| Tab | Shows |
| --- | --- |
| **Overview** | What the dataset is: its table, key columns, and for a timeseries its role, variable, unit, statistic, period, series table, inventory, locations layer and source; for a crosswalk its primary and secondary datasets. Then what it holds: rows, size, the span of value times and reference times, when it was last written, and for a timeseries a chart of its coverage over time. |
| **Rows** | The rows, a page at a time. Type a filter such as `series_key = 'usgs-01010000'` and click **Apply** (**Clear** removes it); **Load more** fetches the next page. |
| **Columns** | Each column's name, type, whether it's required, and its description. |
| **Writes** | Each write made through TEEHR Cloud: when, by whom, the mode, rows, new series, the months it touched, and notes. |

Admins can delete a dataset with **Delete** on its page. This deletes all its data and can't be
undone.
