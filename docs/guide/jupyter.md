# Jupyter

TEEHR Cloud's JupyterHub has a notebook image with `teehr` (the Python package and the command-line
tool) and `teehr-core` already installed, ready to use with the API.

## 1. Start a server

On the hub's spawn page, choose your project, then **TEEHR v1 (preview) - XL** from its image list.
`teehr`, `teehr-core`, `pandas` and `matplotlib` are installed: there's nothing to `pip install`.

The other images in the list are TEEHR 0.x (Spark); this guide is for the v1 image.

## 2. Sign in, once

Open a terminal (**File → New → Terminal**) and run:

```
teehr auth login
```

No `--api`: the server already points `teehr` at TEEHR Cloud's API (`TEEHR_API_URL`). A browser
can't open from the server, so `teehr` prints a code and a link:

```
Your code: WDJB-MJHT
Approve it at: https://auth.teehr.rtiamanzi.org/realms/teehr/device?user_code=WDJB-MJHT
```

Open the link, sign in, check that the code matches, and approve. `teehr` saves a
[personal token](tokens.md) in your home directory, so it lasts across server restarts until it
expires (90 days by default; `teehr auth login --days 30` for less). Check it with:

```
teehr auth status
```

The token works on this hub only (it's saved for the API's address inside TEEHR Cloud). On your own
computer, sign in there too ([Getting started](getting-started.md)).

## 3. Use it in a notebook

```python
from teehr import Client

client = Client.from_config()  # the token `teehr auth login` saved

obs = client.read(
    "public",
    "usgs_inst_streamflow",
    filter="series_key = 'usgs-01646500' AND value_time >= '2026-10-01'",
    columns=["value_time", "value"],
)
df = obs.to_pandas()
df.plot(x="value_time", y="value")
```

Everything in [Python](python.md) works here: reading datasets and results, saving and running
evaluations, uploads. The command line works in the terminal too ([Reading data and
results](reading.md), [Evaluations and runs](evaluations.md)).

## What's different from the 0.x images

- **No Spark, no direct table access.** Data comes through the API, a page at a time. Ask for the
  columns and rows you need (`columns=`, `filter=`): a read of a whole national dataset is slow and
  large.
- **Big computations are evaluation runs,** not notebook loops: write a spec, save it and run it
  ([Evaluations and runs](evaluations.md)). Runs scale out in TEEHR Cloud; a notebook doesn't.
- **No Kubernetes access.** The server can't start other pods, and doesn't need to.

## Coming

JupyterHub will sign you in when your server starts, so step 2 goes away.
