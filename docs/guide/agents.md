# AI agents (MCP)

`teehr mcp` lets an AI agent work with TEEHR Cloud for you: find data, write and check an
evaluation spec, run it, read the results and build a dashboard. It speaks the
[Model Context Protocol](https://modelcontextprotocol.io), which Claude Code, Claude Desktop,
VS Code (Copilot), Cursor and other agents support.

The agent works as you, with your token, so it can do only what you can. It writes only to your
own projects: the shared `public` and `platform` projects are read-only to it, even if you're an
admin. Uploading data and managing projects, members and tokens stay in the CLI and the web app.

There are two ways to connect: the hosted server, with nothing to install, or `teehr mcp` run
on your own computer.

## Hosted server

TEEHR Cloud runs the server at `https://mcp.teehr.rtiamanzi.org/mcp`. Your agent signs you in
through your browser the first time you use it. While it's being tested, it's open only to members
of the `mcp-user` group; ask an admin to add you.

The server doesn't register clients on the fly, so give your agent the client ID `teehr-mcp` (no
secret).

**Claude** (claude.ai and Claude Desktop): Settings → Connectors → *Add custom connector*. Enter
the URL, open *Advanced settings* and put `teehr-mcp` in *OAuth Client ID*. Leave the secret empty.

**Claude Code**

```
claude mcp add --transport http --client-id teehr-mcp teehr https://mcp.teehr.rtiamanzi.org/mcp
```

Then run `/mcp` in Claude Code and choose *Authenticate*.

**VS Code** (`.vscode/mcp.json`, or your user `mcp.json`):

```json
{
  "servers": {
    "teehr": {
      "type": "http",
      "url": "https://mcp.teehr.rtiamanzi.org/mcp",
      "oauth": { "clientId": "teehr-mcp" }
    }
  }
}
```

If your VS Code version ignores `oauth`, it asks for a client ID when you start the server; enter
`teehr-mcp`.

Keycloak asks you to allow the agent access the first time. You can sign it out under your account's
*Applications* at `https://auth.teehr.rtiamanzi.org/realms/teehr/account`.

## Run it yourself

Install `teehr` with the `mcp` extra, and sign in once (see [Getting started](getting-started.md)):

```
uv tool install "teehr[mcp] @ git+https://github.com/RTIInternational/teehr.git@v1"
teehr --api https://control-plane.teehr.rtiamanzi.org auth login
```

Then add it to your agent. The agent starts `teehr mcp` itself; you don't run it by hand.

**Claude Code**

```
claude mcp add teehr -- teehr mcp
```

**Claude Desktop** (Settings → Developer → Edit Config), **Cursor** (`~/.cursor/mcp.json`):

```json
{
  "mcpServers": {
    "teehr": { "command": "teehr", "args": ["mcp"] }
  }
}
```

**VS Code** (`.vscode/mcp.json` in a workspace, or *MCP: Add Server* from the command palette):

```json
{
  "servers": {
    "teehr": { "type": "stdio", "command": "teehr", "args": ["mcp"] }
  }
}
```

If the agent can't find `teehr`, give the full path from `which teehr`. To use another API than the
one you last signed in to, use `["--api", "https://…", "mcp"]` as the arguments.

## What to ask

- "Which public datasets have NWM 3.1 short range forecasts, and for which gages?"
- "How good is the NWM 3.1 short range forecast at gage 01646500, by lead time?"
- "Compare NWM 3.0 and 3.1 retrospective simulations at the gages in Maine."
- "Why did my last run fail?"
- "Make a dashboard for my `nwm_sr` evaluation."

The agent checks a spec with the API before saving it, and tells you before it saves or runs
anything. Your agent may also ask you to approve each save or run.

## What it can do

| Area | Tools |
| --- | --- |
| Who and where | `whoami`, `list_projects` |
| Data | `list_datasets`, `describe_dataset`, `dataset_coverage`, `list_series`, `distinct_values`, `read_rows` |
| Evaluations | `list_metrics`, `plan_evaluation`, `list_evaluations`, `get_evaluation`, `save_evaluation`, `start_run` |
| Runs and results | `list_runs`, `run_status`, `results_distinct`, `get_results` |
| Dashboards | `list_dashboards`, `get_dashboard`, `validate_dashboard`, `save_dashboard` |

Besides the tools, the agent can read the evaluation and dashboard spec schemas (from the API it's
connected to), the metrics reference, the spec guide, and these guide pages. Clients that show
prompts offer four starting points: *How good is a forecast*, *Compare forecasts*, *Build a
dashboard* and *Explain a run*.

Reads return the first rows only (50 by default, 500 at most), so an agent never pulls a whole
table into its context; it narrows them with columns and filters, and counts with
`distinct_values`.
