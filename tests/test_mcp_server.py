"""The MCP server (``teehr mcp``): the API's tools for AI agents, against the fake API."""

import asyncio
import json
import re

import pytest
from typer.testing import CliRunner

pytest.importorskip("mcp")

from teehr.cli import app
from teehr.client import Client, TeehrError
from teehr.mcp_server import INSTRUCTIONS, MAX_ROWS, build_server
from tests.conftest import API

SPEC = {"inputs": {"primary": {"dataset": "public.usgs"}}, "metrics": ["kge"]}


@pytest.fixture
def server(api):
    CliRunner().invoke(app, ["--api", API, "auth", "login"])
    return build_server(Client.from_config())


def call(server, tool, /, **args):
    result = asyncio.run(server.call_tool(tool, args))
    assert not result.is_error, result.content
    assert len(result.content) == 1  # one JSON document per tool
    return json.loads(result.content[0].text)


def test_tools_are_flagged_read_or_write(server):
    tools = {t.name: t for t in asyncio.run(server.list_tools())}
    writes = {name for name, t in tools.items() if not t.annotations.read_only_hint}
    assert writes == {"save_evaluation", "copy_evaluation", "start_run", "save_dashboard"}
    assert len(tools) == 23
    # No uploads or project administration: those stay in the CLI and the web app.
    assert not {n for n in tools if "upload" in n or "member" in n or "token" in n}


def test_the_instructions_name_only_real_tools(server):
    tools = {t.name for t in asyncio.run(server.list_tools())}
    listed = asyncio.run(server.list_tools())
    arguments = {a for t in listed for a in t.input_schema.get("properties", {})}
    named = set(re.findall(r"\b[a-z]+(?:_[a-z]+)+\b", INSTRUCTIONS))
    spec_words = {"primary_series_key", "kling_gupta_efficiency", "lead_time_bin",
                  "water_year", "group_by"}  # fmt: skip
    tool_like = named - spec_words - arguments
    assert tool_like <= tools, tool_like - tools


def test_reads_are_compact_and_bounded(server):
    page = call(server, "read_rows", dataset="results_kge_v1", project="flood", limit=3)
    assert page["columns"] == ["primary_series_key: string", "kge: double"]
    assert page["rows"] == [["usgs-000", 0.0], ["usgs-001", 0.004], ["usgs-002", 0.008]]
    assert page["more"] is True
    capped = call(server, "read_rows", dataset="results_kge_v1", project="flood", limit=10**6)
    assert len(capped["rows"]) == min(250, MAX_ROWS) and capped["more"] is False
    one = call(
        server, "read_rows", dataset="results_kge_v1", project="flood",
        filter="primary_series_key = 'usgs-007'",
    )  # fmt: skip
    assert one["rows"] == [["usgs-007", 0.028]] and one["more"] is False


def test_binary_columns_are_summarized(server):
    page = call(server, "read_rows", dataset="gauges", columns=["location_key", "geometry"])
    assert page["rows"][0] == ["usgs-01010000", "<21 bytes>"]


def test_problems_come_back_as_the_api_said(server):
    missing = call(server, "describe_dataset", dataset="nope")
    assert missing == {"problem": "No dataset 'nope'", "status": 404}
    bad = call(server, "plan_evaluation", project="flood", spec={"metrics": []})
    assert bad["problem"] == "inputs: Field required" and bad["status"] == 422


def test_evaluate_run_and_read_results(server, api):
    assert call(server, "plan_evaluation", project="flood", spec=SPEC) == api.PLAN
    saved = call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    assert saved["version"] == 1
    run = call(server, "start_run", project="flood", evaluation="kge")
    assert api.runs[run["id"]]["full"] is False
    status = call(server, "run_status", project="flood", run_id=run["id"])
    assert status["status"] == "running"
    assert status["log"][0] == "2026-11-19T18:00:00 INFO planned public.usgs: 1 files"
    assert call(server, "run_status", project="flood", run_id=run["id"])["status"] == "succeeded"
    listed = call(server, "list_runs", project="flood", evaluation="kge")["runs"]
    assert [r["id"] for r in listed] == [run["id"]]
    assert call(server, "list_runs", project="flood", status="failed")["runs"] == []
    results = call(server, "get_results", project="flood", run_id=run["id"], limit=2)
    assert api.geometry_asked == "false"  # never geometry: bytes an agent can't use
    assert results["rows"][0][:2] == ["usgs-000", 0.0] and results["more"] is True
    found = call(
        server, "results_distinct", project="flood", run_id=run["id"],
        columns=["primary_series_key"],
    )  # fmt: skip
    assert found["counts"] == [2, 1]


def test_no_writes_to_system_projects(server, api):
    for project in ("public", "platform"):
        refused = call(server, "save_evaluation", project=project, evaluation="x", spec=SPEC)
        assert "system project" in refused["problem"]
        refused = call(server, "start_run", project=project, evaluation="x")
        assert "system project" in refused["problem"]
        refused = call(server, "save_dashboard", project=project, dashboard="x", spec={})
        assert "system project" in refused["problem"]
    assert api.evaluations == {} and api.runs == {} and api.dashboards == {}


def test_dashboards(server):
    spec = {"title": "Gages", "panels": []}
    assert call(server, "validate_dashboard", project="flood", spec=spec)["valid"] is True
    assert call(server, "validate_dashboard", project="flood", spec={})["valid"] is False
    call(server, "save_dashboard", project="flood", dashboard="gages", spec=spec)
    listed = call(server, "list_dashboards", project="flood")["dashboards"]
    assert [d["name"] for d in listed] == ["gages"]
    assert call(server, "get_dashboard", project="flood", dashboard="gages")["spec"] == spec


def test_data_discovery(server, api):
    found = call(server, "distinct_values", dataset="gauges", columns=["state", "huc2"])
    assert found["values"] == [["ME", "01"], ["ME", None]]
    coverage = call(server, "dataset_coverage", dataset="gauges")
    assert coverage["rows"] == 1200
    datasets = call(server, "list_datasets", project="flood")["datasets"]
    assert datasets == [{"name": "results_kge_v1", "kind": "table", "description": "results"}]
    no_inventory = call(server, "list_series", dataset="results_kge_v1", project="flood")
    assert "distinct_values" in no_inventory["problem"]
    projects = call(server, "list_projects")["projects"]
    assert projects[0]["name"] == "flood"


def read(server, uri):
    return next(iter(asyncio.run(server.read_resource(uri)))).content


def test_resources(server):
    uris = {str(r.uri) for r in asyncio.run(server.list_resources())}
    sections = {u for u in uris if u.startswith("teehr://spec/guide/")}
    assert uris - sections == {
        "teehr://spec/schema", "teehr://spec/guide", "teehr://dashboard/schema",
        "teehr://metrics", "teehr://guide/overview", "teehr://guide/concepts",
        "teehr://guide/evaluations", "teehr://guide/reading", "teehr://guide/dashboards",
        "teehr://guide/uploads", "teehr://guide/web/overview", "teehr://guide/web/projects",
        "teehr://guide/web/uploads", "teehr://guide/web/evaluations",
        "teehr://guide/web/dashboards",
    }  # fmt: skip
    assert {"teehr://spec/guide/inputs", "teehr://spec/guide/aggregate"} <= sections
    spec = json.loads(read(server, "teehr://spec/schema"))
    assert spec["title"] == "EvaluationSpec" and set(spec["$defs"]) == {"Inputs", "Input"}
    assert spec["$defs"]["Inputs"]["properties"]["primary"] == {"$ref": "#/$defs/Input"}
    assert json.loads(read(server, "teehr://dashboard/schema"))["title"] == "DashboardSpec"
    metrics = json.loads(read(server, "teehr://metrics"))
    assert metrics[0]["aliases"] == ["kge"]
    assert "## Writing a dashboard spec" in read(server, "teehr://guide/dashboards")
    index = read(server, "teehr://spec/guide")
    assert all(u in index for u in sections)  # the index lists every section
    assert "verirace spec validate" not in read(server, "teehr://spec/guide/example")
    assert read(server, "teehr://spec/guide/pair").startswith("### `pair`")


def test_every_resource_the_instructions_name_exists(server):
    uris = {str(r.uri) for r in asyncio.run(server.list_resources())}
    # Whole URIs only: not the "teehr://guide/..." that stands for them all.
    named = set(re.findall(r"teehr://[a-z/]*[a-z](?![a-z/.])", INSTRUCTIONS))
    assert named and named <= uris, named - uris


def test_prompts(server):
    prompts = {p.name: p for p in asyncio.run(server.list_prompts())}
    assert set(prompts) == {"forecast_skill", "compare_forecasts", "build_dashboard", "explain_run"}
    got = asyncio.run(server.get_prompt("explain_run", {"run_id": "r1", "project": "flood"}))
    assert "run r1 in 'flood'" in got.messages[0].content.text


def test_schema_is_standalone(api):
    CliRunner().invoke(app, ["--api", API, "auth", "login"])
    client = Client.from_config()
    spec = client.schema("EvaluationSpec")
    assert "#/components" not in json.dumps(spec) and "Unrelated" not in spec["$defs"]
    assert "$defs" not in client.schema("DashboardSpec")
    with pytest.raises(TeehrError, match="no schema 'Nope'"):
        client.schema("Nope")


def test_list_evaluations_says_what_each_covers(server):
    spec = {
        "inputs": {"primary": {"dataset": "public.usgs"},
                   "secondary": [{"dataset": "public.nwm31_short_range"}]},
        "pair": {"relation": "public.usgs_nwm31"},
        "fields": [{"name": "lead_time_bin", "fn": "lead_time_bins", "width": "PT6H"}],
        "aggregate": [{"group_by": ["primary_series_key", "lead_time_bin"],
                       "metrics": ["kge", {"name": "median", "of": "kge"}]}],
    }  # fmt: skip
    call(server, "save_evaluation", project="flood", evaluation="sr", spec=spec)
    call(server, "save_evaluation", project="flood", evaluation="other", spec=SPEC)
    found = call(server, "list_evaluations", project="flood", dataset="nwm31_short_range")
    assert found["evaluations"] == [{
        "evaluation": "sr", "version": 1, "primary": "public.usgs",
        "secondary": ["public.nwm31_short_range"], "pair": "public.usgs_nwm31",
        "fields": ["lead_time_bin"],
        "stages": [{"group_by": ["primary_series_key", "lead_time_bin"],
                    "metrics": ["kge", "median(kge)"]}],
        "last_run": None,
    }]  # fmt: skip
    assert len(call(server, "list_evaluations", project="flood")["evaluations"]) == 2


def test_run_status_leaves_out_input_snapshots(server, api):
    call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    run = call(server, "start_run", project="flood", evaluation="kge")
    api.runs[run["id"]].update(
        status="succeeded",
        result={"rows": 7053, "input_states": {f"2001-{m:02d}": m for m in range(1, 13)}},
    )
    status = call(server, "run_status", project="flood", run_id=run["id"])
    assert status["result"] == {"rows": 7053}


def test_long_log_lines_are_clipped():
    from teehr.mcp_server import LOG_LINE_CHARS, _clipped

    assert _clipped("short") == "short"
    long = _clipped("x" * (LOG_LINE_CHARS + 50))
    assert long.endswith("… (50 more characters)") and len(long) < LOG_LINE_CHARS + 30


def test_runs_across_projects(server, api):
    call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    run = call(server, "start_run", project="flood", evaluation="kge")
    api.runs[run["id"]]["status"] = "failed"
    found = call(server, "list_runs", status="failed")["runs"]
    assert [(r["id"], r["project"]) for r in found] == [(run["id"], "flood")]


def test_metrics_short_unless_named(server):
    short = call(server, "list_metrics")["metrics"]
    assert short[0] == {"name": "kling_gupta_efficiency", "aliases": ["kge"],
                        "family": "efficiency"}  # fmt: skip
    named = call(server, "list_metrics", names=["kge", "nope"])
    assert [m["name"] for m in named["metrics"]] == ["kling_gupta_efficiency"]
    assert named["metrics"][0]["description"] and named["unknown"] == ["nope"]


def test_unasked_reads_leave_out_geometry(server):
    page = call(server, "read_rows", dataset="gauges", limit=1)
    assert page["left_out"]["binary"] == ["geometry"]
    assert not any(c.startswith("geometry") for c in page["columns"])


def test_results_sorted_naturally(server, api):
    call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    run = call(server, "start_run", project="flood", evaluation="kge")
    api.runs[run["id"]].update(status="succeeded")
    top = call(server, "get_results", project="flood", run_id=run["id"],
               columns=["primary_series_key", "kge"], sort=["-kge"], limit=2)  # fmt: skip
    assert [r[0] for r in top["rows"]] == ["usgs-249", "usgs-248"] and top["more"]
    bad = call(server, "get_results", project="flood", run_id=run["id"], sort=["nope"])
    assert "can't sort" in bad["problem"]


def test_natural_order():
    from teehr.mcp_server import _natural

    bins = ["(10h,11h]", "(all)", "(2h,3h]", None, "(0h,1h]"]
    assert sorted(bins, key=_natural) == ["(0h,1h]", "(2h,3h]", "(10h,11h]", "(all)", None]


def test_stage_levels():
    from teehr.mcp_server import _stage_summary

    rolled = _stage_summary({"group_by": ["primary_series_key"], "metrics": ["kge"],
                             "rollup": ["water_year", "quarter"]})  # fmt: skip
    assert rolled == {"levels": {
        "quarter": ["primary_series_key", "water_year", "quarter"],
        "water_year": ["primary_series_key", "water_year"],
        "all": ["primary_series_key"],
    }, "metrics": ["kge"]}  # fmt: skip
    sets = _stage_summary({"group_by": ["s"], "grouping_sets": [["lead"], []]})
    assert sets["levels"] == {"lead": ["s", "lead"], "all": ["s"]}
    assert _stage_summary({"group_by": ["s"]}) == {"group_by": ["s"], "metrics": []}


def test_my_runs_and_quiet_polling(server, api):
    call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    mine = call(server, "start_run", project="flood", evaluation="kge")
    theirs = call(server, "start_run", project="flood", evaluation="kge")
    api.runs[mine["id"]].update(created_by="sub-alice", created_by_name="Alice")
    api.runs[theirs["id"]].update(created_by="sub-bob", created_by_name="Bob")
    found = call(server, "list_runs", mine=True)["runs"]
    assert [(r["id"], r["created_by_name"]) for r in found] == [(mine["id"], "Alice")]
    quiet = call(server, "run_status", project="flood", run_id=mine["id"], log_lines=0)
    assert quiet["log"] == [] and quiet["status"] == "running"


def test_saves_answer_briefly(server):
    saved = call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    assert saved == {"slug": "kge", "version": 1, "changed": True, "warnings": []}
    dash = call(server, "save_dashboard", project="flood", dashboard="d",
                spec={"title": "T", "panels": []})  # fmt: skip
    assert "spec" not in dash and dash["name"] == "d"


def test_copy_evaluation_narrowed(server, api):
    spec = {"inputs": {"primary": {"dataset": "public.usgs", "filter": "value > 0"},
                       "secondary": [{"dataset": "public.a"}, {"dataset": "public.b"}]},
            "pair": {"relation": "public.gauges"}, "metrics": ["kge"]}  # fmt: skip
    call(server, "save_evaluation", project="flood", evaluation="shared", spec=spec)
    copied = call(server, "copy_evaluation", from_project="flood", evaluation="shared",
                  to_project="flood", name="mine", gages=["usgs-1"], secondary=["a"])  # fmt: skip
    assert copied["copied_from"] == "flood.shared" and copied["version"] == 1
    assert api.distinct_asked["filter"] == "left_key IN ('usgs-1')"
    saved = api.evaluations["mine"][-1]
    assert saved["name"] == "mine"
    assert saved["inputs"]["primary"]["filter"] == "(value > 0) AND (series_key IN ('usgs-1'))"
    # The fake crosswalk answers its distinct values: the first column's are the pairs.
    assert saved["inputs"]["secondary"] == [
        {"dataset": "public.a", "filter": "series_key IN ('ME')"}
    ]
    assert api.evaluations["shared"][-1]["inputs"]["secondary"][1] == {"dataset": "public.b"}
    none = call(server, "copy_evaluation", from_project="flood", evaluation="shared",
                to_project="flood", name="x", secondary=["zzz"])  # fmt: skip
    assert "none of ['zzz']" in none["problem"]
    refused = call(server, "copy_evaluation", from_project="flood", evaluation="shared",
                   to_project="platform", name="x")  # fmt: skip
    assert "system project" in refused["problem"]


def test_run_status_waits_for_the_end(server, api, monkeypatch):
    monkeypatch.setattr("teehr.mcp_server.WAIT_POLL_SECONDS", 0)
    call(server, "save_evaluation", project="flood", evaluation="kge", spec=SPEC)
    run = call(server, "start_run", project="flood", evaluation="kge")
    done = call(server, "run_status", project="flood", run_id=run["id"],
                wait_seconds=30, log_lines=0)  # fmt: skip
    assert done["status"] == "succeeded" and done["result"] == {"rows": 7053, "mode": "full"}
