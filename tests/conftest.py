"""A fake TEEHR Cloud API (the control plane's token and project routes), and the
CLI pointed at it with its config in a temporary directory."""

import json
import struct
import uuid
from typing import ClassVar

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pytest

API = "https://cp.test"


class FakeAPI:
    def __init__(self):
        self.tokens: dict[str, dict] = {}  # secret -> token record
        self.approved = False
        self.auto_approve = True  # the user approves after the first poll
        self.polls = 0
        self.started: list[dict] = []
        self.uploads: dict[str, dict] = {}
        self.staged: dict[str, bytes] = {}
        self.ingested: list[dict] = []
        self.evaluations: dict[str, list[dict]] = {}  # slug -> versions' specs
        self.sent: list[tuple[str, str, object]] = []  # (method, path, body) of admin calls
        self.members = [{"subject": "sub-bob", "username": "bob", "role": "read",
                         "added_by": "alice", "added_at": "2026-11-19T00:00:00Z"}]  # fmt: skip
        self.runs: dict[str, dict] = {}
        self.dashboards: dict[str, dict] = {}
        self.builds = []

    def _me(self, request):
        auth = request.headers.get("Authorization", "")
        record = self.tokens.get(auth.removeprefix("Bearer "))
        if record is None or record["revoked_at"]:
            return None
        return record

    def handle(self, request: httpx.Request) -> httpx.Response:
        path, method = request.url.path, request.method
        if request.url.host == "staging.test":  # presigned: no API token
            assert "Authorization" not in request.headers
            self.staged[path] = request.read()
            return httpx.Response(200)
        if (method, path) == ("GET", "/openapi.json"):  # public, like the API's
            return httpx.Response(200, json=self.OPENAPI)
        if (method, path) == ("POST", "/v1/tokens/device"):
            self.started.append(json.loads(request.content))
            return httpx.Response(200, json={
                "user_code": "ABCD-EFGH", "verification_uri": f"{API}/device",
                "verification_uri_complete": f"{API}/device?user_code=ABCD-EFGH",
                "interval": 5, "expires_in": 600, "poll": "sealed-handle",
            })  # fmt: skip
        if (method, path) == ("POST", "/v1/tokens/device/poll"):
            self.polls += 1
            if self.auto_approve and self.polls >= 2:
                self.approved = True
            if json.loads(request.content)["poll"] != "sealed-handle":
                return httpx.Response(400, json={"detail": "not a sign-in we started"})
            if not self.approved:
                return httpx.Response(202, json={"status": "pending", "slow_down": False})
            asked = self.started[-1]
            secret = f"tpat_{uuid.uuid4().hex}"
            record = {
                "id": str(uuid.uuid4()), "name": asked["name"], "username": "alice",
                "hint": secret[:9], "scopes": asked.get("scopes", ["read", "write"]),
                "projects": asked.get("projects"), "created_at": "2026-11-19T00:00:00Z",
                "expires_at": "2027-02-17T00:00:00Z", "last_used_at": None,
                "revoked_at": None,
            }  # fmt: skip
            self.tokens[secret] = record
            return httpx.Response(200, json={**record, "current": False, "token": secret})
        me = self._me(request)
        if me is None:
            return httpx.Response(
                401, json={"title": "Unauthorized", "status": 401, "detail": "Invalid token"}
            )
        if (method, path) == ("GET", "/v1/tokens"):
            return httpx.Response(200, json=[
                {**t, "current": t["id"] == me["id"]} for t in self.tokens.values()
            ])  # fmt: skip
        if method == "DELETE" and path.startswith("/v1/tokens/"):
            token_id = path.rsplit("/", 1)[1]
            for t in self.tokens.values():
                if t["id"] == token_id:
                    t["revoked_at"] = "2026-11-19T01:00:00Z"
                    return httpx.Response(204)
            return httpx.Response(404, json={"detail": "No such token"})
        if (method, path) == ("GET", "/v1/me") and not getattr(self, "no_me", False):
            return httpx.Response(200, json={
                "subject": "sub-alice", "username": "alice",
                "platform": {"admin": False, "viewer": False, "can_create_projects": True},
                "projects": [{"project": "flood", "role": "admin"}],
                "token": {**me, "id": me["id"]},
            })  # fmt: skip
        admin = self._admin(request, method, path)
        if admin is not None:
            return admin
        if path.startswith("/v1/projects/flood/dashboards"):
            return self._dashboards(request, method, path.removeprefix("/v1/projects/flood"))
        if "/datasets" in path:
            return self._datasets(request, method, path)
        if path.startswith(("/v1/projects/flood/evaluations", "/v1/projects/flood/runs")):
            return self._evaluations(request, method, path.removeprefix("/v1/projects/flood"))
        if path.startswith("/v1/projects/flood/uploads"):
            return self._uploads(request, method, path.removeprefix("/v1/projects/flood/uploads"))
        if (method, path) == ("GET", "/v1/projects"):
            return httpx.Response(200, json=[
                {"name": "flood", "my_role": "admin", "status": "ready", "description": "x"}
            ])  # fmt: skip
        return httpx.Response(404, json={"detail": f"no route {method} {path}"})

    def _uploads(self, request, method, rest):
        if (method, rest) == ("POST", ""):
            body = json.loads(request.content)
            upload_id = str(uuid.uuid4())
            self.uploads[upload_id] = {
                "id": upload_id, "filename": body["filename"], "kind": body["kind"],
                "status": "awaiting_file", "rows_done": 0, "preview": None, "result": None,
                "problems": None, "error": None, "created_at": "2026-11-19T00:00:00Z",
            }  # fmt: skip
            return httpx.Response(201, json={
                **self.uploads[upload_id], "upload_url": f"https://staging.test/put/{upload_id}"
            })  # fmt: skip
        if (method, rest) == ("GET", ""):
            return httpx.Response(200, json=list(self.uploads.values()))
        upload_id, _, action = rest.strip("/").partition("/")
        if (method, action) == ("GET", "logs"):
            return httpx.Response(200, json=self._log_page(request))
        upload = self.uploads.get(upload_id)
        if upload is None:
            return httpx.Response(404, json={"detail": "No such upload"})
        if (method, action) == ("POST", "inspect"):
            assert f"/put/{upload_id}" in self.staged, "inspected before the file was sent"
            upload["status"] = "inspected"
            upload["preview"] = {
                "rows": 3, "columns": [], "sample": [],
                "mapping": {"series_key": "site_no", "value_time": "datetime", "value": None},
                "dataset": {"name": "obs"}, "notes": ["quality: qualifiers"],
                "needed": ["mapping.value", "mapping.timezone", "dataset.role"],
            }  # fmt: skip
            return httpx.Response(200, json=upload)
        if (method, action) == ("POST", "ingest"):
            body = json.loads(request.content)
            self.ingested.append(body)
            upload["status"], upload["polls"] = "queued", 0
            return httpx.Response(202, json=upload)
        if (method, action) == ("GET", ""):
            if upload["status"] in ("queued", "running"):
                upload["polls"] += 1
                upload["status"] = "running" if upload["polls"] < 2 else "succeeded"
                upload["rows_done"] = 3 if upload["status"] == "succeeded" else 1
                if upload["status"] == "succeeded":
                    upload["result"] = {"dataset": "obs", "rows": 3}
            return httpx.Response(200, json=upload)
        if (method, action) == ("POST", "cancel"):
            upload["status"] = "cancelled"
            return httpx.Response(200, json=upload)
        if (method, action) == ("DELETE", ""):
            del self.uploads[upload_id]
            return httpx.Response(204)
        return httpx.Response(404, json={"detail": f"no route {method} {rest}"})

    PLAN: ClassVar[dict] = {
        "unit": "m3/s",
        "inputs": [
            {"dataset": "public.usgs", "side": "primary", "role": "observed",
             "variable": "streamflow", "unit": "m3/s", "period": None},
            {"dataset": "public.nwm", "side": "secondary", "role": "simulated",
             "variable": "streamflow", "unit": "m3/s", "period": None},
        ],
        "relation": {"dataset": "public.usgs_nwm", "reversed": False},
        "stages": [{"group_by": ["primary_series_key"], "columns": ["kge"]}],
    }  # fmt: skip

    def _evaluations(self, request, method, path):
        parts = path.strip("/").split("/")  # evaluations/<slug>[/runs] or runs/<id>[/cancel]
        if parts == ["runs", "plan"] and method == "POST":
            spec = json.loads(request.content)
            if "inputs" not in spec:
                return httpx.Response(422, json={
                    "detail": "inputs: Field required",
                    "errors": [{"loc": ["body", "inputs"], "msg": "Field required"}],
                })  # fmt: skip
            return httpx.Response(200, json=self.PLAN)
        if parts == ["runs"] and method == "GET":
            self.runs_asked = request.url.params
            states = request.url.params.get_list("status")
            return httpx.Response(200, json=[r for r in self.runs.values()
                                             if not states or r["status"] in states])  # fmt: skip
        if parts == ["evaluations"] and method == "GET":
            return httpx.Response(200, json=[
                {"slug": k, "version": len(v), "updated_at": "2026-11-19T00:00:00Z",
                 "created_by": "alice"} for k, v in self.evaluations.items()
            ])  # fmt: skip
        if parts[0] == "evaluations" and len(parts) == 2:
            slug = parts[1]
            versions = self.evaluations.get(slug)
            if method == "PUT":
                spec = json.loads(request.content)
                versions = self.evaluations.setdefault(slug, [])
                changed = not versions or versions[-1] != spec
                if changed:
                    versions.append(spec)
                return httpx.Response(201 if len(versions) == 1 and changed else 200, json={
                    "slug": slug, "version": len(versions), "spec": versions[-1],
                    "versions": [], "created_by": "alice", "created_at": "x",
                    "changed": changed, "plan": self.PLAN,
                })  # fmt: skip
            if versions is None:
                return httpx.Response(404, json={"detail": "No such evaluation"})
            if method == "GET":
                return httpx.Response(200, json={
                    "slug": slug, "version": len(versions), "spec": versions[-1],
                    "versions": [{"version": n + 1} for n in range(len(versions))],
                })  # fmt: skip
            if method == "DELETE":
                del self.evaluations[slug]
                return httpx.Response(204)
        if parts[0] == "evaluations" and parts[2:] == ["runs"]:
            slug = parts[1]
            if method == "POST":
                body = json.loads(request.content)
                run_id = str(uuid.uuid4())
                self.runs[run_id] = {
                    "id": run_id, "evaluation": slug, "version": body.get("version", 1),
                    "status": "queued", "results_dataset": f"results_{slug}_v1",
                    "result": None, "error": None, "full": body["full"], "polls": 0,
                    "created_at": "x", "finished_at": None,
                }  # fmt: skip
                return httpx.Response(202, json=self.runs[run_id])
            return httpx.Response(200, json=[r for r in self.runs.values()
                                             if r["evaluation"] == slug])  # fmt: skip
        if parts[0] == "runs" and parts[2:] == ["logs"]:
            return httpx.Response(200, json=self._log_page(request))
        if parts[0] == "runs" and len(parts) >= 2:
            run = self.runs.get(parts[1])
            if run is None:
                return httpx.Response(404, json={"detail": "No such run"})
            if parts[2:] == ["results", "distinct"]:
                self.distinct_asked = dict(request.url.params)
                return httpx.Response(200, json={
                    "columns": ["primary_series_key"], "values": [["usgs-000"], ["usgs-001"]],
                    "counts": [2, 1], "snapshot_id": 7,
                })  # fmt: skip
            if parts[2:] == ["results"]:
                if run["status"] != "succeeded":
                    return httpx.Response(409, json={"detail": f"The run is {run['status']}"})
                # The version's table holds every run's rows; this route reads one run's.
                mine = self.RESULTS.append_column(
                    "run_id", pa.array([run["id"]] * self.RESULTS.num_rows)
                )
                self.geometry_asked = request.url.params.get("geometry")
                if "geo+json" in request.headers.get("Accept", ""):
                    return httpx.Response(200, json={"type": "FeatureCollection", "features": [
                        {"type": "Feature", "properties": r,
                         "geometry": {"type": "Point", "coordinates": [0, i]}}
                        for i, r in enumerate(mine.to_pylist()[:3])
                    ]})  # fmt: skip
                other = mine.set_column(
                    2, "run_id", pa.array(["another-run"] * self.RESULTS.num_rows)
                )
                if self.geometry_asked != "false":  # output.geometry: a place per row
                    point = bytes.fromhex("0101000000" + "00" * 16)  # WKB POINT (0 0)
                    mine = mine.append_column("geometry", pa.array([point] * mine.num_rows))
                    other = other.append_column("geometry", pa.array([point] * other.num_rows))
                self.results_reads = getattr(self, "results_reads", 0) + 1
                return self._arrow_page(request, pa.concat_tables([mine, other]).filter(
                    pc.equal(pa.concat_tables([mine, other])["run_id"], run["id"])
                ))  # fmt: skip
            if parts[2:] == ["cancel"]:
                run["status"] = "cancelled"
                return httpx.Response(200, json=run)
            if run["status"] in ("queued", "running"):
                run["polls"] += 1
                run["status"] = "running" if run["polls"] < 2 else "succeeded"
                if run["status"] == "succeeded":
                    run["result"] = {"rows": 7053, "mode": "full"}
            return httpx.Response(200, json=run)
        return httpx.Response(404, json={"detail": f"no route {method} {path}"})

    def _dashboards(self, request, method, path):
        parts = path.strip("/").split("/")  # dashboards[/<name>]
        if parts == ["dashboards"]:
            return httpx.Response(200, json=[
                {k: v for k, v in d.items() if k not in ("spec", "sources")}
                for d in self.dashboards.values()
            ])  # fmt: skip
        name = parts[1]
        if (method, name) == ("POST", "validate"):
            spec = json.loads(request.content)
            ok = "title" in spec
            return httpx.Response(200, json={
                "valid": ok, "errors": [] if ok else [{"loc": ["title"], "msg": "Field required"}],
                "warnings": [], "sources": [],
            })  # fmt: skip
        found = self.dashboards.get(name)
        if method == "PUT":
            spec = json.loads(request.content)
            if "title" not in spec:
                return httpx.Response(422, json={
                    "detail": "2 problems",
                    "errors": [{"loc": ["body", "title"], "msg": "Field required"},
                               {"loc": ["body", "panels", 0, "source", "evaluation"],
                                "msg": "no evaluation 'nope' in flood"}],
                })  # fmt: skip
            version = (found["version"] + (found["spec"] != spec)) if found else 1
            evaluations = sorted({p["source"]["evaluation"] for p in spec.get("panels", [])
                                  if p.get("source", {}).get("evaluation")})  # fmt: skip
            self.dashboards[name] = {
                "name": name, "title": spec["title"], "version": version, "spec": spec,
                "evaluations": evaluations, "created_by": "alice", "created_at": "x",
                "updated_by": "alice", "updated_by_name": "Alice", "updated_at": "x",
                "sources": [{"evaluation": e, "evaluation_version": 2, "run_id": "run-1",
                             "run_version": 1, "finished_at": "x"} for e in evaluations],
            }  # fmt: skip
            return httpx.Response(200, json=self.dashboards[name])
        if found is None:
            return httpx.Response(404, json={"detail": f"No dashboard '{name}'"})
        if method == "DELETE":
            del self.dashboards[name]
            return httpx.Response(204)
        return httpx.Response(200, json=found)

    #: Enough of the API's OpenAPI document for schemas: a spec that refers to others.
    OPENAPI: ClassVar[dict] = {"components": {"schemas": {
        "EvaluationSpec": {"title": "EvaluationSpec", "type": "object", "properties": {
            "inputs": {"$ref": "#/components/schemas/Inputs"}}},
        "Inputs": {"type": "object", "properties": {
            "primary": {"$ref": "#/components/schemas/Input"},
            "secondary": {"type": "array", "items": {"$ref": "#/components/schemas/Input"}}}},
        "Input": {"type": "object", "properties": {"dataset": {"type": "string"}}},
        "DashboardSpec": {"title": "DashboardSpec", "type": "object"},
        "Unrelated": {"type": "string"},
    }}}  # fmt: skip

    #: results_kge_v1 in flood: 250 rows, served in pages.
    RESULTS: ClassVar[pa.Table] = pa.table({
        "primary_series_key": [f"usgs-{i:03d}" for i in range(250)],
        "kge": [i / 250 for i in range(250)],
    })  # fmt: skip

    #: A layer: WKB points with their bounds, as the API serves them.
    GAUGES = pa.table({
        "location_key": ["usgs-01010000", "usgs-01010070"],
        "geometry": pa.array([struct.pack("<BIdd", 1, 1, -69.7156, 46.7006),
                              struct.pack("<BIdd", 1, 1, -69.7517, 46.8939)], pa.binary()),
        "bbox_xmin": [-69.7156, -69.7517], "bbox_ymin": [46.7006, 46.8939],
        "bbox_xmax": [-69.7156, -69.7517], "bbox_ymax": [46.7006, 46.8939],
    })  # fmt: skip

    def _datasets(self, request, method, path):
        project, _, rest = path.removeprefix("/v1/projects/").partition("/datasets")
        if rest == "":
            return httpx.Response(200, json=[
                {"name": "results_kge_v1", "kind": "table", "description": "results",
                 "created_at": "2026-11-19T00:00:00Z"}
            ])  # fmt: skip
        name, _, action = rest.strip("/").partition("/")
        if (project, name, action) == ("public", "gauges", "distinct"):
            self.distinct_asked = dict(request.url.params)
            return httpx.Response(200, json={
                "columns": ["state", "huc2"], "values": [["ME", "01"], ["ME", None]],
                "counts": [5, 1], "snapshot_id": 3,
            })  # fmt: skip
        if (project, name, action) == ("public", "gauges", "coverage"):
            return httpx.Response(200, json={
                "snapshot_id": 3, "updated_at": "2026-12-01T00:00:00Z", "rows": 1200,
                "files": 4, "bytes": 52000,
                "time_ranges": {"value_time": {"first": "2025-01-01T00:00:00Z",
                                               "last": "2025-02-28T23:00:00Z"}},
                "partitions": [{"partition": "2025-01", "rows": 700},
                               {"partition": "2025-02", "rows": 500}],
            })  # fmt: skip
        if (project, name, action) == ("public", "gauges", "inventory") and method == "PUT":
            return httpx.Response(200, json={
                "name": "gauges_inventory", "kind": "inventory", "table": "public.gauges_inv",
                "description": "Series inventory of gauges",
            })  # fmt: skip
        if (project, name, action) == ("public", "gauges", "data"):
            return self._arrow_page(request, self.GAUGES)
        if (project, name) == ("public", "gauges") and action in ("", "tiles", "tiles.pmtiles"):
            return self._tiles(request, method, action)
        if name != "results_kge_v1" or project != "flood":
            return httpx.Response(404, json={"detail": f"No dataset '{name}'"})
        if action == "":
            return httpx.Response(200, json={
                "name": name, "kind": "table", "description": "results",
                "table": "flood.results_kge_v1", "key_columns": None,
                "columns": [{"name": "primary_series_key", "type": "string"},
                            {"name": "kge", "type": "float64"}],
            })  # fmt: skip
        return self._arrow_page(request, self.RESULTS)

    #: The gauges layer's table snapshot and tiles archive (its builds: self.builds).
    snapshot = 3
    ARCHIVE = b"PMTiles" + bytes(range(256)) * 4096
    can_build = True

    def _tiles(self, request, method, action):
        """A layer's tiles (ADR-0026): a build goes queued, running, succeeded by poll."""
        built = [b for b in self.builds if b["status"] == "succeeded"]
        if action == "":
            tiles = built and {"snapshot_id": built[-1]["snapshot_id"], "features": 2,
                               "bytes": len(self.ARCHIVE), "built_at": "2026-12-07T00:00:00Z",
                               "kind": "point"}  # fmt: skip
            return httpx.Response(200, json={
                "name": "gauges", "kind": "layer", "table": "public.gauges",
                "key_columns": ["location_key"], "description": "gauges",
                "layer": {"source": "usgs", "tiles": tiles or None},
                "columns": [{"name": "location_key", "type": "string"}],
            })  # fmt: skip
        if action == "tiles.pmtiles":
            if not built:
                return httpx.Response(404, json={"detail": "'gauges' has no tiles yet"})
            return httpx.Response(200, content=self.ARCHIVE)
        if method == "PUT":
            if not self.can_build:
                return httpx.Response(403, json={
                    "detail": "Your access token doesn't carry your write role",
                    "code": "token_refresh_required",
                })  # fmt: skip
            force = request.url.params.get("force") == "true"
            if built and built[-1]["snapshot_id"] == self.snapshot and not force:
                return httpx.Response(200, json={**built[-1], "current": True})
            build = {"id": str(uuid.uuid4()), "status": "queued", "snapshot_id": None,
                     "features": None, "bytes": None, "error": None,
                     "created_at": "2026-12-07T00:00:00Z", "finished_at": None,
                     "current": None}  # fmt: skip
            self.builds.append(build)
            return httpx.Response(202, json=build)
        if not self.builds:
            return httpx.Response(404, json={"detail": "No tiles build yet"})
        build = self.builds[-1]
        if build["status"] == "queued":
            build["status"] = "running"
        elif build["status"] == "running":
            build.update(status="succeeded", snapshot_id=self.snapshot, features=2,
                         bytes=len(self.ARCHIVE), finished_at="2026-12-07T00:01:00Z")  # fmt: skip
        current = build["snapshot_id"] == self.snapshot if build["snapshot_id"] else None
        return httpx.Response(200, json={**build, "current": current})

    def _arrow_page(self, request, table):
        """A page of ``table`` in Arrow, as the API serves reads (small pages)."""
        assert request.headers["Accept"] == "application/vnd.apache.arrow.stream"
        params = request.url.params
        if params.get("filter"):
            key = params["filter"].split("'")[1]
            table = table.filter(pc.equal(table["primary_series_key"], key))
        if params.get("columns"):
            table = table.select(params["columns"].split(","))
        page = min(int(params.get("limit", 1000)), 100)  # small pages: exercise the cursor
        offset = int(params.get("cursor", 0))
        rows = table.slice(offset, page)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, rows.schema) as writer:
            writer.write_table(rows)
        headers = {}
        if offset + page < table.num_rows:
            headers["X-Next-Cursor"] = str(offset + page)
        if params.get("unit") and not getattr(self, "ignores_units", False):
            headers["X-Unit"] = params["unit"]  # (values left as they are: a fake)
        self.unit_asked = params.get("unit")
        self.reads = getattr(self, "reads", 0) + 1
        return httpx.Response(200, content=sink.getvalue().to_pybytes(), headers=headers)

    def _admin(self, request, method, path):
        """Projects, members, domains and dataset changes: recorded, answered plainly."""
        body = None
        if request.content:
            is_arrow = request.headers.get("Content-Type") == "application/vnd.apache.arrow.stream"
            body = (pa.ipc.open_stream(request.content).read_all() if is_arrow
                    else json.loads(request.content))  # fmt: skip
        project = {"name": "flood", "display_name": None, "description": "x", "kind": "tenant",
                   "status": "ready", "my_role": "admin", "storage_location": "s3://x",
                   "created_by": "alice", "created_at": "2026-11-19T00:00:00Z"}  # fmt: skip
        parts = path.strip("/").split("/")
        if (method, path) == ("POST", "/v1/projects"):
            self.sent.append((method, path, body))
            return httpx.Response(201, json={**project, **body})
        if (
            parts[:2] == ["v1", "projects"]
            and len(parts) == 3
            and method in ("GET", "PATCH", "DELETE")
        ):
            self.sent.append((method, path, body))
            if method == "DELETE":
                return httpx.Response(204)
            kind = "system" if parts[2] in ("public", "platform") else "tenant"
            return httpx.Response(
                200, json={**project, "name": parts[2], "kind": kind, **(body or {})}
            )
        if parts[3:] == ["provision"]:
            self.sent.append((method, path, body))
            return httpx.Response(200, json=project)
        if parts[3:4] == ["members"]:
            self.sent.append((method, path, body))
            if method == "GET":
                return httpx.Response(200, json=self.members)
            if method == "POST":
                member = {"subject": f"sub-{body['username']}", "added_by": "alice",
                          "added_at": "x", **body}  # fmt: skip
                self.members.append(member)
                return httpx.Response(201, json=member)
            subject = parts[4]
            member = next((m for m in self.members if m["subject"] == subject), None)
            if member is None:
                return httpx.Response(404, json={"detail": "Not a member"})
            if method == "PUT":
                member["role"] = body["role"]
                return httpx.Response(200, json=member)
            self.members.remove(member)
            return httpx.Response(204)
        if path == "/v1/domains/metrics":
            return httpx.Response(200, json=[
                {"name": "kling_gupta_efficiency", "aliases": ["kge"], "family": "efficiency",
                 "description": "Kling-Gupta efficiency", "parameters": ["sa", "sb", "sr"],
                 "required": [], "reads": [], "output": "float", "unit": "ratio",
                 "merges": True, "available": True, "note": None},
                {"name": "hits", "aliases": [], "family": "contingency",
                 "description": "Pairs where obs and pred are events", "parameters": ["threshold"],
                 "required": ["threshold"], "reads": [], "output": "int", "unit": "invariant",
                 "merges": True, "available": True, "note": None},
                {"name": "mean_absolute_scaled_error", "aliases": ["mase"], "family": "relative",
                 "description": "MASE", "parameters": ["scale"], "required": ["scale"],
                 "reads": [], "output": "float", "unit": "invariant", "merges": True,
                 "available": False, "note": "needs a derived dataset (#251)"},
            ])  # fmt: skip
        if parts[:2] == ["v1", "domains"]:
            self.sent.append((method, path, body))
            if method == "POST":
                return httpx.Response(201, json=body)
            public = {"symbol": "m3/s", "dimension": "volume_flow_rate", "to_si": 1.0,
                      "offset": 0.0, "description": None, "project": None,
                      "name": "streamflow", "canonical_unit": "m3/s"}  # fmt: skip
            return httpx.Response(200, json=[public])
        if parts[3:4] == ["datasets"] and (
            (method == "POST" and len(parts) == 4) or method in ("PATCH", "DELETE")
            or (method == "POST" and parts[5:] == ["data"]) or parts[5:] == ["writes"]
        ):  # fmt: skip
            self.sent.append((method, path, body))
            if method == "DELETE":
                return httpx.Response(204)
            if method == "PATCH":
                return httpx.Response(200, json={"name": parts[4], **body})
            if parts[5:] == ["data"]:
                return httpx.Response(201, json={
                    "id": "w1", "mode": request.url.params.get("mode", "upsert"), "filter": None,
                    "rows": body.num_rows, "snapshot_id": "1", "written_by": "alice",
                    "written_at": "x", "series_added": 0, "months": ["2026-01"], "notes": None,
                })  # fmt: skip
            if parts[5:] == ["writes"]:
                return httpx.Response(200, json=[{"written_at": "2026-11-19T00:00:00Z",
                                                  "written_by": "alice", "mode": "upsert",
                                                  "rows": 3, "months": ["2026-01"]}])  # fmt: skip
            return httpx.Response(201, json={"name": body["name"], "kind": body["type"],
                                             "table": f"flood.{body['name']}",
                                             "key_columns": None, "description": None})  # fmt: skip
        return None

    #: A log that grows: two lines, then (a poll later) a warning and the end.
    LOG: ClassVar[list[dict]] = [
        {"id": 1, "at": "2026-11-19T18:00:00.123Z", "level": "INFO", "pod": "run-0",
         "message": "planned public.usgs: 1 files"},
        {"id": 2, "at": "2026-11-19T18:00:01Z", "level": "INFO", "pod": "run-1",
         "message": "shard 1/2 (try 1): 10 series"},
        {"id": 3, "at": "2026-11-19T18:00:02Z", "level": "WARNING", "pod": "run-0",
         "message": "shard 2/2 (try 2): retried [after a lost pod]"},
    ]  # fmt: skip

    def _log_page(self, request):
        self.log_polls = getattr(self, "log_polls", 0) + 1
        after = int(request.url.params.get("after") or 0)
        visible = self.LOG if self.log_polls > 1 else self.LOG[:2]
        return {"lines": [line for line in visible if line["id"] > after],
                "ended": self.log_polls > 1}  # fmt: skip


@pytest.fixture
def api(monkeypatch, tmp_path):
    """The fake API; every client the SDK or CLI makes talks to it. Config goes
    to a temporary directory, and waiting is instant."""
    fake = FakeAPI()
    transport = httpx.MockTransport(fake.handle)
    real = httpx.Client

    def client(*args, **kwargs):
        kwargs.pop("verify", None)
        return real(*args, transport=transport, **kwargs)

    monkeypatch.setattr("teehr.client.httpx.Client", client)
    monkeypatch.setenv("TEEHR_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.delenv("TEEHR_API_URL", raising=False)
    monkeypatch.delenv("TEEHR_TOKEN", raising=False)

    monkeypatch.setattr("time.sleep", lambda seconds: None)  # waiting is instant
    # Plain, wide output wherever tests run (CI turns colours on).
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setenv("COLUMNS", "200")
    monkeypatch.delenv("FORCE_COLOR", raising=False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    from rich.console import Console

    from teehr import cli

    monkeypatch.setattr(cli, "console", Console(color_system=None, width=200))
    monkeypatch.setattr(cli, "notes", Console(stderr=True, color_system=None, width=200))
    monkeypatch.setattr("teehr.login.webbrowser.open", lambda url: True)
    return fake
