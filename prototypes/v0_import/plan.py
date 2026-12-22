"""Prototype: propose how a local TEEHR v0 evaluation maps to a v1 project. Read-only."""
import sys, re, shutil, sqlite3, pathlib, collections
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog

VAR = {"streamflow": "streamflow", "stage": "stage", "rainfall": "precipitation",
       "precipitation": "precipitation", "temperature": "air_temperature"}
#: v0 interval -> v1 period, for aggregated statistics (mean/sum/min/max). Unreviewed guesses.
PERIOD = {"hourly": "hour_ending", "daily": "day_starting", "none": "instant", "6hr": "instant"}
STAT = {"inst": "inst", "mean": "mean", "sum": "sum", "min": "min", "max": "max"}
UNITS = {"m^3/s": "m3/s", "ft^3/s": "ft3/s", "cms": "m3/s", "cfs": "ft3/s", "m": "m", "ft": "ft",
         "mm": "mm", "in": "in", "K": "K", "km^2": "km2"}
PUBLIC_PREFIXES = ("nwm30_", "nwm31_", "nwm22_", "nwm21_", "nwm20_", "nrds", "nwpsrfc")
PUBLIC_USGS = {"usgs_observations": "usgs_inst_streamflow"}

def open_catalog(src, work):
    work.mkdir(parents=True, exist_ok=True); db = work / "c.db"
    shutil.copy(src / "local" / "local_catalog.db", db)
    loc = sqlite3.connect(db).execute("select metadata_location from iceberg_tables limit 1").fetchone()[0]
    old = re.sub(r"^file:", "", loc).split("/local/")[0] + "/local"
    return SqlCatalog("local", uri=f"sqlite:///{db}", warehouse=f"file://{src}/local",
                      **{"py-io-impl": "remapio.RemapFileIO", "remap.from": old, "remap.to": str(src / "local")})

def read(cat, name, cols=None):
    try:
        t = cat.load_table(("teehr", name))
    except Exception:
        return None
    have = [f.name for f in t.schema().fields]
    return t.scan(selected_fields=tuple(c for c in (cols or have) if c in have)).to_arrow()

def variable(v0):
    m = re.fullmatch(r"([a-z]+)_([a-z0-9]+)_([a-z]+)", v0)
    if not m:
        return None, f"variable '{v0}': not <var>_<interval>_<stat>"
    var, per, st = VAR.get(m[1]), PERIOD.get(m[2]), STAT.get(m[3])
    if st == "inst":
        per = "instant"  # an instant value's interval is the series' resolution, not a period
    if None in (var, per, st):
        return None, f"variable '{v0}': no v1 match for {[x for x, y in ((m[1], var), (m[2], per), (m[3], st)) if y is None]}"
    return (var, per, st), None

def native(key):
    m = re.fullmatch(r"([a-z0-9]+)-(.+)", key.lower())
    if not m:
        return key.lower(), None
    return (key.lower() if m[1] == "usgs" else m[2]), m[1]

def plan(src):
    src = src.resolve(); cat = open_catalog(src, WORK / src.name)
    tables = {t[1] for t in cat.list_tables("teehr")}
    core = {"units", "variables", "configurations", "attributes", "locations", "location_attributes",
            "location_crosswalks", "primary_timeseries", "secondary_timeseries"}
    out, needs = [], []
    groups = collections.Counter()
    for role_tbl in ("primary_timeseries", "secondary_timeseries"):
        a = read(cat, role_tbl, ["configuration_name", "variable_name", "unit_name", "reference_time", "location_id", "member"])
        if a is None or a.num_rows == 0:
            continue
        df = a.to_pandas()
        for (cfg, var, unit), g in df.groupby(["configuration_name", "variable_name", "unit_name"]):
            role = "observed" if role_tbl == "primary_timeseries" else ("forecast" if g.reference_time.notna().any() else "simulated")
            vps, err = variable(var)
            if err: needs.append(f"{cfg}: {err}")
            u = UNITS.get(unit)
            if not u: needs.append(f"{cfg}: unit '{unit}' has no v1 alias")
            prefixes = {native(k)[1] for k in g.location_id.unique()}
            public = PUBLIC_USGS.get(cfg) or (cfg if cfg.startswith(PUBLIC_PREFIXES) else None)
            members = "member" in g and g.member.notna().any()
            name = re.sub(r"[^a-z0-9_]", "_", cfg.lower())
            if not re.match(r"[a-z]", name): name = "d_" + name
            action = f"REFERENCE public.{public}" if public else f"UPLOAD as {name}"
            out.append(f"  {role:9s} {cfg} [{var}, {unit}] rows={len(g)} series={g.location_id.nunique()} "
                       f"keys={sorted(p or '-' for p in prefixes)}{' members' if members else ''}\n"
                       f"            -> {action}  ({'/'.join(vps) if vps else '?'}, {u or '?'})")
    loc = read(cat, "locations", ["id", "geometry"])
    la = read(cat, "location_attributes", ["attribute_name"])
    xw = read(cat, "location_crosswalks", ["primary_location_id", "secondary_location_id"])
    if loc is not None:
        nogeom = pc.sum(pc.is_null(loc["geometry"])).as_py() or 0
        nattr = len(set(la.column("attribute_name").to_pylist())) if la is not None else 0
        out.append(f"  layer     locations={loc.num_rows} attributes={nattr} missing_geometry={nogeom}")
        if nogeom: needs.append(f"locations: {nogeom} without geometry (v1 layers require it)")
    if xw is not None:
        sp = collections.Counter(native(k)[1] or "-" for k in xw.column("secondary_location_id").to_pylist())
        out.append(f"  crosswalk rows={xw.num_rows} by secondary key space={dict(sp)}")
    extra = sorted(tables - core)
    if extra: out.append(f"  NOT IMPORTED (no v1 home; rebuild as evaluation specs): {extra}")
    print(f"== {src.name}")
    print("\n".join(out))
    for n in sorted(set(needs)): print(f"  NEEDS USER: {n}")

WORK = pathlib.Path(sys.argv[1])
for p in sys.argv[2:]:
    try:
        plan(pathlib.Path(p))
    except Exception as e:
        print(f"== {pathlib.Path(p).name}\n  FAILED: {type(e).__name__}: {str(e)[:200]}")
