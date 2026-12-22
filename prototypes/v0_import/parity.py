import sys, pathlib, shutil, json
import pyarrow.compute as pc
from pyiceberg.catalog.sql import SqlCatalog
src = pathlib.Path(sys.argv[1]).resolve(); work = pathlib.Path(sys.argv[2]); work.mkdir(parents=True, exist_ok=True)
db = work / "c.db"; shutil.copy(src / "local" / "local_catalog.db", db)
cat = SqlCatalog("local", uri=f"sqlite:///{db}", warehouse=f"file://{src}/local")
out = {}
for t in ["primary_timeseries", "secondary_timeseries"]:
    tbl = cat.load_table(("teehr", t)); a = tbl.scan().to_arrow()
    deletes = sum(len(task.delete_files) for task in tbl.scan().plan_files())
    out[t] = [a.num_rows, float(pc.sum(pc.cast(a["value"], "float64")).as_py()), f"snaps={len(tbl.snapshots())} deletes={deletes}"]
print("PYICEBERG", json.dumps(out))
