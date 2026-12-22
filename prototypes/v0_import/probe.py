import sys, shutil, pathlib, sqlite3, re
from pyiceberg.catalog.sql import SqlCatalog
src = pathlib.Path(sys.argv[1]).resolve(); work = pathlib.Path(sys.argv[2]); work.mkdir(parents=True, exist_ok=True)
db = work / "local_catalog.db"; shutil.copy(src / "local" / "local_catalog.db", db)
loc = sqlite3.connect(db).execute("select metadata_location from iceberg_tables limit 1").fetchone()[0]
old = re.sub(r"^file:", "", loc).split("/local/")[0] + "/local"
new = str(src / "local")
print("remap", old, "->", new)
cat = SqlCatalog("local", uri=f"sqlite:///{db}", warehouse=f"file://{new}",
                 **{"py-io-impl": "remapio.RemapFileIO", "remap.from": old, "remap.to": new})
for ns in cat.list_namespaces():
    for t in cat.list_tables(ns):
        try:
            n = cat.load_table(t).scan().to_arrow().num_rows; print(f"OK   {'.'.join(t):40s} rows={n}")
        except Exception as e:
            print(f"FAIL {'.'.join(t):40s} {type(e).__name__}: {str(e)[:160]}")
