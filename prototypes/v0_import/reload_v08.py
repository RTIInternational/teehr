import sys, json
from pathlib import Path
import pandas as pd
import teehr
d = Path(sys.argv[1])
st = pd.read_parquet(d / "secondary_timeseries.parquet")
st.loc[st.location_id == st.location_id.iloc[0], "value"] *= 2
st.to_parquet(d / "secondary_modified.parquet")
ev = teehr.LocalReadWriteEvaluation(dir_path=d)
ev.secondary_timeseries.load_parquet(in_path=d / "secondary_modified.parquet")
ev.primary_timeseries.load_parquet(in_path=d / "primary_timeseries.parquet")
out = {}
for t in ["primary_timeseries", "secondary_timeseries"]:
    r = ev.spark.sql(f"select count(*) n, sum(value) s from local.teehr.{t}").collect()[0]
    out[t] = [r["n"], float(r["s"])]
print("SPARK", json.dumps(out))
ev.spark.stop()
