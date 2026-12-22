import sys, shutil
from pathlib import Path
import teehr
from teehr.example_data.setup_ensemble_example import setup_hefs_example
d = Path(sys.argv[1]); shutil.rmtree(d, ignore_errors=True)
setup_hefs_example(tmpdir=d)
ev = teehr.LocalReadWriteEvaluation(dir_path=d)
print("version:", (d / "local" / "version").read_text() if (d/"local"/"version").exists() else None)
jt = ev.joined_timeseries_view(add_attrs=True)
jt.write("joined_timeseries")
sdf = ev.primary_timeseries.to_sdf().groupBy("location_id").count()
ev._write.to_warehouse(source_data=sdf, table_name="my_obs_counts", write_mode="create_or_replace")
print([r for r in ev.spark.sql("SHOW TABLES IN local.teehr").collect()])
ev.spark.stop()
