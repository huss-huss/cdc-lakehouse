"""Ad-hoc SQL on the lake. Each Delta table is a temp view <layer>_<table> (bronze_cdc_events).

docker compose run --rm spark /app/jobs/query.py "select * from bronze_cdc_events limit 5"
"""

import sys

from cdc_lakehouse.config import Settings
from cdc_lakehouse.streaming.spark import build_spark

s = Settings.from_env()
spark = build_spark("query", s)
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm
assert jvm is not None
fs = jvm.org.apache.hadoop.fs.Path(s.lake_root).getFileSystem(spark._jsc.hadoopConfiguration())
for layer in ("bronze", "silver", "gold", "quarantine", "meta"):
    layer_path = jvm.org.apache.hadoop.fs.Path(f"{s.lake_root}/{layer}")
    if not fs.exists(layer_path):
        continue
    for st in fs.listStatus(layer_path):
        name = st.getPath().getName()
        spark.read.format("delta").load(f"{s.lake_root}/{layer}/{name}").createOrReplaceTempView(
            f"{layer}_{name}"
        )
for q in sys.argv[1:]:
    spark.sql(q).show(50, truncate=False)
