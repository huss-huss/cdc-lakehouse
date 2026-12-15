"""Ad-hoc SQL on the lake. Each Delta table is a temp view <layer>_<table> (bronze_cdc_events).

docker compose run --rm spark /app/jobs/query.py "select * from bronze_cdc_events limit 5"
--json prints one JSON object per row instead of a table (used by the integration test).
"""

import sys

from cdc_lakehouse.config import Settings
from cdc_lakehouse.lake import lake_tables
from cdc_lakehouse.streaming.spark import build_spark

args = sys.argv[1:]
as_json = "--json" in args
s = Settings.from_env()
spark = build_spark("query", s)
spark.sparkContext.setLogLevel("ERROR")
for view, path in lake_tables(spark, s).items():
    spark.read.format("delta").load(path).createOrReplaceTempView(view)
for q in (a for a in args if a != "--json"):
    df = spark.sql(q)
    if as_json:
        for line in df.toJSON().collect():
            print(line)
    else:
        df.show(50, truncate=False)
