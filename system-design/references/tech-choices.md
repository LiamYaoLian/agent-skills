# Technology choices (rules of thumb)

## Batch compute over S3: ClickHouse vs Spark
ClickHouse reading S3 directly (`s3()` table function) is enough when one run:
- reads up to ~1 TB compressed;
- is a scan, filter, group-by or dedup that SQL can express, on one large table (joining a small table that fits in memory, e.g. ad metadata, is fine);
- finishes in minutes to ~30 min.

Switch to Spark when any of these holds:
- a run reads several TB or takes hours (Spark retries failed tasks; a failed ClickHouse query restarts from scratch);
- it joins two large tables (neither fits in memory, so the join must shuffle and spill to disk), or its dedup/sort state is far larger than cluster memory;
- it needs logic beyond SQL (Python/Scala UDFs, ML feature work);
- its output is a shared lake table (Iceberg/Delta) that other teams read.
