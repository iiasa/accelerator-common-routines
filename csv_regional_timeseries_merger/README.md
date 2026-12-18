## Merges datasets of same dataset template type of regional timeseries dataset type.

### Output
All files must have the same columns in the same order (column names are compared
case-insensitively). The merged CSV is written to `/mnt/output/<merged_filename>.csv` and registered
as validated. A Parquet copy is written to `/mnt/output/<merged_filename>.csv.parquet` as a separate
job output; it is not registered with the merged file. Nothing is written when `MERGE_ONLY` is set.
