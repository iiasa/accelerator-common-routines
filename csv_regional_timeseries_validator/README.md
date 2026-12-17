## Regional Timeseries validator which validates csv regional timeseries dataset against dataset template
## WRT XET

### Output
The input CSV is never changed. It is registered as validated, with no supporting files. A sorted Parquet
copy of the validated rows is written to `/mnt/output/<name>.csv.parquet`, where it is collected
as job output. It is not written when `VERIFY_ONLY` is set.

With `OMIT_INVALID_ROWS` set, invalid rows are dropped instead of failing the validation. The valid
rows, cleaned the same way as the Parquet output, are written to `/mnt/output/<name>_valid_rows.csv`,
and that file is registered as validated instead of the input CSV.

### Case sensitivity
Column names are always case-insensitive. Values are case-insensitive too, unless their
dimension is listed in the optional `case_sensitive_dimensions` of `root_schema_declarations`:

```json
"root_schema_declarations": {
  "case_sensitive_dimensions": ["region", "units"]
}
```

- Listed dimensions must match the template exactly, and keep their case in the Parquet output.
- Other dimensions are written to the Parquet output with the template's spelling when the value is in the
  dimension's `map_*`, and in lowercase otherwise.
