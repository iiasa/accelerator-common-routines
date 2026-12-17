## Regional Timeseries validator which validates csv regional timeseries dataset against dataset template
## WRT XET

### Case sensitivity
Column names are always case-insensitive. Values are case-insensitive too, unless their
dimension is listed in the optional `case_sensitive_dimensions` of `root_schema_declarations`:

```json
"root_schema_declarations": {
  "case_sensitive_dimensions": ["region", "units"]
}
```

- Listed dimensions must match the template exactly, and keep their case in the output.
- Other dimensions are written with the template's spelling when the value is in the
  dimension's `map_*`, and in lowercase otherwise.
