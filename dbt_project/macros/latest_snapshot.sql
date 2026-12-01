{#
  Select only the rows from the most recent snapshot file of a source.

  Each pipeline run writes a full snapshot (e.g. customers_20261201.parquet).
  File names end in the run date, so the alphabetically-last file is the newest.
  Re-running the pipeline on the same day overwrites that day's file,
  so the result is idempotent.
#}
{% macro latest_snapshot(source_name, table_name) %}
    select *
    from {{ source(source_name, table_name) }}
    where filename = (select max(filename) from {{ source(source_name, table_name) }})
{% endmacro %}
