{{
    config(
        materialized     = 'incremental',
        unique_key       = 'PLAN_ID',
        on_schema_change = 'append_new_columns',
        tags             = ['silver', 'plan']
    )
}}

/*
  Silver model: PLAN
  Source: BRONZE.RAW_PLAN (loaded by the Python ingestion framework)
  Transformation: driven by bronze_to_silver_mapping seed table via macro.

  Incremental strategy:
    - New PLAN_IDs are inserted.
    - Existing PLAN_IDs are updated (MERGE) when BRONZE_INGEST_TIMESTAMP is newer.
*/

{{ generate_silver_select(
    entity_name  = 'PLAN',
    source_table = source('bronze', 'raw_plan')
) }}

{% if is_incremental() %}
-- On incremental runs, only process records newer than the last load
WHERE _ingest_timestamp > (SELECT MAX(BRONZE_INGEST_TIMESTAMP) FROM {{ this }})
{% endif %}
