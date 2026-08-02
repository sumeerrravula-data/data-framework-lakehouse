{{
    config(
        materialized     = 'incremental',
        unique_key       = 'SPONSOR_ID',
        on_schema_change = 'append_new_columns',
        tags             = ['silver', 'plan_sponsor']
    )
}}

/*
  Silver model: PLAN_SPONSOR
  Source: BRONZE.RAW_PLAN_SPONSOR
  Transformation: driven by bronze_to_silver_mapping seed table via macro.
*/

{{ generate_silver_select(
    entity_name  = 'PLAN_SPONSOR',
    source_table = source('bronze', 'raw_plan_sponsor')
) }}

{% if is_incremental() %}
WHERE _ingest_timestamp > (SELECT MAX(BRONZE_INGEST_TIMESTAMP) FROM {{ this }})
{% endif %}
