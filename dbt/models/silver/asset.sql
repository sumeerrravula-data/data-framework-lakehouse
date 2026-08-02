{{
    config(
        materialized     = 'incremental',
        unique_key       = 'ASSET_ID',
        on_schema_change = 'append_new_columns',
        tags             = ['silver', 'asset']
    )
}}

/*
  Silver model: ASSET
  Source: BRONZE.RAW_ASSET
  Transformation: driven by bronze_to_silver_mapping seed table via macro.
*/

{{ generate_silver_select(
    entity_name  = 'ASSET',
    source_table = source('bronze', 'raw_asset')
) }}

{% if is_incremental() %}
WHERE _ingest_timestamp > (SELECT MAX(BRONZE_INGEST_TIMESTAMP) FROM {{ this }})
{% endif %}
