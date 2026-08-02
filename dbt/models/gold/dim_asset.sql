{{
    config(
        materialized = 'table',
        tags         = ['gold', 'dimension', 'asset']
    )
}}

/*
  Gold model: DIM_ASSET
  Source: SILVER.ASSET
  Type: SCD Type 1
*/

{{ generate_gold_select(
    entity_name = 'ASSET',
    gold_table  = 'LAKEHOUSE_DB.GOLD.DIM_ASSET'
) }}
FROM {{ ref('asset') }}
WHERE ASSET_ID IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ASSET_ID
    ORDER BY BRONZE_INGEST_TIMESTAMP DESC
) = 1
