{{
    config(
        materialized = 'table',
        tags         = ['gold', 'dimension', 'plan_sponsor']
    )
}}

/*
  Gold model: DIM_PLAN_SPONSOR
  Source: SILVER.PLAN_SPONSOR
  Type: SCD Type 1
*/

{{ generate_gold_select(
    entity_name = 'PLAN_SPONSOR',
    gold_table  = 'LAKEHOUSE_DB.GOLD.DIM_PLAN_SPONSOR'
) }}
FROM {{ ref('plan_sponsor') }}
WHERE SPONSOR_ID IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY SPONSOR_ID
    ORDER BY BRONZE_INGEST_TIMESTAMP DESC
) = 1
