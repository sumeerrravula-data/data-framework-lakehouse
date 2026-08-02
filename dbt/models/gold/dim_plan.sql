{{
    config(
        materialized = 'table',
        tags         = ['gold', 'dimension', 'plan']
    )
}}

/*
  Gold model: DIM_PLAN
  Source: SILVER.PLAN
  Type: Slowly Changing Dimension (Type 1 — latest record wins)
  Mapping: driven by silver_to_gold_mapping seed table via macro.
*/

{{ generate_gold_select(
    entity_name = 'PLAN',
    gold_table  = 'LAKEHOUSE_DB.GOLD.DIM_PLAN'
) }}
FROM {{ ref('plan') }}
WHERE PLAN_ID IS NOT NULL

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY PLAN_ID
    ORDER BY BRONZE_INGEST_TIMESTAMP DESC
) = 1
