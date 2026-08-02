{{
    config(
        materialized = 'table',
        tags         = ['gold', 'fact']
    )
}}

/*
  Gold model: FACT_PLAN_PERFORMANCE
  A starter fact table joining Plan, Plan Sponsor, and Asset dimensions.
  Extend with actual metric columns (AUM, return rates, etc.) as data
  becomes available in the Silver layer.

  Star schema:
    FACT_PLAN_PERFORMANCE
      ├── FK → DIM_PLAN         (PLAN_ID)
      ├── FK → DIM_PLAN_SPONSOR (SPONSOR_ID)
      └── FK → DIM_ASSET        (ASSET_ID)
*/

SELECT
    -- Surrogate key
    MD5(p.PLAN_ID || '|' || COALESCE(ps.SPONSOR_ID, 'UNKNOWN') || '|' || COALESCE(a.ASSET_ID, 'UNKNOWN')) AS FACT_ID,

    -- Foreign keys to dimensions
    p.PLAN_ID,
    ps.SPONSOR_ID,
    a.ASSET_ID,

    -- Degenerate dimensions / attributes
    p.PLAN_TYPE,
    p.STATUS          AS PLAN_STATUS,
    p.EFFECTIVE_DATE,
    a.ASSET_CLASS,

    -- Placeholder metrics — replace with real measures from Silver
    NULL::FLOAT       AS AUM,
    NULL::FLOAT       AS RETURN_RATE,

    -- Metadata
    CURRENT_TIMESTAMP() AS GOLD_LOAD_TIMESTAMP

FROM {{ ref('plan') }}          AS p
LEFT JOIN {{ ref('plan_sponsor') }} AS ps ON ps.SPONSOR_ID IS NOT NULL   -- extend with a real FK join
LEFT JOIN {{ ref('asset') }}        AS a  ON a.ASSET_ID IS NOT NULL       -- extend with a real FK join
WHERE p.PLAN_ID IS NOT NULL
