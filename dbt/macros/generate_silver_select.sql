{#
  generate_silver_select.sql

  Macro that dynamically builds the SELECT clause for a Silver model
  by reading the bronze_to_silver_mapping seed table.

  Usage in a Silver model:
    {{ generate_silver_select(entity_name='PLAN', source_table='BRONZE.RAW_PLAN') }}

  Args:
    entity_name:   Upper-case entity name (PLAN, PLAN_SPONSOR, ASSET …)
    source_table:  Fully-qualified Bronze source table ref
#}

{% macro generate_silver_select(entity_name, source_table) %}

{%- set mapping_query %}
    SELECT
        source_column,
        target_column,
        target_data_type,
        transform_expr,
        is_nullable
    FROM {{ ref('bronze_to_silver_mapping') }}
    WHERE entity_name = '{{ entity_name }}'
      AND is_active   = TRUE
    ORDER BY mapping_id
{%- endset %}

{%- set mappings = run_query(mapping_query) %}

{%- if execute %}
    {%- set columns = [] %}
    {%- for row in mappings.rows %}
        {%- set src  = row[0] %}
        {%- set tgt  = row[1] %}
        {%- set expr = row[3] %}
        {%- if expr and expr | trim != '' %}
            {%- do columns.append(expr ~ ' AS ' ~ tgt) %}
        {%- else %}
            {%- do columns.append('CAST(' ~ src ~ ' AS ' ~ row[2] ~ ') AS ' ~ tgt) %}
        {%- endif %}
    {%- endfor %}

SELECT
    -- Framework metadata columns
    MD5(CAST({{ source_table }}._ingest_id AS VARCHAR)) AS SILVER_ID,
    {{ source_table }}._source_file                     AS SOURCE_FILE,
    {{ source_table }}._ingest_timestamp                AS BRONZE_INGEST_TIMESTAMP,
    CURRENT_TIMESTAMP()                                 AS SILVER_LOAD_TIMESTAMP,
    -- Mapped business columns
    {{ columns | join(',\n    ') }}
FROM {{ source_table }}
WHERE {{ source_table }}._is_quarantined = FALSE

{%- endif %}

{% endmacro %}
