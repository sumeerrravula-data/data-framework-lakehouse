{#
  generate_gold_select.sql

  Macro that builds the SELECT clause for a Gold dimension model
  by reading the silver_to_gold_mapping seed table.

  Usage in a Gold model:
    {{ generate_gold_select(entity_name='PLAN', gold_table='LAKEHOUSE_DB.GOLD.DIM_PLAN') }}

  Args:
    entity_name:  Upper-case Silver entity name
    gold_table:   Fully-qualified Gold target table name (for filtering)
#}

{% macro generate_gold_select(entity_name, gold_table) %}

{%- set mapping_query %}
    SELECT
        silver_column,
        gold_column,
        aggregation_rule
    FROM {{ ref('silver_to_gold_mapping') }}
    WHERE silver_entity = '{{ entity_name }}'
      AND gold_table    = '{{ gold_table }}'
      AND is_active     = TRUE
    ORDER BY mapping_id
{%- endset %}

{%- set mappings = run_query(mapping_query) %}

{%- if execute %}
    {%- set columns = [] %}
    {%- for row in mappings.rows %}
        {%- set silver_col = row[0] %}
        {%- set gold_col   = row[1] %}
        {%- set agg_rule   = row[2] | upper %}
        {%- if agg_rule == 'NONE' or not agg_rule %}
            {%- do columns.append(silver_col ~ ' AS ' ~ gold_col) %}
        {%- else %}
            {%- do columns.append(agg_rule ~ '(' ~ silver_col ~ ') AS ' ~ gold_col) %}
        {%- endif %}
    {%- endfor %}

SELECT
    -- Gold metadata
    CURRENT_TIMESTAMP()  AS GOLD_LOAD_TIMESTAMP,
    -- Mapped columns
    {{ columns | join(',\n    ') }}

{%- endif %}

{% endmacro %}
