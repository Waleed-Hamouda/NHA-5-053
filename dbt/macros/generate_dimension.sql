{#
    Incremental dimension built from the distinct values of one column.
    New values get the next surrogate keys; existing keys never change.
#}
{% macro generate_dimension(source_model, source_column, key_column, value_column) %}

{{ config(materialized='incremental', incremental_strategy='append') }}

WITH source_data AS (

    SELECT DISTINCT TRIM({{ source_column }}) AS dimension_value
    FROM {{ ref(source_model) }}
    WHERE TRIM({{ source_column }}) != ''

),

new_data AS (

    SELECT s.dimension_value
    FROM source_data s
    {% if is_incremental() %}
    WHERE NOT EXISTS (
        SELECT 1 FROM {{ this }} t WHERE t.{{ value_column }} = s.dimension_value
    )
    {% endif %}

)

SELECT
    {% if is_incremental() %}
    (SELECT COALESCE(MAX({{ key_column }}), 0) FROM {{ this }}) +
    {% endif %}
    ROW_NUMBER() OVER (ORDER BY dimension_value) AS {{ key_column }},
    dimension_value                              AS {{ value_column }}
FROM new_data

{% endmacro %}
