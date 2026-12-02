{% macro raw_watermark() %}
    {% if execute %}
        {% set result = run_query("select max(watermark) from ops.dbt_watermarks") %}
        {% set watermark = result.columns[0].values()[0] %}
        toDateTime64('{{ watermark }}', 3, 'UTC')
    {% else %}
        (select max(ingest_time) from {{ source('raw', 'market_events') }})
    {% endif %}
{% endmacro %}
