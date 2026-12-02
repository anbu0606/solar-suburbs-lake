{#
  Stage 4b: the few SQL functions that differ between Athena (Trino) and Snowflake.
  adapter.dispatch picks snowflake__... on Snowflake and default__... everywhere else,
  so the models themselves stay identical on both warehouses.
#}

{% macro month_start(year_col, month_col) %}
    {{ return(adapter.dispatch('month_start')(year_col, month_col)) }}
{% endmacro %}

{% macro default__month_start(year_col, month_col) %}
    date(format('%04d-%02d-01', {{ year_col }}, {{ month_col }}))
{% endmacro %}

{% macro snowflake__month_start(year_col, month_col) %}
    date_from_parts({{ year_col }}, {{ month_col }}, 1)
{% endmacro %}


{% macro year_month(year_col, month_col) %}
    {{ return(adapter.dispatch('year_month')(year_col, month_col)) }}
{% endmacro %}

{% macro default__year_month(year_col, month_col) %}
    format('%04d-%02d', {{ year_col }}, {{ month_col }})
{% endmacro %}

{% macro snowflake__year_month(year_col, month_col) %}
    lpad({{ year_col }}::varchar, 4, '0') || '-' || lpad({{ month_col }}::varchar, 2, '0')
{% endmacro %}
