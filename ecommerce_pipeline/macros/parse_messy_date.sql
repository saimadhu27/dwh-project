{% macro parse_messy_date(column_name) %}
    coalesce(
        TRY_TO_DATE({{ column_name }}),
        TRY_TO_DATE({{ column_name }}, 'MM/DD/YYYY'),
        TRY_TO_DATE({{ column_name }}, 'DD-MM-YYYY'),
        TRY_TO_DATE({{ column_name }}, 'DD MON YYYY'),
        TRY_TO_DATE({{ column_name }}, 'DD MMMM YYYY'),
        TRY_TO_DATE({{ column_name }}, 'MM-DD-YYYY'),
        TRY_TO_DATE({{ column_name }}, 'YYYY/MM/DD')
    )
{% endmacro %}
