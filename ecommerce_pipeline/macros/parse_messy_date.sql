{% macro parse_messy_date(column_name) %}
    coalesce(
        try_cast({{ column_name }} as date),
        try_cast({{ column_name }} as timestamp)::date,
        try_cast(strptime({{ column_name }}, '%m/%d/%Y') as date),
        try_cast(strptime({{ column_name }}, '%d-%m-%Y') as date),
        try_cast(strptime({{ column_name }}, '%d %b %Y') as date),
        try_cast(strptime({{ column_name }}, '%d %B %Y') as date),
        try_cast(strptime({{ column_name }}, '%m-%d-%Y') as date),
        try_cast(strptime({{ column_name }}, '%Y/%m/%d') as date)
    )
{% endmacro %}
