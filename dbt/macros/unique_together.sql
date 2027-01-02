{# Generic test: fails for each combination of columns found more than once. Usage: unique_together: {columns: [a, b]} #}
{% test unique_together(model, columns) %}
select {{ columns | join(', ') }}, count(*) as copies from {{ model }} group by {{ columns | join(', ') }} having count(*) > 1
{% endtest %}
