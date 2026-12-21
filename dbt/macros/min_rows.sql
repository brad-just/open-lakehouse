{# Generic test: fails when the model has fewer than n rows. Usage: data_tests: [{min_rows: {n: 1}}] #}
{% test min_rows(model, n=1) %}
select 1 as too_few_rows where (select count(*) from {{ model }}) < {{ n }}
{% endtest %}
