{# Generic test: fails for any row where the column is not strictly positive. #}
{% test is_positive(model, column_name) %}
select * from {{ model }} where {{ column_name }} <= 0
{% endtest %}
