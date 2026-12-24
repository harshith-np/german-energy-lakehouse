{# Trailing nulls are normal (not published yet). A null followed by later values is a gap. #}
{% test no_interior_gaps(model, column_name, order_by) %}
select {{ order_by }}
from {{ model }}
where {{ column_name }} is null
    and {{ order_by }} < (
        select max({{ order_by }}) from {{ model }} where {{ column_name }} is not null
    )
{% endtest %}
