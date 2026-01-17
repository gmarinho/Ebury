{% macro text_to_numeric(column_name, target_type='numeric', alias=none) %}

    {% set final_alias = alias if alias else column_name %}
    {% set numeric_pattern = '^[+-]?[0-9]*\.?[0-9]+([eE][+-]?[0-9]+)?$' %}
    
    case
        when {{ column_name }} ~ '{{ numeric_pattern }}' then ({{ column_name }}::numeric)::{{ target_type }}
        when {{ column_name }} ~ '^[^0-9\-\+\.].*' 
            and regexp_replace({{ column_name }}, '^[^0-9\-\+\.]+', '') ~ '{{ numeric_pattern }}'
            then (regexp_replace({{ column_name }}, '^[^0-9\-\+\.]+', '')::numeric)::{{ target_type }}
        else null
    end as {{ final_alias }}

{% endmacro %}
