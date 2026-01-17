{% macro text_to_date(column_name, alias=none) %}
    {% set final_alias = alias if alias else column_name %}
    
    case
        when substring({{ column_name }}, 1, 4) ~ '^[0-9]{4}$' 
            then to_date({{ column_name }}, 'YYYY-MM-DD')
        else to_date({{ column_name }}, 'DD-MM-YYYY')
    end as {{ final_alias }}

{% endmacro %}
