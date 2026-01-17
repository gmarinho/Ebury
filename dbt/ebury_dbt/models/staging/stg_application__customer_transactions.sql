{{
    config(materialized='view')
}}

with source as (

    select * from {{ source('raw', 'customer_transactions') }}

),

cleaned as (

    select
        {{ text_to_numeric('transaction_id', 'integer') }},
        {{ text_to_numeric('customer_id', 'integer') }},
        {{ text_to_numeric('product_id', 'integer') }},
        product_name,
        {{ text_to_numeric('price', 'numeric') }},
        {{ text_to_numeric('quantity', 'numeric') }},
        {{ text_to_numeric('tax', 'numeric') }},
        {{ text_to_date('transaction_date') }},
        _load_timestamp,
        row_number() over (partition by transaction_id order by _load_timestamp desc) = 1 as _is_latest,
        dense_rank() over (order by _load_timestamp desc) = 1 as _is_latest_load


    from source


)

select *
from cleaned
where _is_latest
