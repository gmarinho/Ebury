with app_transactions as (

    select * from {{ref('stg_application__customer_transactions')}}

),

product_sales as (

    select
        transaction_id,
        product_id,
        customer_id,
        transaction_date as date_id,
        coalesce(quantity, 0) as purchased_quantity,
        coalesce(tax, 0) as transaction_tax,
        coalesce(price, 0) as paid_value,
        case
            when customer_id is null or product_id is null or transaction_date is null then true 
            else false
        end as has_missing_dimension,
        case
            when tax is null or price is null then true
            else false
        end as has_missing_monetary_value

    from app_transactions
)

select 
    *,
    case
        when has_missing_dimension or has_missing_monetary_value or purchased_quantity is null then true
        else false
    end as has_data_quality_issue
from product_sales