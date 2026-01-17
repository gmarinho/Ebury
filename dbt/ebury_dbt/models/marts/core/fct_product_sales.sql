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
        coalesce(
            customer_id is null or product_id is null or transaction_date is null,
            false
        ) as has_missing_dimension,
        coalesce(tax is null or price is null, false) as has_missing_monetary_value

    from app_transactions
)

select
    *,
    coalesce(
        has_missing_dimension or has_missing_monetary_value or purchased_quantity is null,
        false
    ) as has_data_quality_issue
from product_sales
