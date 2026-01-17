with app_transactions as (

    select * from {{ref('stg_application__customer_transactions')}}

),

products as (

    select
        product_id,
        product_name,
        avg(price) as avg_price,
        min(transaction_date) as first_purchase_date
    from app_transactions
    where product_id is not null
    group by product_id, product_name
)

select * from products
