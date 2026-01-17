with app_transactions as (

    select * from {{ref('stg_application__customer_transactions')}}
    
),

dim_customers as (
    select
        customer_id,
        min(transaction_date) as registration_date        
    from app_transactions
    where customer_id is not null
    group by customer_id
)

select * from dim_customers