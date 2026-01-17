with customers as (

    select * from {{ ref('dim_customers') }}

),

transactions as (

    select * from {{ ref('fct_product_sales') }}

),

customer_cohorts as (

    select
        customer_id,
        date_trunc('month', registration_date)::date as cohort_month
    from customers

),

transaction_gmv as (

    select
        customer_id,
        date_id as transaction_date,
        product_id,
        (paid_value * purchased_quantity) + transaction_tax as gmv
    from transactions
    where customer_id is not null

),

cohort_transactions as (

    select
        c.cohort_month,
        t.customer_id,
        t.transaction_date,
        t.product_id,
        t.gmv,
        t.transaction_date - c.cohort_month as days_since_cohort
    from transaction_gmv as t
    inner join customer_cohorts as c
        on t.customer_id = c.customer_id

),

cohort_summary as (

    select
        cohort_month,
        count(distinct customer_id) as cohort_customers,
        sum(case when days_since_cohort <= 30 then gmv else 0 end) as gmv_30_days,
        sum(case when days_since_cohort <= 60 then gmv else 0 end) as gmv_60_days,
        sum(case when days_since_cohort <= 90 then gmv else 0 end) as gmv_90_days,
        sum(case when days_since_cohort <= 120 then gmv else 0 end) as gmv_120_days,
        count(distinct case when days_since_cohort <= 30 then product_id end) as distinct_products_30_days,
        count(distinct case when days_since_cohort <= 60 then product_id end) as distinct_products_60_days,
        count(distinct case when days_since_cohort <= 90 then product_id end) as distinct_products_90_days,
        count(distinct case when days_since_cohort <= 120 then product_id end) as distinct_products_120_days
    from cohort_transactions
    group by cohort_month

)

select * from cohort_summary
order by cohort_month
