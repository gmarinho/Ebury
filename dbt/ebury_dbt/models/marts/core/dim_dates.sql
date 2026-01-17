with date_spine as (
    select
        ('2000-01-01'::date + interval '1 day' * generate_series) as date_day
    from generate_series(0, 36600)
),

enriched as (
    select
        date_day as date_id,
        extract(year from date_day) as year,
        extract(quarter from date_day) as quarter,
        extract(month from date_day) as month,
        to_char(date_day, 'Month') as month_name,
        extract(day from date_day) as day,
        extract(dow from date_day) as day_of_week,
        extract(isodow from date_day) as day_of_week_iso,
        to_char(date_day, 'Day') as day_name,
        extract(doy from date_day) as day_of_year,
        extract(week from date_day) as week_of_year,
        date_trunc('week', date_day)::date as week_start_date,
        date_trunc('month', date_day)::date as month_start_date,
        date_trunc('quarter', date_day)::date as quarter_start_date,
        date_trunc('year', date_day)::date as year_start_date,
        (date_trunc('month', date_day) + interval '1 month - 1 day')::date as month_end_date
    from date_spine
    where date_day < '2100-01-01'::date

)

select * from enriched
