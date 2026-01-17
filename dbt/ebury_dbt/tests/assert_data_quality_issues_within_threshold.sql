/*
    This test monitors the percentage of rows with data quality issues
    and warns if it exceeds the mean + 1 standard deviation based on
    historical daily averages from the past 30 days.

    The test will:
    1. Calculate daily percentage of bad rows over the past 30 days
    2. Compute mean and standard deviation
    3. Compare today's percentage against mean + 1 std dev
    4. Return rows if threshold is exceeded (triggering a warning)
*/

with daily_quality_metrics as (
    select
        date_id,
        count(*) as total_rows,
        sum(case when has_data_quality_issue then 1 else 0 end) as bad_rows,
        round(
            100.0 * sum(case when has_data_quality_issue then 1 else 0 end) / count(*),
            2
        ) as bad_rows_percentage
    from {{ ref('fct_product_sales') }}
    where date_id >= current_date - interval '30 days'
    group by date_id
),

stats as (
    select
        avg(bad_rows_percentage) as mean_bad_pct,
        stddev(bad_rows_percentage) as stddev_bad_pct,
        count(*) as days_with_data
    from daily_quality_metrics
),

today_metrics as (
    select
        count(*) as total_rows,
        sum(case when has_data_quality_issue then 1 else 0 end) as bad_rows,
        round(
            100.0 * sum(case when has_data_quality_issue then 1 else 0 end) / count(*),
            2
        ) as bad_rows_percentage
    from {{ ref('fct_product_sales') }}
    where date_id = current_date
),

threshold_check as (
    select
        t.bad_rows_percentage as current_bad_pct,
        s.mean_bad_pct,
        s.stddev_bad_pct,
        s.days_with_data,
        -- Threshold: mean + 1 standard deviation
        s.mean_bad_pct + coalesce(s.stddev_bad_pct, 0) as upper_threshold,
        -- Check if current exceeds threshold
        t.bad_rows_percentage > (s.mean_bad_pct + coalesce(s.stddev_bad_pct, 0)) as exceeds_threshold,
        t.total_rows as current_total_rows,
        t.bad_rows as current_bad_rows
    from today_metrics as t
    cross join stats as s
)

-- Return results only if threshold is exceeded (test fails = warning triggered)
select
    current_bad_pct,
    mean_bad_pct,
    stddev_bad_pct,
    upper_threshold,
    current_total_rows,
    current_bad_rows,
    days_with_data,
    'Data quality issues (' || current_bad_pct || '%) exceed threshold ('
    || round(upper_threshold, 2) || '%) based on ' || days_with_data || ' days of history' as warning_message
from threshold_check
where
    exceeds_threshold
    and days_with_data >= 7  -- Only run if we have at least 7 days of historical data
