-- Customer dimension with lifetime metrics and a simple value segment.
with stats as (
    select
        customer_id,
        min(order_date)                                       as first_order_date,
        max(order_date)                                       as last_order_date,
        count(*) filter (where status = 'completed')          as completed_orders,
        sum(net_revenue)                                      as lifetime_revenue,
        mode(region)                                          as home_region
    from {{ ref('fct_orders') }}
    group by customer_id
)

select
    *,
    case
        when lifetime_revenue >= 500 then 'high'
        when lifetime_revenue >= 150 then 'medium'
        else 'low'
    end as value_segment
from stats
