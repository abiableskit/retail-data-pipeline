-- Singular test: the aggregate mart must reconcile exactly with the fact table.
-- Any row returned is a failure.
with fact as (select round(sum(net_revenue), 2) as revenue from {{ ref('fct_orders') }}),
     agg  as (select round(sum(revenue), 2)     as revenue from {{ ref('agg_daily_sales') }})
select fact.revenue as fact_revenue, agg.revenue as agg_revenue
from fact, agg
where abs(fact.revenue - agg.revenue) > 0.01
