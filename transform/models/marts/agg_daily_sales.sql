-- Daily KPIs by region and category, ready for BI tools.
select
    f.order_date,
    f.region,
    p.category,
    count(*) filter (where f.status = 'completed')  as orders,
    sum(f.quantity) filter (where f.status = 'completed') as units,
    round(sum(f.net_revenue), 2)                     as revenue,
    round(sum(f.net_profit), 2)                      as profit,
    count(*) filter (where f.status = 'returned')   as returns
from {{ ref('fct_orders') }} f
join {{ ref('dim_products') }} p using (product_sku)
group by all
