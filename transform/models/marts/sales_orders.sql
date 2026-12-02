-- Wide, analyst-friendly table that the Sales Analytics Dashboard reads directly.
select
    f.order_id,
    f.order_date                as date,
    f.region,
    f.channel,
    f.customer_id,
    p.product_name              as product,
    p.category,
    f.quantity                  as units,
    f.discount_pct / 100.0      as discount,
    f.net_revenue               as revenue,
    f.net_profit                as profit
from {{ ref('fct_orders') }} f
join {{ ref('dim_products') }} p using (product_sku)
where f.status = 'completed'
