{{
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert'
    )
}}
-- Fact table, one row per order with a known product. It is incremental: each run only
-- processes rows loaded since the last run, and updated orders replace the old version.

select
    o.order_id,
    o.order_ts,
    o.order_date,
    o.customer_id,
    o.product_sku,
    o.region,
    o.channel,
    o.status,
    o.quantity,
    o.discount_pct,
    o.gross_revenue,
    case when o.status = 'completed' then o.gross_revenue else 0 end            as net_revenue,
    case when o.status = 'completed'
         then o.gross_revenue - o.quantity * p.unit_cost else 0 end             as net_profit,
    o._loaded_at
from {{ ref('stg_orders') }} o
inner join {{ ref('stg_products') }} p using (product_sku)

{% if is_incremental() %}
where o._loaded_at > (select coalesce(max(_loaded_at), '1900-01-01') from {{ this }})
{% endif %}
