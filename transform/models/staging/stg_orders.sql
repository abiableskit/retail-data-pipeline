-- One clean row per order.
-- * Duplicates: the source re-sends orders when their status changes, so keep the latest version.
-- * Standardise messy text values (region case/whitespace, channel codes).
-- * Calculate money columns once, here, so every downstream model agrees.
with ranked as (
    select
        *,
        row_number() over (
            partition by order_id
            order by _loaded_at desc, _source_file desc, _line_no desc
        ) as _version
    from {{ source('raw', 'orders') }}
)

select
    order_id,
    order_ts,
    cast(order_ts as date)                                  as order_date,
    customer_id,
    product_sku,
    quantity,
    unit_price,
    discount_pct,
    upper(left(trim(region), 1)) || lower(substr(trim(region), 2)) as region,
    case lower(channel)
        when 'web' then 'Website'
        when 'app' then 'Mobile App'
        when 'marketplace' then 'Marketplace'
        else 'Other'
    end                                                     as channel,
    lower(status)                                           as status,
    round(quantity * unit_price * (1 - discount_pct / 100.0), 2) as gross_revenue,
    _loaded_at
from ranked
where _version = 1
