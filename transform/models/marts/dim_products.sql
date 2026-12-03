-- Product dimension: what each SKU is, its category, price and cost. The orders fact joins here.
select
    product_sku,
    product_name,
    category,
    unit_price,
    unit_cost,
    round((unit_price - unit_cost) / unit_price, 4) as list_margin
from {{ ref('stg_products') }}
