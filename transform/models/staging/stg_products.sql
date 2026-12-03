-- Staging for the product catalogue (a dbt seed), so every model reads products the same way.
select product_sku, product_name, category, unit_price, unit_cost
from {{ ref('products') }}
