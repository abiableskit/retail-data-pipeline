select product_sku, product_name, category, unit_price, unit_cost
from {{ ref('products') }}
