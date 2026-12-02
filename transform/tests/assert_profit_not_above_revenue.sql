select order_id, net_revenue, net_profit
from {{ ref('fct_orders') }}
where net_profit > net_revenue
