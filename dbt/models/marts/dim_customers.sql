{{ config(materialized='table') }}

-- Count orders across currencies without adding incompatible monetary amounts.
select
    c.customer_id,
    count(o.order_id) as lifetime_orders,
    max(o.ordered_at) as last_ordered_at
from {{ ref('stg_customers') }} as c
left join {{ ref('stg_orders') }} as o on o.customer_id = c.customer_id
group by c.customer_id
