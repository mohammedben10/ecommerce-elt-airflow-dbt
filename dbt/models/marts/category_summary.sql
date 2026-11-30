select
    category,
    avg(price) as avg_price,
    count(*) as product_count
from {{ ref('staging_products') }}
group by category
order by product_count desc
