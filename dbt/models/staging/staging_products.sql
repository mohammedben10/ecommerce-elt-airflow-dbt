SELECT
    id,
    title,
    price,
    category,
    rating_rate,
    rating_count
FROM {{ source('raw', 'raw_products') }}
WHERE price > 0
