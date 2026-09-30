SELECT
    id,
    title,
    price,
    category,
    rating_rate,
    rating_count
FROM raw_products
WHERE price > 0