SELECT
    oi.order_id,
    oi.order_item_id,
    o.customer_key,
    p.product_key,
    o.date_key,
    o.order_status,
    o.is_delivered,

    oi.price,
    oi.freight_value,

    oi.price + oi.freight_value AS total_item_value,

    CASE
        WHEN o.is_delivered = 1 THEN oi.price
        ELSE 0
    END AS merchandise_sales,

    1 AS item_count

FROM {{ source('silver', 'order_items') }} AS oi

LEFT JOIN {{ ref('fct_orders') }} AS o
    ON oi.order_id = o.order_id

LEFT JOIN {{ ref('dim_products') }} AS p
    ON oi.product_id = p.product_id