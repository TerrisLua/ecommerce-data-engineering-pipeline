SELECT
    o.order_id,
    c.customer_key,
    d.date_key,
    o.order_status,
    o.order_purchase_timestamp,

    CASE
        WHEN o.order_status = 'delivered' THEN 1
        ELSE 0
    END AS is_delivered,

    CASE
        WHEN o.order_status = 'canceled' THEN 1
        ELSE 0
    END AS is_cancelled,

    1 AS order_count

FROM {{ source('silver', 'orders') }} AS o

LEFT JOIN {{ ref('dim_customers') }} AS c
    ON o.customer_id = c.customer_id

LEFT JOIN {{ ref('dim_date') }} AS d
    ON CAST(o.order_purchase_timestamp AS DATE) = d.date_key