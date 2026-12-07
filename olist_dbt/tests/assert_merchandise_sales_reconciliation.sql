WITH silver_sales AS (

    SELECT
        SUM(oi.price) AS total_sales
    FROM {{ source('silver', 'order_items') }} AS oi
    INNER JOIN {{ source('silver', 'orders') }} AS o
        ON oi.order_id = o.order_id
    WHERE o.order_status = 'delivered'

),

gold_sales AS (

    SELECT
        SUM(merchandise_sales) AS total_sales
    FROM {{ ref('fct_order_items') }}

)

SELECT
    s.total_sales AS silver_sales,
    g.total_sales AS gold_sales
FROM silver_sales AS s
CROSS JOIN gold_sales AS g
WHERE NOT (s.total_sales <=> g.total_sales)