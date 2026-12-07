WITH reconciliation AS (

    SELECT
        'orders' AS dataset,
        (SELECT COUNT(*) FROM {{ source('silver', 'orders') }}) AS silver_count,
        (SELECT COUNT(*) FROM {{ ref('fct_orders') }}) AS gold_count

    UNION ALL

    SELECT
        'order_items' AS dataset,
        (SELECT COUNT(*) FROM {{ source('silver', 'order_items') }}),
        (SELECT COUNT(*) FROM {{ ref('fct_order_items') }})

)

SELECT *
FROM reconciliation
WHERE silver_count != gold_count