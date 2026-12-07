WITH date_range AS (

    SELECT
        MIN(CAST(order_purchase_timestamp AS DATE)) AS start_date,
        MAX(CAST(order_purchase_timestamp AS DATE)) AS end_date
    FROM {{ source('silver', 'orders') }}

),

calendar AS (

    SELECT
        EXPLODE(
            SEQUENCE(start_date, end_date, INTERVAL 1 DAY)
        ) AS date_day
    FROM date_range

)

SELECT
    date_day AS date_key,
    date_day,
    YEAR(date_day) AS year,
    QUARTER(date_day) AS quarter,
    MONTH(date_day) AS month,
    DATE_FORMAT(date_day, 'MMMM') AS month_name,
    DAYOFMONTH(date_day) AS day_of_month,
    DAYOFWEEK(date_day) AS day_of_week,
    DATE_FORMAT(date_day, 'EEEE') AS day_name,
    DATE_FORMAT(date_day, 'yyyy-MM') AS year_month

FROM calendar