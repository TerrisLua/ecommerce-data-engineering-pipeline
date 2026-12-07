SELECT
    product_id AS product_key,
    product_id,
    product_category_name,
    CASE
        WHEN dq_missing_category THEN 'unknown'
        WHEN dq_missing_translation THEN 'untranslated'
        ELSE product_category_name_english
    END AS product_category_name_english,
    dq_has_issue

FROM {{ source('silver', 'products') }} 