SELECT
    s1.id,
    s1.value AS value_1,
    s2.value AS value_2,
    s3.value AS value_3,
    s4.value AS value_4
FROM {{ ref('stg_table_1') }} s1
LEFT JOIN {{ ref('stg_table_2') }} s2 ON s1.id = s2.id
LEFT JOIN {{ ref('stg_table_3') }} s3 ON s1.id = s3.id
LEFT JOIN {{ ref('stg_table_4') }} s4 ON s1.id = s4.id
