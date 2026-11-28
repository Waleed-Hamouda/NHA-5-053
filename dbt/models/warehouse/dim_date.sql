-- Calendar: one row per day, from 5 years back to 10 years ahead.
-- date_id has the form YYYYMMDD (for example 20261031).

WITH days AS (

    SELECT
        DATEADD(
            'day',
            ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1,
            DATEADD('year', -5, CURRENT_DATE())
        ) AS FULL_DATE

    FROM TABLE(GENERATOR(ROWCOUNT => 5500))

)

SELECT
    TO_NUMBER(TO_CHAR(FULL_DATE, 'YYYYMMDD')) AS DATE_ID,
    YEAR(FULL_DATE)                           AS YEAR,
    MONTH(FULL_DATE)                          AS MONTH,
    TO_CHAR(FULL_DATE, 'MMMM')                AS MONTH_NAME,
    DAY(FULL_DATE)                            AS DAY,
    FULL_DATE

FROM days
WHERE FULL_DATE <= DATEADD('year', 10, CURRENT_DATE())
