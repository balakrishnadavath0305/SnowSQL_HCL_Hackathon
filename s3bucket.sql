
-- SECTION 1: STORAGE INTEGRATION & EXTERNAL STAGE


CREATE OR REPLACE STORAGE INTEGRATION s3_INT
TYPE = EXTERNAL_STAGE
STORAGE_PROVIDER = 'S3'
ENABLED = TRUE
STORAGE_ALLOWED_LOCATIONS = ('s3://e-commerce-data-snowsql/')
storage_aws_role_arn = 'arn:aws:iam::909807569048:role/snowflake-role';

DESC INTEGRATION s3_int;

CREATE OR REPLACE STAGE ext_stage
URL = 's3://e-commerce-data-snowsql/'
STORAGE_INTEGRATION = s3_INT;

LIST @ext_stage;


-- SECTION 2: RAW TABLES (PUBLIC SCHEMA)


CREATE OR REPLACE TABLE raw_orders (
    raw_data VARIANT
);

CREATE OR REPLACE TABLE raw_customers (
    customer_id STRING,
    first_name STRING,
    last_name STRING,
    email STRING,
    phone STRING,
    region STRING,
    city STRING,
    signup_date STRING,
    customer_segment STRING,
    age STRING
);

CREATE OR REPLACE TABLE raw_products (
    product_id STRING,
    product_name STRING,
    category STRING,
    brand STRING,
    unit_price STRING,
    stock_quantity STRING,
    is_active STRING,
    created_date STRING
);


-- SECTION 3: FILE FORMATS & DATA LOADING


CREATE OR REPLACE FILE FORMAT csv_format
TYPE = CSV
SKIP_HEADER = 1;

CREATE OR REPLACE FILE FORMAT json_format
TYPE = JSON;

COPY INTO raw_customers
FROM @ext_stage/raw_customers.csv
FILE_FORMAT = csv_format;

COPY INTO raw_products
FROM @ext_stage/raw_productss.csv
FILE_FORMAT = csv_format;

COPY INTO raw_orders
FROM (
  SELECT $1 FROM @ext_stage/raw_orders.json
)
FILE_FORMAT = json_format;


-- SECTION 4: VALIDATED SCHEMA & TABLE DEFINITIONS


CREATE SCHEMA IF NOT EXISTS VALIDATED;

CREATE OR REPLACE TABLE VALIDATED.validated_orders (
    order_id STRING,
    customer_id STRING,
    product_id STRING,
    order_amount FLOAT,
    currency STRING,
    order_status STRING,
    order_date DATE,
    order_timestamp TIMESTAMP,
    quantity INT,
    discount_amount FLOAT,
    payment_method STRING,
    delivery_address STRING
);

CREATE OR REPLACE TABLE VALIDATED.validated_customers (
    customer_id STRING,
    first_name STRING,
    last_name STRING,
    email STRING,
    phone STRING,
    region STRING,
    city STRING,
    signup_date DATE,
    customer_segment STRING,
    age INT
);

CREATE OR REPLACE TABLE VALIDATED.validated_products (
    product_id STRING,
    product_name STRING,
    category STRING,
    brand STRING,
    unit_price FLOAT,
    stock_quantity INT,
    is_active BOOLEAN,
    created_date DATE
);


-- SECTION 5: VALIDATED LAYER - ORDERS TRANSFORMATION


INSERT INTO VALIDATED.validated_orders
SELECT order_id, customer_id, product_id, order_amount, currency, order_status,
       order_date, order_timestamp, quantity, discount_amount, payment_method, delivery_address
FROM (
    SELECT
        'ORD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(raw_data:order_id::STRING)), '[^0-9]', ''), 5, '0') AS order_id,

        CASE
            WHEN raw_data:customer_id::STRING IS NULL OR TRIM(raw_data:customer_id::STRING) = '' THEN NULL
            ELSE 'CUST' || LPAD(REGEXP_REPLACE(UPPER(TRIM(raw_data:customer_id::STRING)), '[^0-9]', ''), 4, '0')
        END AS customer_id,

        'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(raw_data:product_id::STRING)), '[^0-9]', ''), 4, '0') AS product_id,

        CASE
            WHEN raw_data:order_amount IS NULL THEN NULL
            WHEN TRY_TO_DOUBLE(raw_data:order_amount::STRING) < 0 THEN NULL
            ELSE TRY_TO_DOUBLE(raw_data:order_amount::STRING)
        END AS order_amount,

        UPPER(TRIM(raw_data:currency::STRING)) AS currency,

        UPPER(TRIM(raw_data:order_status::STRING)) AS order_status,

        COALESCE(
            TRY_TO_DATE(raw_data:order_date::STRING, 'YYYY-MM-DD'),
            TRY_TO_DATE(raw_data:order_date::STRING, 'DD/MM/YYYY'),
            TRY_TO_DATE(raw_data:order_date::STRING, 'MON DD YYYY')
        ) AS order_date,

        TRY_TO_TIMESTAMP(raw_data:order_timestamp::STRING) AS order_timestamp,

        CASE
            WHEN TRY_TO_NUMBER(raw_data:quantity::STRING) IS NULL THEN NULL
            WHEN TRY_TO_NUMBER(raw_data:quantity::STRING) <= 0 THEN NULL
            ELSE TRY_TO_NUMBER(raw_data:quantity::STRING)
        END AS quantity,

        TRY_TO_DOUBLE(raw_data:discount_amount::STRING) AS discount_amount,

        COALESCE(UPPER(TRIM(raw_data:payment_method::STRING)), 'UNKNOWN') AS payment_method,

        TRIM(raw_data:delivery_address::STRING) AS delivery_address,

        ROW_NUMBER() OVER (
            PARTITION BY 'ORD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(raw_data:order_id::STRING)), '[^0-9]', ''), 5, '0')
            ORDER BY raw_data:order_timestamp DESC
        ) AS rn

    FROM PUBLIC.raw_orders
    WHERE raw_data:order_id IS NOT NULL
)
WHERE rn = 1
  AND order_amount IS NOT NULL
  AND quantity IS NOT NULL
  AND discount_amount IS NOT NULL
  AND delivery_address IS NOT NULL
  AND customer_id IS NOT NULL;


-- SECTION 6: VALIDATED LAYER - CUSTOMERS TRANSFORMATION


INSERT INTO VALIDATED.validated_customers
SELECT customer_id, first_name, last_name, email, phone, region,
       city, signup_date, customer_segment, age
FROM (
    SELECT
        'CUST' || LPAD(REGEXP_REPLACE(UPPER(TRIM(customer_id)), '[^0-9]', ''), 4, '0') AS customer_id,

        INITCAP(TRIM(NULLIF(first_name, ''))) AS first_name,
        COALESCE(INITCAP(TRIM(NULLIF(last_name, ''))), INITCAP(TRIM(NULLIF(first_name, '')))) AS last_name,

        CASE
            WHEN email IS NOT NULL AND TRIM(email) != '' AND REPLACE(email, 'AT', '@') LIKE '%@%.%' THEN LOWER(TRIM(REPLACE(email, 'AT', '@')))
            WHEN email IS NOT NULL AND TRIM(email) != '' AND email LIKE '%@%.%' THEN LOWER(TRIM(email))
            ELSE LOWER(TRIM(COALESCE(NULLIF(first_name, ''), 'unknown')) || TRIM(COALESCE(COALESCE(NULLIF(last_name, ''), NULLIF(first_name, '')), 'unknown')) || '@gmail.com')
        END AS email,

        CASE
            WHEN phone IS NULL OR TRIM(phone) = '' THEN NULL
            WHEN phone LIKE '%E+%' THEN TO_VARCHAR(TRY_TO_NUMBER(phone, 20, 0))
            ELSE TRIM(phone)
        END AS phone,

        UPPER(TRIM(region)) AS region,

        INITCAP(TRIM(city)) AS city,

        TRY_TO_DATE(signup_date, 'DD-MM-YYYY') AS signup_date,

        UPPER(COALESCE(NULLIF(TRIM(customer_segment), ''), 'UNKNOWN')) AS customer_segment,

        CASE
            WHEN TRY_TO_NUMBER(age) BETWEEN 1 AND 120 THEN TRY_TO_NUMBER(age)
            ELSE NULL
        END AS age,

        ROW_NUMBER() OVER (
            PARTITION BY 'CUST' || LPAD(REGEXP_REPLACE(UPPER(TRIM(customer_id)), '[^0-9]', ''), 4, '0')
            ORDER BY signup_date DESC
        ) AS rn

    FROM PUBLIC.raw_customers
    WHERE customer_id IS NOT NULL AND TRIM(customer_id) != ''
)
WHERE rn = 1
  AND first_name IS NOT NULL
  AND last_name IS NOT NULL
  AND phone IS NOT NULL
  AND age IS NOT NULL;


-- SECTION 7: VALIDATED LAYER - PRODUCTS TRANSFORMATION


INSERT INTO VALIDATED.validated_products
SELECT product_id, product_name, category, brand, unit_price, stock_quantity,
       is_active, created_date
FROM (
    SELECT
        'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(product_id)), '[^0-9]', ''), 4, '0') AS product_id,

        INITCAP(TRIM(product_name)) AS product_name,

        UPPER(TRIM(category)) AS category,

        COALESCE(NULLIF(TRIM(brand), ''), 'UNKNOWN') AS brand,

        CASE
            WHEN TRY_TO_DOUBLE(unit_price) IS NULL THEN NULL
            WHEN TRY_TO_DOUBLE(unit_price) < 0 THEN NULL
            ELSE TRY_TO_DOUBLE(unit_price)
        END AS unit_price,

        CASE
            WHEN TRY_TO_NUMBER(stock_quantity) IS NULL THEN NULL
            WHEN TRY_TO_NUMBER(stock_quantity) < 0 THEN NULL
            ELSE TRY_TO_NUMBER(stock_quantity)
        END AS stock_quantity,

        CASE
            WHEN UPPER(TRIM(is_active)) IN ('Y', 'YES', '1', 'TRUE') THEN TRUE
            WHEN UPPER(TRIM(is_active)) IN ('N', 'NO', '0', 'FALSE') THEN FALSE
            ELSE FALSE
        END AS is_active,

        TRY_TO_DATE(created_date, 'DD-MM-YYYY') AS created_date,

        ROW_NUMBER() OVER (
            PARTITION BY 'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(product_id)), '[^0-9]', ''), 4, '0')
            ORDER BY created_date DESC
        ) AS rn

    FROM PUBLIC.raw_products
    WHERE product_id IS NOT NULL AND TRIM(product_id) != ''
)
WHERE rn = 1
  AND unit_price IS NOT NULL
  AND stock_quantity IS NOT NULL;


-- SECTION 8: VALIDATED LAYER - ORPHAN PRODUCTS RECOVERY


INSERT INTO VALIDATED.validated_products
SELECT product_id, product_name, category, brand, unit_price, stock_quantity, is_active, created_date
FROM (
    SELECT
        'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(r.product_id)), '[^0-9]', ''), 4, '0') AS product_id,
        INITCAP(TRIM(r.product_name)) AS product_name,
        UPPER(TRIM(r.category)) AS category,
        COALESCE(NULLIF(TRIM(r.brand), ''), 'UNKNOWN') AS brand,
        COALESCE(TRY_TO_DOUBLE(r.unit_price), 0) AS unit_price,
        COALESCE(TRY_TO_NUMBER(r.stock_quantity), 0) AS stock_quantity,
        CASE WHEN UPPER(TRIM(r.is_active)) IN ('Y', 'YES', '1', 'TRUE') THEN TRUE ELSE FALSE END AS is_active,
        TRY_TO_DATE(r.created_date, 'DD-MM-YYYY') AS created_date,
        ROW_NUMBER() OVER (PARTITION BY 'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(r.product_id)), '[^0-9]', ''), 4, '0') ORDER BY r.created_date DESC) AS rn
    FROM PUBLIC.raw_products r
    WHERE 'PRD' || LPAD(REGEXP_REPLACE(UPPER(TRIM(r.product_id)), '[^0-9]', ''), 4, '0') IN (
        SELECT DISTINCT f.product_id
        FROM VALIDATED.validated_orders f
        LEFT JOIN VALIDATED.validated_products p ON f.product_id = p.product_id
        WHERE p.product_id IS NULL
    )
) WHERE rn = 1;


-- SECTION 9: VALIDATED LAYER - FILL ZERO PRICES & STOCK WITH CATEGORY AVERAGES


UPDATE VALIDATED.validated_products p
SET unit_price = ROUND(avg_tbl.avg_price * (0.8 + UNIFORM(0::FLOAT, 0.4::FLOAT, RANDOM())), 2)
FROM (
    SELECT category, AVG(CASE WHEN unit_price > 0 THEN unit_price END) AS avg_price
    FROM VALIDATED.validated_products GROUP BY category
) avg_tbl
WHERE p.unit_price <= 0 AND p.category = avg_tbl.category;

UPDATE VALIDATED.validated_products p
SET stock_quantity = ROUND(avg_tbl.avg_stock * (0.8 + UNIFORM(0::FLOAT, 0.4::FLOAT, RANDOM())))
FROM (
    SELECT category, AVG(CASE WHEN stock_quantity > 0 THEN stock_quantity END) AS avg_stock
    FROM VALIDATED.validated_products GROUP BY category
) avg_tbl
WHERE p.stock_quantity = 0 AND p.category = avg_tbl.category;


-- SECTION 10: VALIDATED LAYER - FORMAT PHONE NUMBERS


UPDATE VALIDATED.validated_customers
SET phone = CASE
    WHEN LENGTH(phone) = 10 THEN '+91 ' || phone
    WHEN LENGTH(phone) = 12 AND phone LIKE '91%' THEN '+91 ' || SUBSTR(phone, 3)
    ELSE '+91 ' || phone
END
WHERE phone IS NOT NULL;


-- SECTION 11: CURATED SCHEMA & DIMENSION TABLES


CREATE SCHEMA IF NOT EXISTS CURATED;

CREATE OR REPLACE TABLE CURATED.dim_customers AS
SELECT
    customer_id,
    CONCAT(first_name, ' ', last_name) AS full_name,
    email,
    phone,
    region,
    city,
    signup_date,
    customer_segment,
    age
FROM VALIDATED.validated_customers;

CREATE OR REPLACE TABLE CURATED.dim_products AS
SELECT
    product_id,
    product_name,
    category,
    brand,
    unit_price,
    stock_quantity,
    is_active,
    created_date
FROM VALIDATED.validated_products;

CREATE OR REPLACE TABLE CURATED.dim_date AS
SELECT
    DATEADD(DAY, SEQ4(), '2020-01-01') AS full_date,
    DAYOFWEEK(full_date) AS day_of_week,
    DAYNAME(full_date) AS day_name,
    MONTH(full_date) AS month,
    MONTHNAME(full_date) AS month_name,
    QUARTER(full_date) AS quarter,
    YEAR(full_date) AS year
FROM TABLE(GENERATOR(ROWCOUNT => 3653));


-- SECTION 12: CURATED LAYER - FACT TABLE


CREATE OR REPLACE TABLE CURATED.fact_orders AS
SELECT
    o.order_id,
    o.customer_id,
    o.product_id,
    d.full_date AS order_date,
    CASE 
        WHEN o.currency = 'USD' THEN o.order_amount * 83.5
        ELSE o.order_amount
    END AS order_amount_inr,
    o.quantity,
    o.discount_amount,
    o.order_status,
    o.payment_method,
    o.delivery_address,
    o.order_timestamp
FROM VALIDATED.validated_orders o
LEFT JOIN CURATED.dim_date d
    ON o.order_date = d.full_date;


-- SECTION 13: KPIs & DELIVERABLES

-- KPI 1: Total Revenue (completed orders only)
SELECT
    ROUND(SUM(order_amount_inr), 2) AS total_revenue,
    COUNT(*) AS total_orders,
    ROUND(AVG(order_amount_inr), 2) AS avg_order_value
FROM CURATED.fact_orders
WHERE order_status = 'COMPLETED';

-- KPI 2: Customer Lifetime Value (CLV)
SELECT
    f.customer_id,
    c.full_name,
    c.customer_segment,
    COUNT(f.order_id) AS total_orders,
    ROUND(SUM(f.order_amount_inr), 2) AS lifetime_value,
    ROUND(AVG(f.order_amount_inr), 2) AS avg_order_value,
    MIN(f.order_date)::DATE AS first_order,
    MAX(f.order_date)::DATE AS last_order
FROM CURATED.fact_orders f
JOIN CURATED.dim_customers c ON f.customer_id = c.customer_id
GROUP BY f.customer_id, c.full_name, c.customer_segment
ORDER BY lifetime_value DESC;

-- KPI 3: Conversion Rate (completed orders / total orders)
SELECT
    ROUND(
        COUNT(CASE WHEN order_status = 'COMPLETED' THEN 1 END) * 100.0
        / COUNT(*), 2
    ) AS conversion_rate_pct,
    COUNT(CASE WHEN order_status = 'COMPLETED' THEN 1 END) AS completed_orders,
    COUNT(*) AS total_orders
FROM CURATED.fact_orders;

-- KPI 4: Top Selling Products (by revenue and quantity)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.brand,
    COUNT(f.order_id) AS total_orders,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.order_amount_inr), 2) AS total_revenue
FROM CURATED.fact_orders f
JOIN CURATED.dim_products p ON f.product_id = p.product_id
WHERE f.order_status = 'COMPLETED'
GROUP BY p.product_id, p.product_name, p.category, p.brand
ORDER BY total_revenue DESC
LIMIT 10;

-- KPI 5: Cart Abandonment Rate
SELECT
    ROUND(
        COUNT(CASE WHEN order_status = 'ABANDONED' THEN 1 END) * 100.0
        / COUNT(*), 2
    ) AS abandonment_rate_pct,
    COUNT(CASE WHEN order_status = 'ABANDONED' THEN 1 END) AS abandoned_orders,
    COUNT(*) AS total_orders
FROM CURATED.fact_orders;

SELECT * FROM VALIDATED.VALIDATED_ORDERS;