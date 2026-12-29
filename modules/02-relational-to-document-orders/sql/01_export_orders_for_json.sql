-- =============================================================================
-- Module 02 - Step 1: Relational-to-Document JSON Export (SQL Server T-SQL)
-- Source Schema: BikeStores (sales.orders, sales.order_items, production.*)
-- Author:        @Blkphxenix
-- =============================================================================
-- Engineering Note:
-- Exporting via T-SQL `FOR JSON PATH` preserves integer BSON-ready types
-- (order_id, customer_id, order_status, store_id) and omits NULL attributes
-- (such as `shipped_date` on unshipped or rejected orders), avoiding flat CSV
-- type-coercion errors during MongoDB Compass / mongoimport ingestion.
-- =============================================================================

-- 1. Flat Order Header JSON Export (1,615 rows -> JSON array)
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    CONVERT(VARCHAR(10), o.order_date, 23)    AS order_date,
    CONVERT(VARCHAR(10), o.required_date, 23) AS required_date,
    CONVERT(VARCHAR(10), o.shipped_date, 23)  AS shipped_date,
    o.store_id,
    o.staff_id
FROM sales.orders AS o
ORDER BY o.order_id ASC
FOR JSON PATH;

-- 2. Idiomatic Embedded Document Export (Order Header + Nested Line Items)
-- Eliminates 3-table relational JOINs on read-heavy order detail lookups
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    CONVERT(VARCHAR(10), o.order_date, 23)    AS order_date,
    CONVERT(VARCHAR(10), o.required_date, 23) AS required_date,
    CONVERT(VARCHAR(10), o.shipped_date, 23)  AS shipped_date,
    o.store_id,
    o.staff_id,
    (
        SELECT
            oi.item_id,
            c.category_name AS category,
            oi.quantity,
            CAST(oi.list_price AS DECIMAL(10, 2)) AS unit_price,
            CAST(oi.discount AS DECIMAL(4, 2))    AS discount
        FROM sales.order_items AS oi
        INNER JOIN production.products AS p
            ON oi.product_id = p.product_id
        INNER JOIN production.categories AS c
            ON p.category_id = c.category_id
        WHERE oi.order_id = o.order_id
        ORDER BY oi.item_id ASC
        FOR JSON PATH
    ) AS items
FROM sales.orders AS o
ORDER BY o.order_id ASC
FOR JSON PATH;
