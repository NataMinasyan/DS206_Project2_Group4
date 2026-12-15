/* ============================================================================
   update_fact_error.sql
   Loads Fact_Error: valid order lines that could NOT enter Fact_Orders because a
   natural key is missing or does not match any dimension member.

   Placeholders : {database}, {schema}, {table} (= Fact_Error)
   Parameters   : @execution_id, @start_date, @end_date (inclusive window on OrderDate)
   Counters     : @rows_read, @rows_inserted, @rows_updated, @rows_deleted

   error_reason lists every failed lookup, separated by ';':
     ORDER_NOT_FOUND:<OrderID>        the line's order is missing (or was quarantined)
     CUSTOMER_NOT_FOUND:<id|NULL>     EMPLOYEE_NOT_FOUND:<id|NULL>
     SHIPPER_NOT_FOUND:<id|NULL>      TERRITORY_NOT_FOUND:<id|NULL>
     PRODUCT_NOT_FOUND:<id>
   Scope: lines whose order date is in the window, plus lines without an order
   (they have no date, so they are re-checked on every run).
   Self-healing: a line that resolves now is no longer in the source and is deleted
   from Fact_Error. Runs after all dimensions and after update_fact.sql.
   ============================================================================ */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR
                       WHERE staging_raw_table_name = 'Staging_Raw_OrderDetails');
DECLARE @changes TABLE (merge_action NVARCHAR(10) NOT NULL);

DROP TABLE IF EXISTS #error_lines;

/* 1. every valid order line in scope, with the result of each key lookup */
SELECT  od.staging_raw_id_sk,
        od.OrderID, od.ProductID,
        od.UnitPrice, od.Quantity, od.Discount,
        o.OrderID AS order_found,
        qo.OrderID AS order_quarantined,
        o.CustomerID, o.EmployeeID, o.ShipVia, o.TerritoryID,
        COALESCE(o.OrderDate, qo.OrderDate) AS OrderDate,
        cus.Customer_TABLE_SK,
        prd.Product_TABLE_SK,
        emp.Employee_DURABLE_SK,
        shp.Shipper_DURABLE_SK,
        ter.Territory_DURABLE_SK
INTO    #error_lines
FROM        {database}.{schema}.Staging_Raw_OrderDetails AS od
LEFT JOIN   {database}.{schema}.Staging_Raw_Orders       AS o
        ON  o.OrderID = od.OrderID AND o.is_quarantined = 0
-- the order exists but failed validation: report it as quarantined (not "not found")
-- and use its date, so the line belongs to that order's window only
OUTER APPLY (SELECT TOP 1 q.OrderID, q.OrderDate
             FROM   {database}.{schema}.Staging_Raw_Orders AS q
             WHERE  o.OrderID IS NULL AND q.OrderID = od.OrderID AND q.is_quarantined = 1
             ORDER BY q.staging_raw_id_sk) AS qo
LEFT JOIN   {database}.{schema}.Dim_Customers_SCD2       AS cus
        ON  cus.CustomerID_NK = o.CustomerID AND cus.IsCurrent = 1
LEFT JOIN   {database}.{schema}.Dim_Products_SCD2        AS prd
        ON  prd.ProductID_NK = od.ProductID AND prd.IsCurrent = 1
LEFT JOIN   {database}.{schema}.Dim_Employees_SCD1       AS emp
        ON  emp.EmployeeID_NK = o.EmployeeID
LEFT JOIN   {database}.{schema}.Dim_Shippers_SCD1        AS shp
        ON  shp.ShipperID_NK = o.ShipVia
LEFT JOIN   {database}.{schema}.Dim_Territories_SCD4     AS ter
        ON  ter.TerritoryID_NK = o.TerritoryID
WHERE   od.is_quarantined = 0
  AND  (o.OrderDate BETWEEN @start_date AND @end_date                         -- valid order in the window
        OR (o.OrderID IS NULL AND (qo.OrderDate IS NULL                       -- no order, or a quarantined
                                   OR qo.OrderDate BETWEEN @start_date AND @end_date)));  -- one in the window

/* 2. build the reason; keep only lines with at least one failed lookup */
DROP TABLE IF EXISTS #error_src;

SELECT  e.*
INTO    #error_src
FROM (
    SELECT  l.staging_raw_id_sk, l.OrderID, l.ProductID,
            l.CustomerID, l.EmployeeID, l.ShipVia, l.TerritoryID, l.OrderDate,
            l.UnitPrice, l.Quantity, l.Discount,
            CAST(CONCAT_WS(';',
                CASE WHEN l.order_found IS NULL AND l.order_quarantined IS NOT NULL
                     THEN 'ORDER_QUARANTINED:' + CAST(l.OrderID AS NVARCHAR(20)) END,
                CASE WHEN l.order_found IS NULL AND l.order_quarantined IS NULL
                     THEN 'ORDER_NOT_FOUND:' + CAST(l.OrderID AS NVARCHAR(20)) END,
                CASE WHEN l.order_found IS NOT NULL AND l.Customer_TABLE_SK IS NULL
                     THEN 'CUSTOMER_NOT_FOUND:' + ISNULL(l.CustomerID, 'NULL') END,
                CASE WHEN l.order_found IS NOT NULL AND l.Employee_DURABLE_SK IS NULL
                     THEN 'EMPLOYEE_NOT_FOUND:' + ISNULL(CAST(l.EmployeeID AS NVARCHAR(20)), 'NULL') END,
                CASE WHEN l.order_found IS NOT NULL AND l.Shipper_DURABLE_SK IS NULL
                     THEN 'SHIPPER_NOT_FOUND:' + ISNULL(CAST(l.ShipVia AS NVARCHAR(20)), 'NULL') END,
                CASE WHEN l.order_found IS NOT NULL AND l.Territory_DURABLE_SK IS NULL
                     THEN 'TERRITORY_NOT_FOUND:' + ISNULL(l.TerritoryID, 'NULL') END,
                CASE WHEN l.Product_TABLE_SK IS NULL
                     THEN 'PRODUCT_NOT_FOUND:' + ISNULL(CAST(l.ProductID AS NVARCHAR(20)), 'NULL') END
            ) AS NVARCHAR(500)) AS error_reason
    FROM #error_lines AS l
) AS e
WHERE e.error_reason <> '';

SELECT @rows_read = COUNT(*) FROM #error_src;

/* 3. MERGE: insert new errors, update changed ones, delete healed ones */
MERGE {database}.{schema}.{table} AS DST
USING #error_src AS SRC
   ON DST.OrderID_NK = SRC.OrderID
  AND DST.ProductID_NK = SRC.ProductID
WHEN MATCHED AND EXISTS (
        SELECT SRC.CustomerID, SRC.EmployeeID, SRC.ShipVia, SRC.TerritoryID, SRC.OrderDate,
               SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.error_reason
        EXCEPT
        SELECT DST.CustomerID_NK, DST.EmployeeID_NK, DST.ShipVia_NK, DST.TerritoryID_NK, DST.OrderDate,
               DST.UnitPrice, DST.Quantity, DST.Discount, DST.error_reason)
THEN UPDATE SET
        DST.CustomerID_NK     = SRC.CustomerID,
        DST.EmployeeID_NK     = SRC.EmployeeID,
        DST.ShipVia_NK        = SRC.ShipVia,
        DST.TerritoryID_NK    = SRC.TerritoryID,
        DST.OrderDate         = SRC.OrderDate,
        DST.UnitPrice         = SRC.UnitPrice,
        DST.Quantity          = SRC.Quantity,
        DST.Discount          = SRC.Discount,
        DST.error_reason      = SRC.error_reason,
        DST.SOR_SK_FK         = @sor_sk,
        DST.staging_raw_id_sk = SRC.staging_raw_id_sk,
        DST.updated_at        = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN
    INSERT (OrderID_NK, ProductID_NK, CustomerID_NK, EmployeeID_NK, ShipVia_NK, TerritoryID_NK,
            OrderDate, UnitPrice, Quantity, Discount, error_reason, SOR_SK_FK, staging_raw_id_sk)
    VALUES (SRC.OrderID, SRC.ProductID, SRC.CustomerID, SRC.EmployeeID, SRC.ShipVia, SRC.TerritoryID,
            SRC.OrderDate, SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.error_reason, @sor_sk, SRC.staging_raw_id_sk)
WHEN NOT MATCHED BY SOURCE
     AND (DST.OrderDate IS NULL OR DST.OrderDate BETWEEN @start_date AND @end_date) THEN
    DELETE
OUTPUT $action INTO @changes (merge_action);

SELECT @rows_inserted = COUNT(*) FROM @changes WHERE merge_action = 'INSERT';
SELECT @rows_updated  = COUNT(*) FROM @changes WHERE merge_action = 'UPDATE';
SELECT @rows_deleted  = COUNT(*) FROM @changes WHERE merge_action = 'DELETE';

DROP TABLE IF EXISTS #error_lines;
DROP TABLE IF EXISTS #error_src;

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted,
       @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
