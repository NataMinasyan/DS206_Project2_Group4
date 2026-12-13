/* ============================================================================
   update_fact.sql
   Loads Fact_Orders (SNAPSHOT, grain = one order line: OrderID + ProductID) with a MERGE.

   Placeholders : {database}, {schema}, {table} (= Fact_Orders)
   Parameters   : @execution_id, @start_date, @end_date (inclusive window on OrderDate)
   Counters     : @rows_read, @rows_inserted, @rows_updated, @rows_deleted
                  (declared by the calling task; returned by the last SELECT)

   Rules
   - Source = valid (is_quarantined = 0) order lines joined with their valid order,
     OrderDate inside the window.
   - Dimension keys: CURRENT version of the SCD2 dimensions (IsCurrent = 1),
     durable keys of the SCD1 / SCD4 dimensions. A line is loaded only when every
     key resolves; the others are routed to Fact_Error by update_fact_error.sql.
   - Snapshot inside the window: new lines are inserted, changed lines updated,
     lines that disappeared (or no longer resolve) are deleted.
   - LineTotal = UnitPrice * Quantity * (1 - Discount).
     Freight is stored per order, so it is split over the order's lines pro-rata to
     LineTotal (equal split if the order total is 0); the parts add up to the freight.
   - Idempotent: a second run with the same data changes 0 rows.
   ============================================================================ */
SET NOCOUNT ON;

DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database}.{schema}.Dim_SOR
                       WHERE staging_raw_table_name = 'Staging_Raw_OrderDetails');
DECLARE @changes TABLE (merge_action NVARCHAR(10) NOT NULL);

DROP TABLE IF EXISTS #fact_lines;

/* 1. valid order lines in the window, with every dimension key looked up */
SELECT  od.staging_raw_id_sk,
        od.OrderID,
        od.ProductID,
        o.OrderDate, o.RequiredDate, o.ShippedDate,
        o.Freight,
        od.UnitPrice, od.Quantity, od.Discount,
        CAST(od.UnitPrice * od.Quantity * (1 - od.Discount) AS DECIMAL(19,4)) AS LineTotal,
        cus.Customer_TABLE_SK,
        prd.Product_TABLE_SK,
        emp.Employee_DURABLE_SK,
        shp.Shipper_DURABLE_SK,
        ter.Territory_DURABLE_SK
INTO    #fact_lines
FROM        {database}.{schema}.Staging_Raw_OrderDetails AS od
INNER JOIN  {database}.{schema}.Staging_Raw_Orders       AS o
        ON  o.OrderID = od.OrderID
       AND  o.is_quarantined = 0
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
  AND   o.OrderDate BETWEEN @start_date AND @end_date;

SELECT @rows_read = COUNT(*) FROM #fact_lines;

/* 2. keep only fully resolved lines, compute date keys and the freight split */
DROP TABLE IF EXISTS #fact_src;

SELECT  l.staging_raw_id_sk,
        l.OrderID, l.ProductID,
        l.Customer_TABLE_SK, l.Employee_DURABLE_SK, l.Product_TABLE_SK,
        l.Shipper_DURABLE_SK, l.Territory_DURABLE_SK,
        l.OrderDate, l.RequiredDate, l.ShippedDate,
        CONVERT(INT, CONVERT(VARCHAR(8), l.OrderDate, 112))    AS OrderDate_SK,
        CONVERT(INT, CONVERT(VARCHAR(8), l.RequiredDate, 112)) AS RequiredDate_SK,
        CONVERT(INT, CONVERT(VARCHAR(8), l.ShippedDate, 112))  AS ShippedDate_SK,
        l.UnitPrice, l.Quantity, l.Discount, l.LineTotal,
        CAST(CASE WHEN t.order_total > 0
                  THEN ISNULL(l.Freight, 0) * l.LineTotal / t.order_total
                  ELSE ISNULL(l.Freight, 0) / t.line_count
             END AS DECIMAL(19,4)) AS Freight_Allocated
INTO    #fact_src
FROM    #fact_lines AS l
INNER JOIN (SELECT OrderID, SUM(LineTotal) AS order_total, COUNT(*) AS line_count
            FROM #fact_lines GROUP BY OrderID) AS t
        ON t.OrderID = l.OrderID
WHERE   l.Customer_TABLE_SK    IS NOT NULL
  AND   l.Product_TABLE_SK     IS NOT NULL
  AND   l.Employee_DURABLE_SK  IS NOT NULL
  AND   l.Shipper_DURABLE_SK   IS NOT NULL
  AND   l.Territory_DURABLE_SK IS NOT NULL;

/* 3. snapshot MERGE for the window */
MERGE {database}.{schema}.{table} AS DST
USING #fact_src AS SRC
   ON DST.OrderID_NK = SRC.OrderID
  AND DST.ProductID_NK = SRC.ProductID
WHEN MATCHED AND EXISTS (
        SELECT SRC.Customer_TABLE_SK, SRC.Employee_DURABLE_SK, SRC.Product_TABLE_SK,
               SRC.Shipper_DURABLE_SK, SRC.Territory_DURABLE_SK,
               SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate,
               SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.LineTotal, SRC.Freight_Allocated
        EXCEPT
        SELECT DST.Customer_TABLE_SK, DST.Employee_DURABLE_SK, DST.Product_TABLE_SK,
               DST.Shipper_DURABLE_SK, DST.Territory_DURABLE_SK,
               DST.OrderDate, DST.RequiredDate, DST.ShippedDate,
               DST.UnitPrice, DST.Quantity, DST.Discount, DST.LineTotal, DST.Freight_Allocated)
THEN UPDATE SET
        DST.Customer_TABLE_SK    = SRC.Customer_TABLE_SK,
        DST.Employee_DURABLE_SK  = SRC.Employee_DURABLE_SK,
        DST.Product_TABLE_SK     = SRC.Product_TABLE_SK,
        DST.Shipper_DURABLE_SK   = SRC.Shipper_DURABLE_SK,
        DST.Territory_DURABLE_SK = SRC.Territory_DURABLE_SK,
        DST.OrderDate            = SRC.OrderDate,
        DST.RequiredDate         = SRC.RequiredDate,
        DST.ShippedDate          = SRC.ShippedDate,
        DST.OrderDate_SK         = SRC.OrderDate_SK,
        DST.RequiredDate_SK      = SRC.RequiredDate_SK,
        DST.ShippedDate_SK       = SRC.ShippedDate_SK,
        DST.UnitPrice            = SRC.UnitPrice,
        DST.Quantity             = SRC.Quantity,
        DST.Discount             = SRC.Discount,
        DST.LineTotal            = SRC.LineTotal,
        DST.Freight_Allocated    = SRC.Freight_Allocated,
        DST.SOR_SK_FK            = @sor_sk,
        DST.staging_raw_id_sk    = SRC.staging_raw_id_sk,
        DST.updated_at           = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN
    INSERT (OrderID_NK, ProductID_NK,
            Customer_TABLE_SK, Employee_DURABLE_SK, Product_TABLE_SK, Shipper_DURABLE_SK, Territory_DURABLE_SK,
            OrderDate, RequiredDate, ShippedDate, OrderDate_SK, RequiredDate_SK, ShippedDate_SK,
            UnitPrice, Quantity, Discount, LineTotal, Freight_Allocated,
            SOR_SK_FK, staging_raw_id_sk)
    VALUES (SRC.OrderID, SRC.ProductID,
            SRC.Customer_TABLE_SK, SRC.Employee_DURABLE_SK, SRC.Product_TABLE_SK, SRC.Shipper_DURABLE_SK, SRC.Territory_DURABLE_SK,
            SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate, SRC.OrderDate_SK, SRC.RequiredDate_SK, SRC.ShippedDate_SK,
            SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.LineTotal, SRC.Freight_Allocated,
            @sor_sk, SRC.staging_raw_id_sk)
WHEN NOT MATCHED BY SOURCE AND DST.OrderDate BETWEEN @start_date AND @end_date THEN
    DELETE
OUTPUT $action INTO @changes (merge_action);

SELECT @rows_inserted = COUNT(*) FROM @changes WHERE merge_action = 'INSERT';
SELECT @rows_updated  = COUNT(*) FROM @changes WHERE merge_action = 'UPDATE';
SELECT @rows_deleted  = COUNT(*) FROM @changes WHERE merge_action = 'DELETE';

DROP TABLE IF EXISTS #fact_lines;
DROP TABLE IF EXISTS #fact_src;

SELECT @rows_read AS rows_read, @rows_inserted AS rows_inserted,
       @rows_updated AS rows_updated, @rows_deleted AS rows_deleted;
