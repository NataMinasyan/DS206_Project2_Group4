/* Summary of the most recent pipeline run (run after the pipeline; see README). */
SET NOCOUNT ON;
-- select the database with the client (sqlcmd -d ...): docker = ORDER_DDS_DOCKER, local = ORDER_DDS
SELECT @@SERVERNAME AS server_name, DB_NAME() AS database_name;

DECLARE @run UNIQUEIDENTIFIER = (SELECT TOP 1 execution_id FROM audit.pipeline_runs ORDER BY started_at DESC);

PRINT '=== 1. LAST RUN ===';
SELECT execution_id, status, start_date_param, end_date_param, started_at, ended_at, LEFT(error_message, 160) AS error_message
FROM audit.pipeline_runs WHERE execution_id = @run;

PRINT '=== 2. TASKS (status / counters) ===';
SELECT task_log_id AS id, task_name, status, rows_read, rows_inserted AS ins, rows_updated AS upd, rows_deleted AS del,
       rows_quarantined AS quar, LEFT(error_message, 90) AS error
FROM audit.task_logs WHERE execution_id = @run ORDER BY task_log_id;

PRINT '=== 3. QUARANTINED BY PYDANTIC (rows rejected by the validators) ===';
SELECT source_table, staging_raw_id_sk AS row_id, LEFT(error_details, 140) AS reasons
FROM audit.quarantine WHERE execution_id = @run ORDER BY quarantine_id;

PRINT '=== 4. FACT_ERROR (valid rows whose keys do not resolve) ===';
SELECT OrderID_NK AS OrderID, ProductID_NK AS ProductID, error_reason FROM dbo.Fact_Error ORDER BY OrderID_NK, ProductID_NK;

PRINT '=== 5. ROW COUNTS ===';
SELECT 'Staging_Raw_* total / quarantined' AS what,
       (SELECT COUNT(*) FROM dbo.Staging_Raw_OrderDetails) + (SELECT COUNT(*) FROM dbo.Staging_Raw_Orders) AS orders_and_lines,
       (SELECT COUNT(*) FROM dbo.Staging_Raw_OrderDetails WHERE is_quarantined = 1) + (SELECT COUNT(*) FROM dbo.Staging_Raw_Orders WHERE is_quarantined = 1) AS quarantined
UNION ALL SELECT 'Fact_Orders', COUNT(*), NULL FROM dbo.Fact_Orders
UNION ALL SELECT 'Fact_Error',  COUNT(*), NULL FROM dbo.Fact_Error
UNION ALL SELECT 'Dim_Customers_SCD2 (current)', COUNT(*), NULL FROM dbo.Dim_Customers_SCD2 WHERE IsCurrent = 1
UNION ALL SELECT 'Dim_Products_SCD2 (current)',  COUNT(*), NULL FROM dbo.Dim_Products_SCD2 WHERE IsCurrent = 1
UNION ALL SELECT 'Dim_Region_SCD4_History', COUNT(*), NULL FROM dbo.Dim_Region_SCD4_History
UNION ALL SELECT 'Dim_Territories_SCD4_History', COUNT(*), NULL FROM dbo.Dim_Territories_SCD4_History;
