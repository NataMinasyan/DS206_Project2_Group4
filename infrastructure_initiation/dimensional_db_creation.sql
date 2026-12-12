/* ============================================================================
   dimensional_db_creation.sql  (DS 206 Group Project 2 - Group 4)
   Creates the empty ORDER_DDS database. Idempotent: safe to re-run.
   ============================================================================ */
IF DB_ID(N'ORDER_DDS') IS NULL
BEGIN
    CREATE DATABASE ORDER_DDS;
END;
GO

ALTER DATABASE ORDER_DDS SET RECOVERY SIMPLE;
GO
