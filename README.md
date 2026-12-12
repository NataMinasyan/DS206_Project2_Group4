# DS206_Project2_Group4 – Dimensional Data Pipeline (ORDER_DDS)

DS 206 Group Project #2, Group 4. ETL from `raw_data_source.xlsx` into the SQL Server dimensional data store `ORDER_DDS`.
This README is a stub for the Dec 12 milestone; it will be completed with setup, CLI usage, data-quality rules,
audit schema and test instructions before submission.

## Group 4 dimensional model (Table 3)

| Dimension / Fact | Type |
|---|---|
| `Dim_Categories_SCD1` | SCD1 |
| `Dim_Customers_SCD2` | SCD2 (`ValidFrom` / `ValidTo` / `IsCurrent`) |
| `Dim_Employees_SCD1` | SCD1 with delete |
| `Dim_Products_SCD2` | SCD2 |
| `Dim_Region_SCD4` | SCD4 (current table + `Dim_Region_SCD4_History`) |
| `Dim_Shippers_SCD1` | SCD1 with delete |
| `Dim_Suppliers_SCD3` | SCD3 with delete (`City_Current` / `City_Prior`) |
| `Dim_Territories_SCD4` | SCD4 (current table + `Dim_Territories_SCD4_History`) |
| `Fact_Orders` | SNAPSHOT (grain: OrderID + ProductID) |
| `Fact_Error` | order lines rejected for missing / invalid natural keys |

## Database setup (Docker)

```bash
cp .env.example .env        # set a strong MSSQL_SA_PASSWORD
docker compose --env-file .env -f docker/docker-compose.yml up -d
docker compose --env-file .env -f docker/docker-compose.yml logs sqlserver-init   # "... initialised successfully"
```
`init_db.sh` runs, in order: `dimensional_db_creation.sql` → `staging_raw_table_creation.sql` → `dimensional_db_table_creation.sql`
(all idempotent). SQL Server is published on `localhost,14333` (user `sa`, database `ORDER_DDS_DOCKER`).

Without Docker, run the same three scripts with `sqlcmd -I` (or SSMS) against your own instance; they create `ORDER_DDS`.
