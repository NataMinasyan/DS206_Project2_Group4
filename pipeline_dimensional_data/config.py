"""What the dimensional flow loads, and in which order."""
from pathlib import Path

SCHEMA = "dbo"

# Excel sheet -> staging table (order = load order)
STAGING_TABLES = {
    "Categories": "Staging_Raw_Categories",
    "Customers": "Staging_Raw_Customers",
    "Employees": "Staging_Raw_Employees",
    "OrderDetails": "Staging_Raw_OrderDetails",
    "Orders": "Staging_Raw_Orders",
    "Products": "Staging_Raw_Products",
    "Region": "Staging_Raw_Region",
    "Shippers": "Staging_Raw_Shippers",
    "Suppliers": "Staging_Raw_Suppliers",
    "Territories": "Staging_Raw_Territories",
}

DIMENSIONS = [  # executed in this order
    {"table": "Dim_Categories_SCD1", "staging_table": "Staging_Raw_Categories", "scd": "SCD1", "sql": "update_dim_Categories_SCD1.sql"},
    {"table": "Dim_Region_SCD4", "staging_table": "Staging_Raw_Region", "scd": "SCD4", "sql": "update_dim_Region_SCD4.sql", "history_table": "Dim_Region_SCD4_History"},
    {"table": "Dim_Territories_SCD4", "staging_table": "Staging_Raw_Territories", "scd": "SCD4", "sql": "update_dim_Territories_SCD4.sql", "history_table": "Dim_Territories_SCD4_History"},
    {"table": "Dim_Shippers_SCD1", "staging_table": "Staging_Raw_Shippers", "scd": "SCD1 with delete", "sql": "update_dim_Shippers_SCD1.sql"},
    {"table": "Dim_Suppliers_SCD3", "staging_table": "Staging_Raw_Suppliers", "scd": "SCD3 with delete", "sql": "update_dim_Suppliers_SCD3.sql"},
    {"table": "Dim_Employees_SCD1", "staging_table": "Staging_Raw_Employees", "scd": "SCD1 with delete", "sql": "update_dim_Employees_SCD1.sql"},
    {"table": "Dim_Customers_SCD2", "staging_table": "Staging_Raw_Customers", "scd": "SCD2", "sql": "update_dim_Customers_SCD2.sql"},
    {"table": "Dim_Products_SCD2", "staging_table": "Staging_Raw_Products", "scd": "SCD2", "sql": "update_dim_Products_SCD2.sql"},
]

FACT = {"table": "Fact_Orders", "sql": "update_fact.sql"}
FACT_ERROR = {"table": "Fact_Error", "sql": "update_fact_error.sql"}
# Staging date window: only orders with OrderDate in [start_date, end_date] (both ends
# inclusive) are staged, and only the order lines of those orders. Every other sheet is
# master data and is staged in full, because the dimensions need all of it.
ORDERS_SHEET = "Orders"
ORDER_DETAILS_SHEET = "OrderDetails"
ORDER_DATE_COLUMN = "OrderDate"
ORDER_ID_COLUMN = "OrderID"

QUERIES_DIR = Path(__file__).parent / "queries"
