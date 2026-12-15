"""Pydantic data-quality validators for the staging raw tables (DS 206, Group 4).

They run right after staging ingestion and *before* any dimension / fact SQL.

How a bad batch is handled
--------------------------
* Row level: a record that breaks its schema is QUARANTINED. It is copied to
  ``audit.quarantine`` with field-level reasons, flagged ``is_quarantined = 1`` in the
  staging table (all downstream SQL ignores flagged rows) and logged as a warning.
* Severity: an error on a primary-key field (null, wrong type, duplicate) is CRITICAL,
  every other error is ERROR.
* Batch level: the batch is HALTED (``success=False``) when the staging table is empty
  or when the share of invalid rows is above ``max_invalid_ratio``.
* ``validate_staging_table`` never commits; the calling task owns the transaction.

Rules (strict mode: no "5" -> 5, no bool-as-int, no ISO string as a date; unknown
columns are rejected; surrounding whitespace is stripped; control characters other
than tab/CR/LF are rejected; text length is capped at the staging column size)
-----------------------------------------------------------------------------------
| Model             | Staging table            | Rules                                              |
|-------------------|--------------------------|----------------------------------------------------|
| CategoryRecord    | Staging_Raw_Categories   | CategoryID key; CategoryName required              |
| CustomerRecord    | Staging_Raw_Customers    | CustomerID ^[A-Z0-9]{1,10}$; CompanyName and       |
|                   |                          | Country required; PostalCode / Phone / Fax formats |
| EmployeeRecord    | Staging_Raw_Employees    | EmployeeID key; LastName, FirstName required;      |
|                   |                          | BirthDate <= today; HireDate <= today + 1 year;    |
|                   |                          | HireDate > BirthDate; age at hire >= 16;           |
|                   |                          | ReportsTo != EmployeeID; Extension digits only     |
| OrderDetailRecord | Staging_Raw_OrderDetails | OrderID, ProductID keys; UnitPrice > 0;            |
|                   |                          | Quantity >= 1; 0 <= Discount <= 1                  |
| OrderRecord       | Staging_Raw_Orders       | OrderID key; OrderDate required and in             |
|                   |                          | 1900-01-01..today; ShippedDate in the same range;  |
|                   |                          | RequiredDate <= today + 1 year; RequiredDate >=    |
|                   |                          | OrderDate; ShippedDate >= OrderDate; Freight >= 0; |
|                   |                          | CustomerID, EmployeeID, ShipVia, TerritoryID are   |
|                   |                          | type-checked but nullable: a missing or unknown    |
|                   |                          | key is NOT quarantined, it is routed to Fact_Error |
| ProductRecord     | Staging_Raw_Products     | ProductID key; ProductName required; UnitPrice and |
|                   |                          | stock counters >= 0; Discontinued is a real bool   |
| RegionRecord      | Staging_Raw_Region       | RegionID key; RegionDescription required           |
| ShipperRecord     | Staging_Raw_Shippers     | ShipperID key; CompanyName required; Phone format  |
| SupplierRecord    | Staging_Raw_Suppliers    | SupplierID key; CompanyName and Country required; |
|                   |                          | PostalCode / Phone / Fax formats                   |
| TerritoryRecord   | Staging_Raw_Territories  | TerritoryID alphanumeric; TerritoryDescription     |
|                   |                          | required; RegionID > 0                             |

Batch-wide rule: a primary key may appear only once per staging table. The first valid
occurrence wins, later ones are CRITICAL duplicates.
"""
import datetime as dt
import json
import logging
import re
from decimal import Decimal
from typing import Annotated, Any, Callable, ClassVar, Final, Optional

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    model_validator,
)

# --------------------------------------------------------------------------- #
# constants
# --------------------------------------------------------------------------- #
TECHNICAL_COLUMNS: Final = ("staging_raw_id_sk", "is_quarantined", "loaded_at",
                             "execution_id", "start_date_param", "end_date_param")

MIN_DATE: Final = dt.date(1900, 1, 1)
INT_MAX: Final = 2**31 - 1  # SQL Server INT
MIN_HIRE_AGE_YEARS: Final = 16

# every control character except tab (\x09), LF (\x0a) and CR (\x0d)
_CONTROL_CHARS: Final = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


# --------------------------------------------------------------------------- #
# reusable field types
# --------------------------------------------------------------------------- #
def _no_control_chars(value: str) -> str:
    if _CONTROL_CHARS.search(value):
        raise ValueError("contains control characters")
    return value


def _matches(pattern: str, description: str) -> Callable[[str], str]:
    compiled = re.compile(pattern)

    def check(value: str) -> str:
        if not compiled.fullmatch(value):
            raise ValueError(f"not a valid {description}")
        return value

    return check


def _date_not_after(days_ahead: int) -> Callable[[dt.date], dt.date]:
    """Date must lie in MIN_DATE .. today + days_ahead (today is read at validation time)."""

    def check(value: dt.date) -> dt.date:
        latest = dt.date.today() + dt.timedelta(days=days_ahead)
        if not MIN_DATE <= value <= latest:
            raise ValueError(f"date {value} is outside the allowed range {MIN_DATE}..{latest}")
        return value

    return check


def text(
    max_length: Optional[int],
    *,
    required: bool = False,
    pattern: Optional[str] = None,
    description: str = "value",
) -> Any:
    """Strict string sized like its staging column (``None`` = NVARCHAR(MAX)).

    ``required`` rejects empty strings; ``pattern`` is a regex that must match the
    whole value; control characters (other than tab / CR / LF) are always rejected.
    """
    parts: list[Any] = [
        str,
        StringConstraints(max_length=max_length, min_length=1 if required else 0),
        AfterValidator(_no_control_chars),
    ]
    if pattern:
        parts.append(AfterValidator(_matches(pattern, description)))
    return Annotated[tuple(parts)]


# keys and numbers (all strict through the model config)
Key = Annotated[int, Field(ge=1, le=INT_MAX)]
Count = Annotated[int, Field(ge=0, le=1_000_000)]
QuantityT = Annotated[int, Field(ge=1, le=1_000_000)]
Money = Annotated[Decimal, Field(ge=0, le=1_000_000, max_digits=19, decimal_places=4)]
PositiveMoney = Annotated[Decimal, Field(gt=0, le=1_000_000, max_digits=19, decimal_places=4)]
Fraction = Annotated[Decimal, Field(ge=0, le=1, max_digits=9, decimal_places=4)]

# dates: 1900-01-01 .. today (PastDate) or .. today + 1 year (PlannedDate)
PastDate = Annotated[dt.date, AfterValidator(_date_not_after(0))]
PlannedDate = Annotated[dt.date, AfterValidator(_date_not_after(366))]

# formats
_PHONE = (r"[0-9 ()+\-./xX]+", "phone number")
_POSTAL = (r"[A-Za-z0-9 \-]+", "postal code")
_COUNTRY = (r"[A-Za-z .'\-]+", "country name")

CustomerCodeT = text(10, required=True, pattern=r"[A-Z0-9]{1,10}", description="customer code (A-Z, 0-9)")
TerritoryCodeT = text(20, required=True, pattern=r"[A-Za-z0-9]+", description="territory code (letters/digits)")
PhoneT = text(50, pattern=_PHONE[0], description=_PHONE[1])
PostalCodeT = text(50, pattern=_POSTAL[0], description=_POSTAL[1])
CountryT = text(100, pattern=_COUNTRY[0], description=_COUNTRY[1])
RequiredCountryT = text(100, required=True, pattern=_COUNTRY[0], description=_COUNTRY[1])
ExtensionT = text(20, pattern=r"[0-9]+", description="phone extension (digits)")
# nullable foreign keys of Orders: type-checked only (an unknown value is routed to Fact_Error)
OrderCustomerRefT = text(10)
OrderTerritoryRefT = text(20)


# --------------------------------------------------------------------------- #
# models (one per staging table)
# --------------------------------------------------------------------------- #
class StagingModel(BaseModel):
    """Base class: strict types, unknown columns forbidden, whitespace stripped."""

    model_config = ConfigDict(strict=True, extra="forbid", str_strip_whitespace=True)

    primary_key: ClassVar[tuple[str, ...]]


class CategoryRecord(StagingModel):
    primary_key = ("CategoryID",)

    CategoryID: Key
    CategoryName: text(100, required=True)
    Description: Optional[text(500)]


class CustomerRecord(StagingModel):
    primary_key = ("CustomerID",)

    CustomerID: CustomerCodeT
    CompanyName: text(200, required=True)
    ContactName: Optional[text(200)]
    ContactTitle: Optional[text(200)]
    Address: Optional[text(300)]
    City: Optional[text(100)]
    Region: Optional[text(100)]
    PostalCode: Optional[PostalCodeT]
    Country: RequiredCountryT
    Phone: Optional[PhoneT]
    Fax: Optional[PhoneT]


def _age_in_years(born: dt.date, on: dt.date) -> int:
    return on.year - born.year - ((on.month, on.day) < (born.month, born.day))


class EmployeeRecord(StagingModel):
    primary_key = ("EmployeeID",)

    EmployeeID: Key
    LastName: text(100, required=True)
    FirstName: text(100, required=True)
    Title: Optional[text(200)]
    TitleOfCourtesy: Optional[text(50)]
    BirthDate: Optional[PastDate]
    HireDate: Optional[PlannedDate]
    Address: Optional[text(300)]
    City: Optional[text(100)]
    Region: Optional[text(100)]
    PostalCode: Optional[PostalCodeT]
    Country: Optional[CountryT]
    HomePhone: Optional[PhoneT]
    Extension: Optional[ExtensionT]
    Notes: Optional[text(None)]
    ReportsTo: Optional[Key]
    PhotoPath: Optional[text(500)]

    @model_validator(mode="after")
    def _hire_rules(self) -> "EmployeeRecord":
        if self.BirthDate and self.HireDate:
            if self.HireDate <= self.BirthDate:
                raise ValueError("HireDate must be after BirthDate")
            if _age_in_years(self.BirthDate, self.HireDate) < MIN_HIRE_AGE_YEARS:
                raise ValueError(f"employee was younger than {MIN_HIRE_AGE_YEARS} at HireDate")
        if self.ReportsTo is not None and self.ReportsTo == self.EmployeeID:
            raise ValueError("ReportsTo cannot be the employee's own EmployeeID")
        return self


class OrderDetailRecord(StagingModel):
    primary_key = ("OrderID", "ProductID")

    OrderID: Key
    ProductID: Key
    UnitPrice: PositiveMoney
    Quantity: QuantityT
    Discount: Fraction


class OrderRecord(StagingModel):
    primary_key = ("OrderID",)

    OrderID: Key
    # type-checked but nullable: missing / unknown keys go to Fact_Error (*_NOT_FOUND)
    CustomerID: Optional[OrderCustomerRefT]
    EmployeeID: Optional[Key]
    OrderDate: PastDate
    RequiredDate: Optional[PlannedDate]
    ShippedDate: Optional[PastDate]
    ShipVia: Optional[Key]
    Freight: Optional[Money]
    ShipName: Optional[text(200)]
    ShipAddress: Optional[text(300)]
    ShipCity: Optional[text(100)]
    ShipRegion: Optional[text(100)]
    ShipPostalCode: Optional[PostalCodeT]
    ShipCountry: Optional[CountryT]
    TerritoryID: Optional[OrderTerritoryRefT]

    @model_validator(mode="after")
    def _date_order(self) -> "OrderRecord":
        if self.RequiredDate is not None and self.RequiredDate < self.OrderDate:
            raise ValueError("RequiredDate cannot be before OrderDate")
        if self.ShippedDate is not None and self.ShippedDate < self.OrderDate:
            raise ValueError("ShippedDate cannot be before OrderDate")
        return self


class ProductRecord(StagingModel):
    primary_key = ("ProductID",)

    ProductID: Key
    ProductName: text(200, required=True)
    SupplierID: Optional[Key]
    CategoryID: Optional[Key]
    QuantityPerUnit: Optional[text(100)]
    UnitPrice: Optional[Money]
    UnitsInStock: Optional[Count]
    UnitsOnOrder: Optional[Count]
    ReorderLevel: Optional[Count]
    Discontinued: Optional[bool]


class RegionRecord(StagingModel):
    primary_key = ("RegionID",)

    RegionID: Key
    RegionDescription: text(100, required=True)
    RegionCategory: Optional[text(100)]
    RegionImportance: Optional[text(100)]


class ShipperRecord(StagingModel):
    primary_key = ("ShipperID",)

    ShipperID: Key
    CompanyName: text(200, required=True)
    Phone: Optional[PhoneT]


class SupplierRecord(StagingModel):
    primary_key = ("SupplierID",)

    SupplierID: Key
    CompanyName: text(200, required=True)
    ContactName: Optional[text(200)]
    ContactTitle: Optional[text(200)]
    Address: Optional[text(300)]
    City: Optional[text(100)]
    Region: Optional[text(100)]
    PostalCode: Optional[PostalCodeT]
    Country: RequiredCountryT
    Phone: Optional[PhoneT]
    Fax: Optional[PhoneT]
    HomePage: Optional[text(None)]


class TerritoryRecord(StagingModel):
    primary_key = ("TerritoryID",)

    TerritoryID: TerritoryCodeT
    TerritoryDescription: text(200, required=True)
    TerritoryCode: Optional[text(20)]
    RegionID: Key


MODELS: dict[str, type[StagingModel]] = {
    "Staging_Raw_Categories": CategoryRecord,
    "Staging_Raw_Customers": CustomerRecord,
    "Staging_Raw_Employees": EmployeeRecord,
    "Staging_Raw_OrderDetails": OrderDetailRecord,
    "Staging_Raw_Orders": OrderRecord,
    "Staging_Raw_Products": ProductRecord,
    "Staging_Raw_Region": RegionRecord,
    "Staging_Raw_Shippers": ShipperRecord,
    "Staging_Raw_Suppliers": SupplierRecord,
    "Staging_Raw_Territories": TerritoryRecord,
}


# --------------------------------------------------------------------------- #
# validation of a batch of rows
# --------------------------------------------------------------------------- #
def _errors_from(exc: ValidationError, primary_key: tuple[str, ...]) -> tuple[list[dict], str]:
    """Turn a Pydantic error into ``[{"field", "message"}]`` plus the row severity."""
    errors: list[dict] = []
    severity = "ERROR"
    for err in exc.errors():
        field_name = ".".join(str(part) for part in err["loc"]) or "<record>"
        if field_name in primary_key:
            severity = "CRITICAL"
        errors.append({"field": field_name, "message": err["msg"].removeprefix("Value error, ")})
    return errors, severity


def validate_records(staging_table: str, rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Validate rows of one staging table.

    Returns ``(valid_rows, invalid)``:

    * ``valid_rows``: the rows exactly as they were passed in.
    * ``invalid``: one item per rejected row, shaped
      ``{"staging_raw_id_sk", "key", "severity", "errors": [{"field", "message"}], "record"}``
      where ``record`` is the row without the technical columns.

    The technical columns (staging_raw_id_sk, is_quarantined, loaded_at and the run
    lineage columns execution_id, start_date_param, end_date_param) are removed
    before validation. If a primary key appears more than once, the first valid
    occurrence wins and later ones are rejected as CRITICAL.
    """
    if staging_table not in MODELS:
        raise KeyError(f"no validator registered for staging table {staging_table!r}")
    model = MODELS[staging_table]
    primary_key = model.primary_key

    valid_rows: list[dict] = []
    invalid: list[dict] = []
    seen_keys: set[tuple] = set()

    for row in rows:
        record = {k: v for k, v in row.items() if k not in TECHNICAL_COLUMNS}
        key = {name: record.get(name) for name in primary_key}
        row_id = row.get("staging_raw_id_sk")

        try:
            parsed = model.model_validate(record)
        except ValidationError as exc:
            errors, severity = _errors_from(exc, primary_key)
            invalid.append(
                {"staging_raw_id_sk": row_id, "key": key, "severity": severity, "errors": errors, "record": record}
            )
            continue

        # compare the cleaned (stripped) key values so "A " and "A" count as the same key
        key_values = tuple(getattr(parsed, name) for name in primary_key)
        if key_values in seen_keys:
            errors = [{"field": ",".join(primary_key), "message": f"duplicate primary key {key_values}"}]
            invalid.append(
                {"staging_raw_id_sk": row_id, "key": key, "severity": "CRITICAL", "errors": errors, "record": record}
            )
            continue
        seen_keys.add(key_values)
        valid_rows.append(row)

    return valid_rows, invalid


# --------------------------------------------------------------------------- #
# validation of a staging table in the database
# --------------------------------------------------------------------------- #
def _format_key(key: dict) -> str:
    return ", ".join(f"{name}={value}" for name, value in key.items())


def validate_staging_table(
    conn: Any,
    staging_table: str,
    execution_id: str,
    max_invalid_ratio: float,
    logger: Optional[logging.Logger] = None,
) -> dict:
    """Validate ``dbo.<staging_table>``, quarantine bad rows and report counts.

    Quarantined rows are written to ``audit.quarantine`` and flagged with
    ``is_quarantined = 1``. The function does NOT commit: the calling task commits on
    success and rolls back on ``success=False``.

    Returns ``{"success": bool, "rows_read": int, "rows_quarantined": int, "error": str | None}``.
    """
    log = logger or logging.getLogger(__name__)

    # the table name cannot be a bound parameter, so it must be a known staging table
    if staging_table not in MODELS:
        return {"success": False, "rows_read": 0, "rows_quarantined": 0,
                "error": f"unknown staging table {staging_table!r}"}

    cursor = conn.cursor()
    cursor.execute(f"SELECT * FROM dbo.{staging_table}")
    columns = [column[0] for column in cursor.description]
    rows = [dict(zip(columns, values)) for values in cursor.fetchall()]
    total = len(rows)

    if total == 0:
        return {"success": False, "rows_read": 0, "rows_quarantined": 0, "error": "staging table is empty"}

    _, invalid = validate_records(staging_table, rows)

    if invalid:
        quarantine_params = []
        for item in invalid:
            details = {"severity": item["severity"], "errors": item["errors"]}
            quarantine_params.append((
                execution_id,
                staging_table,
                item["staging_raw_id_sk"],
                json.dumps(item["record"], default=str),
                json.dumps(details, default=str),
            ))
            reasons = "; ".join(f"{e['field']}: {e['message']}" for e in item["errors"])
            log.warning(
                "QUARANTINED %s row %s key=%s severity=%s: %s",
                staging_table, item["staging_raw_id_sk"], _format_key(item["key"]), item["severity"], reasons,
            )

        cursor.executemany(
            "INSERT INTO audit.quarantine "
            "(execution_id, source_table, staging_raw_id_sk, record_json, error_details) "
            "VALUES (?, ?, ?, ?, ?)",
            quarantine_params,
        )
        cursor.executemany(
            f"UPDATE dbo.{staging_table} SET is_quarantined = 1 WHERE staging_raw_id_sk = ?",
            [(item["staging_raw_id_sk"],) for item in invalid],
        )

    if len(invalid) / total > max_invalid_ratio:
        return {
            "success": False,
            "rows_read": total,
            "rows_quarantined": len(invalid),
            "error": f"{len(invalid)}/{total} rows invalid (> {max_invalid_ratio * 100:g}%)",
        }

    return {"success": True, "rows_read": total, "rows_quarantined": len(invalid), "error": None}
