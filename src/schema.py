"""Data contract and validation rules for e-commerce orders."""

REQUIRED_COLUMNS = ("order_id", "amount")

COLUMN_TYPES = {
    "order_id": "string",
    "customer_id": "string",
    "amount": "float64",
    "quantity": "Int64",
    "status": "string",
    "order_date": "datetime64[ns, UTC]",
}

DATE_FORMATS = (
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%d-%m-%Y",
    "%m/%d/%Y",
    "%Y-%m-%d %H:%M:%S",
)


def describe_rejection(reasons: list[str]) -> str:
    """Serialize validation reasons into an Athena-friendly string."""
    return "; ".join(reasons)
