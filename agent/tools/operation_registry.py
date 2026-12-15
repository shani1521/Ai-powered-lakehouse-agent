GENERIC_OPERATIONS = {
    "bronze": {"read_file", "write_bronze"},
    "silver": {
        "remove_duplicates",
        "remove_nulls",
        "trim_string_columns",
        "standardize_categorical_column",
        "validate_numeric_range",
        "write_silver",
    },
    "gold": {"aggregate_data", "write_gold"},
}

LEGACY_OPERATIONS = {
    "bronze": {"read_csv", "read_json", "read_parquet", "write_bronze"},
    "silver": {
        "remove_duplicates",
        "remove_null_customer_id",
        "trim_strings",
        "standardize_country",
        "validate_age",
        "write_silver",
    },
    "gold": {"aggregate_by_country", "write_gold"},
}


def get_allowed_operations(layer: str) -> set:
    """Return all supported operation names for a layer."""

    if layer not in GENERIC_OPERATIONS:
        raise ValueError(f"Unsupported pipeline layer: {layer}")

    return GENERIC_OPERATIONS[layer] | LEGACY_OPERATIONS[layer]
