def validate_row_count(source_count, bronze_count):

    if source_count != bronze_count:
        raise ValueError("Row count mismatch")

    return True