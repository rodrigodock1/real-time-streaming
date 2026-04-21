import dramatiq

from broker import redis_broker  # noqa: F401 — ensures broker is configured


@dramatiq.actor(max_retries=3)
def calculate(payload: dict):
    """
    Receives a JSON payload, performs a simple calculation, and logs the result.

    Expected payload shape:
        {"operation": "sum" | "avg" | "product", "values": [number, ...]}

    Supported operations:
        sum     — returns the sum of all values
        avg     — returns the arithmetic mean
        product — returns the product of all values
    """
    operation = payload.get("operation")
    values = payload.get("values", [])

    if not operation or not values:
        raise ValueError("Payload must contain 'operation' and 'values'")

    if operation == "sum":
        result = sum(values)
    elif operation == "avg":
        result = sum(values) / len(values)
    elif operation == "product":
        result = 1
        for v in values:
            result *= v
    else:
        raise ValueError(f"Unknown operation: {operation}")

    print(f"[calculate] operation={operation} values={values} → result={result}")
    return result
