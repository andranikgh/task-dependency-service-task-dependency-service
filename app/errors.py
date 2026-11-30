class StoreUnavailable(Exception):
    """The task store (MongoDB) cannot be reached right now. Mapped to
    HTTP 503 + Retry-After; never surfaced as a 500."""
