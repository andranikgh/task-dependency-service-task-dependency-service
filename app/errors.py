class StoreUnavailable(Exception):
    """The task store (MongoDB) cannot be reached right now. Mapped to
    HTTP 503 + Retry-After; never surfaced as a 500."""


class IndexBuildBlocked(Exception):
    """The unique index on `id` cannot be built for a reason that waiting
    will not fix (e.g. duplicate ids already in the collection, a conflicting
    index, missing privileges). Ingestion stays paused until an operator
    fixes it; the cause is logged and reported by /readyz."""


class UndeliverableDeadLetter(Exception):
    """A poison message can never be written to the dead-letter topic
    (e.g. too large, or not authorised). Retrying cannot help."""
