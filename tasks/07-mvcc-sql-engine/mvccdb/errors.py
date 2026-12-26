class DatabaseError(Exception):
    """Base error for mvccdb."""


class SyntaxErrorDB(DatabaseError):
    """Raised when SQL syntax is invalid."""


class SerializationError(DatabaseError):
    """Raised on MVCC write-write conflict or Serializable write-skew violation."""


class DeadlockError(SerializationError):
    """Raised when a transaction is aborted as a Wait-For Graph deadlock victim."""
