from enum import StrEnum


class PersistenceResult(StrEnum):
    INSERTED = "inserted"
    DUPLICATE = "duplicate"
