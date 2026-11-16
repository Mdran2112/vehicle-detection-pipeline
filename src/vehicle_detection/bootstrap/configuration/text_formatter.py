import logging


class TextFormatter(logging.Formatter):
    def __init__(self) -> None:
        super().__init__("%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        details = [
            f"{field}={getattr(record, field)}"
            for field in ("event_id", "result", "errors")
            if hasattr(record, field)
        ]
        return " | ".join([message, *details])
