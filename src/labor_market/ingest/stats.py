"""Статистика прогона: то, что печатается в конце и возвращается наружу."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any

from labor_market.ingest.window import Action


@dataclass(slots=True)
class RunStats:
    """Счётчики одного прогона ingest. Мутируется по ходу, читается в конце."""

    run_id: str
    ingestion_date: date
    started_at: datetime
    finished_at: datetime | None = None

    windows_processed: int = 0
    splits: Counter[Action] = field(default_factory=Counter)
    pages_fetched: int = 0

    records_fetched: int = 0
    records_written: int = 0
    # Разные явления: внутри окна дубль означает сдвиг индекса источника между
    # страницами, между окнами — перекрытие границ разбиения.
    duplicates_within_window: int = 0
    duplicates_across_windows: int = 0
    # Окно отдало больше уникальных записей, чем обещал его total.
    records_over_total: int = 0

    http_errors: Counter[int] = field(default_factory=Counter)
    retries: int = 0
    # meta.total поменялся между страницами одного окна: источник живой,
    # выгрузку это не ломает, но знать об этом надо.
    total_drift: int = 0

    estimated_loss: int = 0
    lost_windows: list[str] = field(default_factory=list)

    @property
    def duration_seconds(self) -> float:
        if self.finished_at is None:
            return 0.0
        return (self.finished_at - self.started_at).total_seconds()

    def record_loss(self, window_label: str, found: int, limit: int) -> None:
        """Зафиксировать окно, из которого источник физически не отдаст всё.

        В метку идут оба числа. Без второго по отчёту не отличить потерю
        в три записи из тысячи от потери в половину окна, а это разница
        между дрейфом живого индекса и настоящим багом.
        """
        self.estimated_loss += max(found - limit, 0)
        self.lost_windows.append(f"{window_label} found={found} got={limit}")

    def as_log_kwargs(self) -> dict[str, Any]:
        """Плоский словарь для structlog — Counter'ы в JSON не сериализуются."""
        return {
            "run_id": self.run_id,
            "ingestion_date": self.ingestion_date.isoformat(),
            "duration_seconds": round(self.duration_seconds, 2),
            "windows_processed": self.windows_processed,
            "splits": {action.value: count for action, count in self.splits.items()},
            "pages_fetched": self.pages_fetched,
            "records_fetched": self.records_fetched,
            "records_written": self.records_written,
            "duplicates_within_window": self.duplicates_within_window,
            "duplicates_across_windows": self.duplicates_across_windows,
            "records_over_total": self.records_over_total,
            "http_errors": {str(code): count for code, count in self.http_errors.items()},
            "retries": self.retries,
            "total_drift": self.total_drift,
            "estimated_loss": self.estimated_loss,
            "lost_windows": self.lost_windows,
        }
