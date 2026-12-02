r"""Показывает ход поиска исходных файлов и сверки тиков.

Модуль используется объединителем, который запускается из корня проекта

    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py
"""

import sys
from shutil import get_terminal_size
from time import monotonic


class Progress:
    """Показывает долю выполненного этапа и ограничивает частоту обновлений."""

    def __init__(self, title: str, total: int) -> None:
        """Подготавливает индикатор этапа title с общим числом задач total."""
        self.title = title
        self.total = total
        self.stream = sys.stdout
        self.is_terminal = self.stream.isatty()
        self.interval = 0.25 if self.is_terminal else 10.0
        self.updated_at = float("-inf")
        self.line_width = 0

    def show(self, done: int, detail: str = "", *, force: bool = False) -> None:
        """Выводит число завершённых задач done и detail о текущей, при force сразу."""
        now = monotonic()
        if not force and now - self.updated_at < self.interval:
            return
        self.updated_at = now
        filled = 20 * done // self.total if self.total else 20
        percent = 100 * done // self.total if self.total else 100
        bar = "#" * filled + "-" * (20 - filled)
        line = f"{self.title} [{bar}] {done}/{self.total} ({percent}%)"
        if detail:
            line += f"  {detail}"
        if self.is_terminal:
            width = max(1, get_terminal_size(fallback=(100, 24)).columns - 1)
            line = line[:width]
            self.stream.write("\r" + line.ljust(min(width, self.line_width)))
            self.line_width = len(line)
        else:
            self.stream.write(line + "\n")
        self.stream.flush()

    def close(self) -> None:
        """Завершает текущую строку в терминале перед следующим сообщением."""
        if self.line_width:
            self.stream.write("\n")
            self.stream.flush()
            self.line_width = 0
