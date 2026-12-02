r"""Проверяет вывод крайних строк тиковых Parquet в консоль.

Запуск из корня проекта

    python -m unittest discover -s tests -p test_show_tick_parquet_samples.py
"""

import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from tick_data_merged.show_tick_parquet_samples import main


class ShowTickParquetSamplesTests(unittest.TestCase):
    """Создаёт небольшие Parquet и проверяет порядок строк программы просмотра."""

    def setUp(self):
        """Подготавливает временный архив и начало тестовой временной шкалы."""
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.start = datetime(2026, 12, 1, 10)

    def write(self, name, first, count):
        """Записывает count строк начиная с first в файл name с группами по три строки."""
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        indices = list(range(first, first + count))
        table = pa.table({"ts_msk": [self.start + timedelta(seconds=index) for index in indices],
                          "price": [1000 + index for index in indices]})
        pq.write_table(table, path, row_group_size=3)
        return path

    def run_viewer(self, *args):
        """Запускает просмотр с аргументами args и возвращает два списка цен из консоли."""
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(list(args)), 0)
        first, last = output.getvalue().split("Первые строки\n")[1].split("Последние строки\n")
        return self.prices(first), self.prices(last)

    def prices(self, text):
        """Извлекает значения колонки price из таблицы text."""
        header, *rows = [line.split("|") for line in text.splitlines() if "|" in line]
        index = [column.strip() for column in header].index("price")
        return [int(row[index]) for row in rows]

    def test_file_edges_across_row_groups(self):
        """Для одного файла возвращает первые и последние пять строк из нескольких групп."""
        path = self.write("sample.parquet", 0, 13)
        self.assertEqual(self.run_viewer(str(path)), (list(range(1000, 1005)), list(range(1008, 1013))))

    def test_history_edges_at_contract_rollover(self):
        """Выбирает края истории с двух дат и учитывает оба контракта в день перехода."""
        self.write("MIX/2026/12/2026-12-01_MXZ6.parquet", 0, 8)
        self.write("MIX/2026/12/2026-12-01_MXH7.parquet", 8, 2)
        self.write("MIX/2026/12/2026-12-02_MXH7.parquet", 86_400, 2)
        self.assertEqual(self.run_viewer("--root", str(self.root)),
                         (list(range(1000, 1005)), [1007, 1008, 1009, 87_400, 87_401]))


if __name__ == "__main__":
    unittest.main()
