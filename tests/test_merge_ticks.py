r"""Проверяет объединение трёх источников и исключение текущего дня МСК.

Запуск из корня проекта

    python -m unittest discover -s tests -p test_merge_ticks.py
"""

import sqlite3
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from tick_archive import ArchiveKey, save_parquet
from tick_data_merged.merge_ticks import main
from tick_data_merged.src.progress import Progress


class TerminalOutput(StringIO):
    """Имитирует терминал для проверки обновления одной строки прогресса."""

    def isatty(self):
        """Сообщает индикатору, что вывод направлен в терминал."""
        return True


class MergeTicksTests(unittest.TestCase):
    """Создаёт изолированные SQLite и Parquet с известными перекрытиями."""

    day = date(2026, 12, 1)
    today = date(2026, 12, 2)
    key = ArchiveKey(day, "MIX", "MXZ6")
    ts = datetime(2026, 12, 1, 21)

    def setUp(self):
        """Подготавливает тестовые каталоги, справочник контрактов и файл QUIK."""
        root = Path(self.enterContext(TemporaryDirectory()))
        self.bank, self.qscalp, self.quik, self.output = [root / name for name in ("bank", "qscalp", "quik", "out")]
        for folder in (self.bank, self.qscalp, self.quik):
            folder.mkdir()
        self.expirations = root / "expirations.csv"
        self.expirations.write_text("ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\nMIX,MXZ6,MIX-12.26,2026-12-17\n",
                                    encoding="utf-8")
        self.quik_db = self.quik / "ticks_2026-11-30.sqlite"
        self.writer = self.enterContext(closing(sqlite3.connect(self.quik_db)))
        with self.writer as db:
            db.execute("PRAGMA journal_mode=WAL").fetchall()
            db.execute("PRAGMA wal_autocheckpoint=0").fetchall()
            db.execute("""CREATE TABLE trades (contract_code TEXT, exchange_ts_us INTEGER, trade_num INTEGER,
                          price REAL, qty INTEGER, flags INTEGER,
                          PRIMARY KEY (contract_code, exchange_ts_us, trade_num)) WITHOUT ROWID""")
        self.args = ["--from", self.day.isoformat(), "--tbank", str(self.bank), "--qscalp", str(self.qscalp),
                     "--quik", str(self.quik), "--output", str(self.output), "--expirations", str(self.expirations)]

    def add_quik(self, ts, num, price, flags=1026):
        """Записывает одну тестовую сделку QUIK с временем ts и номером num."""
        us = (ts - datetime(1970, 1, 1, 3)) // timedelta(microseconds=1)
        with self.writer as db:
            db.execute("INSERT INTO trades VALUES (?,?,?,?,?,?)", (self.key.secid, us, num, price, 1, flags))

    def add_archive(self, source, deals):
        """Записывает тестовый Parquet указанного источника по списку deals."""
        if source == "T-Bank":
            rows = [(ts, price, 1, side, "EXCHANGE", index)
                    for index, (ts, price, side) in enumerate(deals, start=1)]
            save_parquet(self.bank, self.key, rows, archive_source=source, metadata={})
        else:
            rows = [(ts, price, 1, side, "EXCHANGE", index, num, 789, True)
                    for index, (ts, price, side, num) in enumerate(deals, start=1)]
            save_parquet(self.qscalp, self.key, rows, archive_source=source, metadata={},
                         extra_fields=(("trade_num", pa.int64()), ("open_interest", pa.int64()),
                                       ("exchange_time", pa.bool_())))

    def run_merge(self, *args, today=None):
        """Запускает обычную команду с датой today и проверяет код завершения."""
        with redirect_stdout(StringIO()):
            self.assertEqual(main([*self.args, *args], today=today or self.today), 0)

    def result(self):
        """Читает все строки сохранённого дневного файла и возвращает их списком."""
        with closing(pq.ParquetFile(self.key.path_in(self.output))) as parquet:
            return parquet.read().to_pylist()

    def test_merge_three_sources_without_duplicating_shared_trade(self):
        """Подтверждённое совпадение даёт строку с тремя источниками, пропуски дополняются."""
        number = 1_984_994_614_307_699_999
        self.add_archive("T-Bank", [(self.ts + timedelta(microseconds=371), 100, 1)])
        self.add_archive("QScalp", [(self.ts, 100, 1, number), (self.ts, 101, -1, number + 1)])
        self.add_quik(self.ts + timedelta(microseconds=370), number, 100)
        self.add_quik(self.ts, number + 2, 102)
        self.run_merge()
        ticks = {row["price"]: row for row in self.result()}
        self.assertEqual(len(self.result()), 3)
        self.assertEqual(ticks[100]["source_mask"], 7)
        self.assertEqual(ticks[100]["trade_num"], number)
        self.assertEqual(ticks[100]["ts_msk"], self.ts + timedelta(microseconds=371))
        self.assertEqual(ticks[100]["open_interest"], 789)
        self.assertEqual((ticks[101]["source_mask"], ticks[102]["source_mask"]), (2, 4))

    def test_trade_source_is_used_for_input_filtering_only(self):
        """Оставляет биржевую сделку и исключает trade_source из итоговой схемы."""
        rows = [(self.ts, 100, 1, 1, "EXCHANGE", 1), (self.ts, 101, 2, -1, "DEALER", 2)]
        save_parquet(self.bank, self.key, rows, archive_source="T-Bank", metadata={})
        self.run_merge()
        self.assertIn("trade_source", pq.read_schema(self.key.path_in(self.bank)).names)
        self.assertNotIn("trade_source", pq.read_schema(self.key.path_in(self.output)).names)
        self.assertEqual([row["price"] for row in self.result()], [100])

    def test_identical_trades_keep_multiplicity_and_uncertain_ids_remain_null(self):
        """Одинаковые сделки остаются двумя строками, номер ставится лишь при однозначности."""
        self.add_archive("T-Bank", [(self.ts, 100, 1), (self.ts, 100, 1)])
        self.add_archive("QScalp", [(self.ts, 100, 1, 1001), (self.ts, 100, 1, 1002)])
        self.run_merge()
        self.assertEqual([row["trade_num"] for row in self.result()], [None, None])

    def test_keeps_proven_excess_across_overlapping_time_ranges(self):
        """Три биржевых номера с пересекающимися интервалами не схлопываются в две строки."""
        self.add_archive("T-Bank", [(self.ts, 100, 1), (self.ts + timedelta(microseconds=2), 100, 1)])
        for offset, number in ((0, 1001), (1, 1002), (2, 1003)):
            self.add_quik(self.ts + timedelta(microseconds=offset), number, 100)
        self.run_merge()
        self.assertEqual(len(self.result()), 3)
        self.assertEqual([row["trade_num"] for row in self.result()], [None, None, None])

    def test_keeps_an_unmatched_trade_with_opposite_known_direction(self):
        """Покупка и продажа с одинаковыми ценой, объёмом и временем остаются отдельно."""
        self.add_archive("T-Bank", [(self.ts, 100, 1)])
        self.add_archive("QScalp", [(self.ts, 100, -1, 1001)])
        self.run_merge()
        self.assertCountEqual([row["direction"] for row in self.result()], [-1, 1])

    def test_reads_historical_quik_wal_and_skips_today_without_rewriting(self):
        """Из активной базы берёт прошлую дату, а новая сегодняшняя запись не меняет результат."""
        self.add_quik(self.ts, 1001, 100)
        midnight = datetime.combine(self.today, datetime.min.time())
        self.add_quik(midnight, 1002, 200)
        self.assertGreater(self.quik_db.with_name(self.quik_db.name + "-wal").stat().st_size, 0)
        self.run_merge()
        path = self.key.path_in(self.output)
        stamp = path.stat().st_mtime_ns
        self.assertEqual([row["price"] for row in self.result()], [100])
        self.add_quik(midnight + timedelta(seconds=1), 1003, 300)
        self.run_merge()
        self.assertEqual(path.stat().st_mtime_ns, stamp)
        self.assertEqual(list(self.output.rglob("*.parquet")), [path])
        self.add_quik(self.ts + timedelta(seconds=1), 1004, 101)
        self.run_merge()
        self.assertEqual([row["price"] for row in self.result()], [100, 101])

    def test_includes_quik_day_after_midnight_without_source_change(self):
        """Вчерашняя дата становится доступна после полуночи при прежней версии SQLite."""
        midnight = datetime.combine(self.today, datetime.min.time())
        self.add_quik(midnight, 1002, 200)
        self.run_merge()
        self.assertEqual(list(self.output.rglob("*.parquet")), [])
        self.run_merge(today=self.today + timedelta(days=1))
        expected = ArchiveKey(self.today, self.key.asset, self.key.secid).path_in(self.output)
        self.assertEqual(list(self.output.rglob("*.parquet")), [expected])

    def test_progress_shows_input_scan_and_merge_in_redirected_output(self):
        """В перенаправленном выводе видны поиск источников, счётчик сверки и итог."""
        self.add_quik(self.ts, 1001, 100)
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(self.args, today=self.today), 0)
        lines = output.getvalue().splitlines()
        self.assertIn("Подготовка сверки", lines[0])
        self.assertTrue(any("Поиск Parquet" in line for line in lines))
        self.assertTrue(any("Проверка SQLite QUIK" in line and self.quik_db.name in line for line in lines))
        self.assertTrue(any("Сверка" in line and "[" in line and "0/1" in line for line in lines))
        self.assertTrue(any("Сверка" in line and "1/1" in line and "100%" in line for line in lines))
        self.assertNotIn("\r", output.getvalue())
        self.assertTrue(any(line.startswith("Сохранено 1,") for line in lines))
        self.assertEqual(lines[-2:], ["RTS  нет данных", "MIX  2026-12-01 — 2026-12-01"])

    def test_reports_dates_from_entire_database_after_a_filtered_run(self):
        for ts, asset, secid, origin in (
            (datetime(2026, 11, 25, 21), "MIX", "MXZ6", "DEALER"),
            (datetime(2026, 11, 26, 21), "RTS", "RIZ6", "EXCHANGE"),
            (datetime(2026, 11, 30, 21), "MIX", "MXZ6", "EXCHANGE"),
        ):
            key = ArchiveKey(ts.date(), asset, secid)
            save_parquet(self.bank, key, [(ts, 100, 1, 1, origin, 1)], archive_source="T-Bank", metadata={})
        self.add_quik(self.ts, 1001, 100)
        self.run_merge("--from", "2026-11-25")

        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main([*self.args, "--instruments", "MIX"], today=self.today), 0)
        self.assertEqual(output.getvalue().splitlines()[-2:],
                         ["RTS  2026-11-26 — 2026-11-26", "MIX  2026-11-30 — 2026-12-01"])

    def test_terminal_progress_updates_one_line(self):
        """Терминал получает возврат каретки при обновлении и перевод строки в конце."""
        output = TerminalOutput()
        with redirect_stdout(output), closing(Progress("Сверка", 2)) as progress:
            progress.show(0, "MXZ6")
            progress.show(1, "RIZ6", force=True)
            progress.show(2, force=True)
        value = output.getvalue()
        self.assertEqual(value.count("\r"), 3)
        self.assertEqual(value.count("\n"), 1)
        self.assertTrue(value.rstrip().endswith("2/2 (100%)"))

    def test_rejects_today_as_an_explicit_upper_bound(self):
        """Даже явный параметр --to не разрешает включить сегодняшний день."""
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as result:
            main([*self.args, "--to", self.today.isoformat()], today=self.today)
        self.assertEqual(result.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
