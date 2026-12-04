"""Проверяет выбор контрактов, запись тиков и возобновление архива Т-Банка.

Запуск из корня проекта:
    python -m unittest discover -s tests -p test_tbank_download_ticks.py
"""

import gzip
import io
import sqlite3
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import date
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from moex_futures_expirations import Contract
from tick_archive import record_status


def archive_payload(secid, day="2023-03-16"):
    """Возвращает сжатый CSV Т-Банка с тремя тиками контракта secid за день day."""
    ticker = f"{secid}_SPBFUT"
    uid = "0cbb4270-09c3-4f4a-aa80-4b6e0551b110"
    return gzip.compress((
        "TRADE_TS,TICKER_CC,DIRECTION,PRICE,QUANTITY,TRADE_SOURCE,INSTRUMENT_UID\n"
        f"{day}T18:00:00.123456Z,{ticker},BUY,92510,2,EXCHANGE,{uid}\n"
        f"{day}T18:00:00.123456Z,{ticker},BUY,92510,2,EXCHANGE,{uid}\n"
        f"{day}T17:59:59.999999Z,{ticker},SELL,92500,3,EXCHANGE,{uid}\n"
    ).encode("utf-8"))


class TickArchiveTests(unittest.TestCase):
    """Проверяет загрузчик на временном каталоге и заданных ответах архива."""

    def setUp(self):
        """Загружает модуль и создаёт временное хранилище для теста."""
        self.module = import_module("T-Bank.download_ticks")
        self.output = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(redirect_stderr(io.StringIO()))
        self.key = self.module.ArchiveKey(date(2023, 3, 16), "RTS", "RIH3")
        self.other = self.module.ArchiveKey(date(2023, 3, 16), "RTS", "RIM3")

    def test_rollover_uses_previous_trading_day(self):
        """Проверяет сохранение обоих контрактов в пятницу и в понедельник экспирации."""
        contracts = [
            Contract("RTS", "RIH3", "RTS-3.23", date(2023, 3, 20)),
            Contract("RTS", "RIM3", "RTS-6.23", date(2023, 6, 15)),
        ]
        jobs = self.module.plan_jobs(
            contracts, date(2023, 3, 17), date(2023, 3, 21),
            {("RTS", date(2023, 3, 20)): date(2023, 3, 17)},
        )
        self.assertEqual([(job.day.day, job.secid) for job in jobs], [
            (21, "RIM3"), (20, "RIH3"), (20, "RIM3"), (19, "RIH3"),
            (18, "RIH3"), (17, "RIH3"), (17, "RIM3"),
        ])

    def test_parquet_preserves_equal_trades_and_source_order(self):
        """Проверяет московское время, микросекунды и порядок тиков с одинаковым временем."""
        import pyarrow.parquet as pq

        self.module.save_archive(self.output, self.key, archive_payload("RIH3"))
        path = self.output / "RTS" / "2023" / "03" / "2023-03-16_RIH3.parquet"
        parquet = pq.ParquetFile(path)
        table = parquet.read()
        self.assertEqual(table["source_row"].to_pylist(), [3, 1, 2])
        self.assertEqual(table["direction"].to_pylist(), [-1, 1, 1])
        self.assertEqual(table["quantity"].to_pylist(), [3, 2, 2])
        self.assertEqual(table["ts_msk"][1].as_py().isoformat(), "2023-03-16T21:00:00.123456")
        self.assertEqual(parquet.metadata.metadata[b"timezone"], b"Europe/Moscow")
        self.assertEqual(parquet.metadata.metadata[b"secid"], b"RIH3")
        self.assertEqual(parquet.metadata.row_group(0).column(0).compression, "ZSTD")

    def test_available_weekend_archive_is_saved(self):
        """Проверяет сохранение архивов за субботу и воскресенье под их датами."""
        contracts = [Contract("RTS", "RIM3", "RTS-6.23", date(2023, 6, 15))]
        jobs = self.module.plan_jobs(contracts, date(2023, 3, 18), date(2023, 3, 19), {})
        self.module.synchronize(self.output, jobs, lambda key: archive_payload(key.secid, str(key.day)),
                                date(2023, 3, 20))
        actual = sorted(path.name for path in self.output.rglob("*.parquet"))
        self.assertEqual(actual, ["2023-03-18_RIM3.parquet", "2023-03-19_RIM3.parquet"])

    def test_main_reports_latest_ready_dates_outside_requested_range(self):
        expirations = self.output / "expirations.csv"
        expirations.write_text(
            "ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\nRTS,RIH3,RTS-3.23,2023-03-16\n",
            encoding="utf-8",
        )
        key = self.module.ArchiveKey
        with closing(self.module.open_coverage(self.output)) as connection:
            record_status(connection, self.key, "ready", rows=3)
            record_status(connection, self.other, "ready", rows=3)
            record_status(connection, key(self.key.day, "RTS", "RIU3"), "missing")
            record_status(connection, key(date(2023, 3, 17), "RTS", "RIM3"), "pending")
            record_status(connection, key(date(2023, 3, 15), "MIX", "MXH3"), "ready", rows=3)
            record_status(connection, key(date(2023, 3, 16), "MIX", "MXH3"), "error")

        with (
            patch.object(self.module.ArchiveTransport, "fetch", return_value=None),
            redirect_stdout(io.StringIO()) as stdout,
        ):
            exit_code = self.module.main([
                "--expirations", str(expirations), "--output", str(self.output), "--instruments", "RTS",
                "--from", "2023-01-03", "--to", "2023-01-03",
            ])

        self.assertEqual(exit_code, 0)
        self.assertIn("RTS: последняя сохранённая дата 2023-03-16 (RIH3, RIM3).", stdout.getvalue())
        self.assertIn("MIX: последняя сохранённая дата 2023-03-15 (MXH3).", stdout.getvalue())

    def test_incremental_run_fetches_only_pending_pair(self):
        """Проверяет, что повторный запуск скачивает появившийся архив и пропускает готовый."""
        calls = []

        def first_run(key):
            """Возвращает архив истекающего контракта и отсутствие следующего."""
            return archive_payload(key.secid) if key == self.key else None

        def second_run(key):
            """Запоминает запрошенную пару key и возвращает появившийся архив."""
            calls.append(key)
            return archive_payload(key.secid)

        today = date(2023, 3, 17)
        jobs = [self.key, self.other]
        self.module.synchronize(self.output, jobs, first_run, today)
        original = self.key.path_in(self.output).stat().st_mtime_ns
        self.assertEqual(self.read_statuses(), [("RIH3", "ready"), ("RIM3", "pending")])

        self.module.synchronize(self.output, jobs, second_run, today)
        self.module.synchronize(self.output, jobs, second_run, today)
        self.assertEqual(calls, [self.other])
        self.assertEqual(self.key.path_in(self.output).stat().st_mtime_ns, original)
        self.assertEqual(self.read_statuses(), [("RIH3", "ready"), ("RIM3", "ready")])

    def test_old_absence_can_be_rechecked_explicitly(self):
        """Проверяет, что старый HTTP 404 не замедляет обычный запуск и допускает повтор."""
        calls = []

        def unavailable(key):
            """Записывает запрос пары key, отсутствующей в архиве."""
            calls.append(key)
            return None

        today = date(2023, 4, 1)
        for retry in (False, False, True):
            self.module.synchronize(self.output, [self.key], unavailable, today, retry_missing=retry)
        self.assertEqual(calls, [self.key, self.key])
        self.assertEqual(self.read_statuses(), [("RIH3", "missing")])

    def test_invalid_refresh_preserves_existing_file(self):
        """Проверяет восстановление после ошибки без потери готового файла."""
        today = date(2023, 3, 17)
        self.module.synchronize(self.output, [self.key], lambda key: archive_payload(key.secid), today)
        original = self.key.path_in(self.output).read_bytes()
        failures = self.module.synchronize(self.output, [self.key], lambda key: b"<html>", today, refresh=True)
        self.assertEqual(failures, 1)
        self.assertEqual(self.key.path_in(self.output).read_bytes(), original)
        self.assertEqual(self.read_statuses(), [("RIH3", "ready")])

    def test_truncated_ready_file_is_downloaded_again(self):
        """Проверяет восстановление обрезанного файла, уже отмеченного как готовый."""
        today = date(2023, 3, 17)
        self.module.synchronize(self.output, [self.key], lambda key: archive_payload(key.secid), today)
        path = self.key.path_in(self.output)
        original_size = path.stat().st_size
        path.write_bytes(b"PAR1")

        self.module.synchronize(self.output, [self.key], lambda key: archive_payload(key.secid), today)
        self.assertEqual(path.stat().st_size, original_size)
        self.assertEqual(self.read_statuses(), [("RIH3", "ready")])

    def test_calendar_error_leaves_independent_rollovers_available(self):
        """Проверяет выбор контрактов при сбое ИСС только для одного актива."""
        calendar_error = self.module.CalendarUnavailable

        class Sources:
            """Возвращает предшествующую сессию RTS и ошибку календаря для MIX."""

            def previous_session(self, contract):
                """Возвращает предшествующую дату contract либо имитирует сбой ИСС."""
                if contract.asset == "MIX":
                    raise calendar_error("ИСС недоступен")
                return date(2023, 3, 15), True

        expiry = date(2023, 3, 16)
        day_before = date(2023, 3, 15)
        contracts = [
            Contract("MIX", "MXH3", "MIX-3.23", expiry),
            Contract("MIX", "MXM3", "MIX-6.23", date(2023, 6, 15)),
            Contract("RTS", "RIH3", "RTS-3.23", expiry),
            Contract("RTS", "RIM3", "RTS-6.23", date(2023, 6, 15)),
        ]
        with closing(self.module.open_coverage(self.output)) as connection:
            rollovers, errors = self.module.resolve_rollovers(
                contracts, day_before, expiry, date(2023, 3, 17), connection, Sources(),
            )
        jobs = self.module.plan_jobs(contracts, day_before, expiry, rollovers)
        self.assertEqual(errors, 1)
        self.assertEqual({job.secid for job in jobs if job.day == expiry}, {"MXH3", "MXM3", "RIH3", "RIM3"})
        self.assertEqual({job.secid for job in jobs if job.day == day_before}, {"MXH3", "RIH3", "RIM3"})

    def read_statuses(self):
        """Возвращает пары кодов и состояний из реестра тестового каталога."""
        with closing(sqlite3.connect(self.output / "coverage.sqlite")) as connection:
            return connection.execute("SELECT secid, status FROM coverage ORDER BY secid").fetchall()


if __name__ == "__main__":
    unittest.main()
