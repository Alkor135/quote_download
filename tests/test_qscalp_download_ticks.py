"""Проверяет загрузку и преобразование дневных сделок QScalp в Parquet.

Запуск из корня проекта

    python -m unittest discover -s tests -p test_qscalp_download_ticks.py
"""

import gzip
import io
import struct
import unittest
from contextlib import redirect_stdout
from datetime import date
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from moex_futures_expirations import Contract


def leb(value, signed=False):
    """Кодирует value в LEB128, сохраняя знак при signed=True."""
    result = bytearray()
    while True:
        byte = value & 127
        value >>= 7
        if value == 0 and not (signed and byte & 64) or signed and value == -1 and byte & 64:
            return bytes(result) + bytes([byte])
        result.append(byte | 128)


def qsh_payload(ticker="RTS-3.23_FT", exchange_time=True):
    """Возвращает сжатый Deals QSH v4 для ticker с биржевым временем при exchange_time=True."""
    instrument = f"SmartCOM:{ticker}:RTS_FUT::10".encode("utf-8")
    utc_ms = 63_814_456_800_000  # 06:00:00 UTC, 09:00:00 МСК
    exchange_ms = 63_814_467_600_123  # Биржевая метка 09:00:00.123 МСК.
    marker = leb(268435455)
    header = (b"QScalp History Data\x04\x04test\x00" + struct.pack("<q", utc_ms * 10_000)
              + b"\x01\x20" + leb(len(instrument)) + instrument)
    first_time = b"\xfd" + marker + leb(exchange_ms, True) if exchange_time else b"\xf9"
    first = (b"\x01" + first_time + marker + leb(1_984_990_552_562_600_825, True)
             + leb(12, True) + leb(9200, True) + leb(2, True) + leb(1000, True))
    second = b"\x00\x01"
    third_time = b"\xee" + leb(2) if exchange_time else b"\xea"
    third = b"\x02" + third_time + leb(1) + leb(-1, True) + leb(1, True) + leb(-2, True)
    return gzip.compress(header + first + second + third, mtime=0)


class QScalpDownloadTests(unittest.TestCase):
    """Проверяет реальные чтение QSH, запись Parquet и реестр на локальных образцах."""

    def setUp(self):
        """Загружает модуль, задаёт контракт и открывает временный каталог выходных данных."""
        self.module = import_module("QScalp.download_ticks")
        self.common = import_module("tick_archive")
        self.output = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(redirect_stdout(io.StringIO()))
        self.key = self.common.ArchiveKey(date(2023, 3, 15), "RTS", "RIH3")
        self.contracts = [Contract("RTS", "RIH3", "RTS-3.23", date(2023, 3, 16)),
                          Contract("RTS", "RIM3", "RTS-6.23", date(2023, 6, 15))]

    def test_decodes_deal_deltas_and_keeps_repeated_rows(self):
        """Проверяет время МСК, цену в пунктах, объём, направление и номер сделки."""
        import pyarrow.parquet as pq

        source = self.module.QScalpSource(self.contracts)
        source.save(self.output, self.key, qsh_payload())
        parquet = pq.ParquetFile(self.key.path_in(self.output))
        table = parquet.read()
        self.assertEqual(table["ts_msk"][0].as_py().isoformat(), "2023-03-15T09:00:00.123000")
        self.assertEqual(table["ts_msk"][2].as_py().isoformat(), "2023-03-15T09:00:00.125000")
        self.assertEqual(table["price"].to_pylist(), [92000, 92000, 91990])
        self.assertEqual(table["quantity"].to_pylist(), [2, 2, 1])
        self.assertEqual(table["direction"].to_pylist(), [1, 1, -1])
        self.assertEqual(table["trade_num"].to_pylist(), [1_984_990_552_562_600_825] * 2 + [1_984_990_552_562_600_826])
        self.assertEqual(table["open_interest"].to_pylist(), [1000, 1000, 998])
        self.assertEqual(table["source_row"].to_pylist(), [1, 2, 3])
        self.assertEqual(parquet.metadata.metadata[b"archive_source"], b"QScalp")
        self.assertEqual(parquet.metadata.row_group(0).column(0).compression, "ZSTD")

    def test_utc_frame_time_is_converted_when_exchange_time_is_absent(self):
        """Проверяет запасное время кадра в МСК при отсутствии биржевой метки."""
        _, trades = self.module.decode_deals(qsh_payload(exchange_time=False), ("RTS-3.23_FT",))
        self.assertEqual(trades[0][0].isoformat(), "2023-03-15T09:00:00.001000")
        self.assertFalse(trades[0][-1])

    def test_truncated_frame_never_replaces_good_parquet(self):
        """Проверяет отказ от неполной последней сделки и сохранение прежнего файла."""
        source = self.module.QScalpSource(self.contracts)
        source.save(self.output, self.key, qsh_payload())
        path = self.key.path_in(self.output)
        original = path.read_bytes()
        with self.assertRaises((ValueError, EOFError)):
            source.save(self.output, self.key, gzip.decompress(qsh_payload())[:-1])
        self.assertEqual(path.read_bytes(), original)

    def test_names_and_day_index_are_shared_by_contracts(self):
        """Проверяет использование короткого и старого имени из одного дневного каталога."""
        directory = "https://erinrv.qscalp.ru/2023-03-15/"
        requests = []

        def request(url):
            """Возвращает локальный индекс или содержимое выбранного URL и записывает запрос."""
            requests.append(url)
            if url == directory:
                return (b'<a href="/">[To Parent Directory]</a>'
                        b'<a href="/2023-03-15/RTS-3.23_FT.2023-03-15.Deals.qsh">old</a>'
                        b'<a href="RIM3.2023-03-15.Deals.qsh">short</a>'
                        b'<a href="RIH3.2023-03-15.Quotes.qsh">quotes</a>')
            return qsh_payload() if "RTS-3.23_FT" in url else qsh_payload("RIM3")

        source = self.module.QScalpSource(self.contracts, request=request)
        self.assertEqual(source.fetch(self.key), qsh_payload())
        source.fetch(self.key._replace(secid="RIM3"))
        self.assertEqual(requests, [directory, directory + "RTS-3.23_FT.2023-03-15.Deals.qsh",
                                   directory + "RIM3.2023-03-15.Deals.qsh"])

    def test_separate_source_registry_prevents_overwriting(self):
        """Проверяет отказ от записи QScalp в каталог с реестром другого источника."""
        self.common.open_coverage(self.output, archive_source="T-Bank").close()
        with self.assertRaisesRegex(ValueError, "T-Bank"):
            self.common.open_coverage(self.output, archive_source="QScalp")

    def test_legacy_tbank_parquet_protects_directory_without_registry(self):
        """Проверяет изоляцию при копировании старых Parquet без файла coverage.sqlite."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        path = self.key.path_in(self.output)
        path.parent.mkdir(parents=True)
        table = pa.table({"price": [92000]}).replace_schema_metadata({
            "archive_date": "2023-03-15", "asset": "RTS", "secid": "RIH3", "timezone": "Europe/Moscow",
            "ticker_cc": "RIH3_SPBFUT", "instrument_uid": "0cbb4270-09c3-4f4a-aa80-4b6e0551b110",
        })
        pq.write_table(table, path)
        original = path.read_bytes()
        with self.assertRaisesRegex(ValueError, "T-Bank"):
            self.common.open_coverage(self.output, archive_source="QScalp").close()
        self.common.open_coverage(self.output, archive_source="T-Bank").close()
        self.assertEqual(path.read_bytes(), original)

    def test_main_reports_new_archive_date_and_asset_without_data(self):
        expirations = self.output / "expirations.csv"
        expirations.write_text(
            "ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\nRTS,RIM3,RTS-6.23,2023-06-15\n",
            encoding="utf-8",
        )
        with (
            patch.object(self.module.QScalpSource, "fetch", return_value=qsh_payload("RIM3")),
            redirect_stdout(io.StringIO()) as stdout,
        ):
            exit_code = self.module.main([
                "--expirations", str(expirations), "--output", str(self.output), "--instruments", "RTS",
                "--from", "2023-03-15", "--to", "2023-03-15",
            ])

        self.assertEqual(exit_code, 0)
        self.assertIn("RTS: последняя сохранённая дата 2023-03-15 (RIM3).", stdout.getvalue())
        self.assertIn("MIX: сохранённых данных нет.", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
