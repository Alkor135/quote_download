"""Проверяет получение сертификата и выборочное обновление календаря без сети.

Запуск из корня проекта:
    python -m unittest discover -s tests -p test_moex_futures_expirations.py
"""

import csv
import io
import json
import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import call, patch
from urllib.parse import parse_qs, urlsplit


CERTIFICATE_URL = "https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt"


class CertificateResponse(io.BytesIO):
    """Содержит тестовый сертификат в ответе официального источника."""

    def geturl(self):
        """Возвращает конечный адрес ответа с сертификатом."""
        return CERTIFICATE_URL


def make_response(rows):
    """Возвращает читаемый JSON-ответ MOEX ISS со списком строк rows в порядке столбцов ниже."""
    columns = ["secid", "name", "start_date", "expiration_date", "asset_code",
               "underlying_asset", "is_traded"]
    return io.BytesIO(json.dumps({"series": {"columns": columns, "data": rows}}).encode())


class FuturesExpirationsTest(unittest.TestCase):
    """Проверяет создание CSV, фильтрацию серий и безопасное обновление файла."""

    def test_create_and_update(self):
        """Проверяет повторную загрузку сертификата, добавление и правку в день экспирации."""
        import moex_futures_expirations as script

        rts = [
            ["RIZ2", "RTS-12.22", "2022-01-03", "2022-12-15", "RTS", "RTSI", 0],
            ["RIH3", "RTS-3.23", "2021-09-24", "2023-03-16", "RTS", "RTSI", 0],
            ["RIH3RIM3", "RTS-3.23-6.23", "2022-12-20", "2023-03-16", "RTS", "RTSI", 0],
        ]
        mix = [["MXH3", "MIX-3.23", "2022-10-01", "2023-03-16", "MIX", None, 0]]
        first_context, second_context = object(), object()
        expected_certificate = "first-ca"
        expected_context = first_context

        def fake_open(request, *, context=None, **_kwargs):
            """Возвращает сертификат или реестр для request и проверяет контекст HTTPS."""
            if isinstance(request, str):
                self.assertEqual(request, CERTIFICATE_URL)
                self.assertIsNone(context)
                return CertificateResponse(expected_certificate.encode("ascii"))
            self.assertIs(context, expected_context)
            query = parse_qs(urlsplit(request.full_url).query)
            self.assertEqual(query.get("show_expired"), ["1"])
            return make_response({"RTS": rts, "MIX": mix}[query["asset_code"][0]])

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "data_quote" / "futures_expirations.csv"
            with patch.object(script, "OUTPUT_PATH", output), patch.object(script, "urlopen", fake_open), patch.object(
                script.ssl, "create_default_context", side_effect=[first_context, second_context]
            ) as create_context, patch.object(script, "date", wraps=date) as local_date:
                local_date.today.return_value = date(2023, 3, 16)
                args = ["--instruments", "rts", "MIX", "RTS", "--from", "2023-03-16"]
                self.assertEqual(script.main(args), 0)
                file_id = output.stat().st_ino
                with output.open(encoding="utf-8", newline="") as file:
                    self.assertEqual(list(csv.reader(file)), [
                        ["ASSETCODE", "SECID", "SHORTNAME", "EXPIRATION_DATE"],
                        ["MIX", "MXH3", "MIX-3.23", "2023-03-16"],
                        ["RTS", "RIH3", "RTS-3.23", "2023-03-16"],
                    ])

                rts[1][3] = "2023-03-17"
                rts.append(["RIH8_2028", "RTS-3.28", "2026-03-17", "2028-03-16", "RTS", "RTSI", 1])
                expected_certificate = "second-ca"
                expected_context = second_context
                self.assertEqual(script.main(args), 0)
                self.assertEqual(output.stat().st_ino, file_id)
                self.assertEqual(create_context.call_args_list, [call(cadata="first-ca"), call(cadata="second-ca")])
                with output.open(encoding="utf-8", newline="") as file:
                    rows = list(csv.DictReader(file))
                self.assertEqual([(row["SECID"], row["EXPIRATION_DATE"]) for row in rows], [
                    ("MXH3", "2023-03-16"), ("RIH3", "2023-03-17"), ("RIH8_2028", "2028-03-16"),
                ])

    def test_expired_rows_stay_and_earlier_missing_contract_is_appended(self):
        """Проверяет отсутствие записи без изменений и дозагрузку истории по более раннему --from."""
        import moex_futures_expirations as script

        original = (b"ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\r\n"
                    b"RTS,RIH3,RTS-3.23,2023-03-16\r\n"
                    b"MIX,MXH3,MIX-3.23,2023-03-16\r\n")
        payload = json.load(make_response([
            ["RIH3", "RTS-3.23", "2022-09-01", "2024-03-21", "RTS", "RTSI", 0],
            ["RIZ2", "RTS-12.22", "2022-01-03", "2022-12-15", "RTS", "RTSI", 0],
        ]))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "futures_expirations.csv"
            output.write_bytes(original)
            os.utime(output, (1_700_000_000, 1_700_000_000))
            before = output.stat()
            with patch.object(script, "OUTPUT_PATH", output), patch.object(script, "create_moex_context"), patch.object(
                script, "get_series", return_value=payload
            ), patch.object(script, "date", wraps=date) as local_date:
                local_date.today.return_value = date(2023, 3, 17)
                self.assertEqual(script.main(["--instruments", "RTS", "--from", "2023-01-01"]), 0)
                self.assertEqual(output.read_bytes(), original)
                self.assertEqual(output.stat().st_mtime_ns, before.st_mtime_ns)

                self.assertEqual(script.main(["--instruments", "RTS", "--from", "2022-12-15"]), 0)
            self.assertEqual(output.read_bytes(), original + b"RTS,RIZ2,RTS-12.22,2022-12-15\r\n")
            self.assertEqual(output.stat().st_ino, before.st_ino)

    def test_longer_name_updates_one_record_and_preserves_surrounding_bytes(self):
        """Проверяет правку строки переменной длины и сохранение байтов соседних записей CSV."""
        import moex_futures_expirations as script

        prefix = b"\xef\xbb\xbfASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\r\n"
        prefix += b'RTS,RIH3,"RTS-3.23",2023-03-16\r\n'
        suffix = b'MIX,MXH3,"MIX,\r\n3.23",2023-03-16'
        original = prefix + b"RTS,RIH7,RI,2027-03-18\r\n" + suffix
        payload = json.load(make_response([
            ["RIH7", "RTS-3.27", "2026-03-01", "2027-03-18", "RTS", "RTSI", 1],
            ["RIH8", "RTS-3.28", "2026-03-01", "2028-03-16", "RTS", "RTSI", 1],
        ]))
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "futures_expirations.csv"
            output.write_bytes(original)
            file_id = output.stat().st_ino
            with patch.object(script, "OUTPUT_PATH", output), patch.object(script, "create_moex_context"), patch.object(
                script, "get_series", return_value=payload
            ), patch.object(script, "date", wraps=date) as local_date:
                local_date.today.return_value = date(2026, 12, 2)
                self.assertEqual(script.main(["--instruments", "RTS", "--from", "2028-01-01"]), 0)
            expected = prefix + b"RTS,RIH7,RTS-3.27,2027-03-18\r\n" + suffix
            self.assertEqual(output.read_bytes(), expected + b"\r\nRTS,RIH8,RTS-3.28,2028-03-16\r\n")
            self.assertEqual(output.stat().st_ino, file_id)

    def test_partial_write_restores_original_bytes(self):
        """Проверяет восстановление изменённой записи и удаление частично дописанной строки при сбое."""
        import moex_futures_expirations as script

        original = b"first row\r\n"
        new_row = b"second row\r\n"
        with io.BytesIO(original) as file:
            original_write = file.write

            def partial_append(data):
                """Записывает только начало второй строки data и возвращает число записанных байтов."""
                return original_write(data[:3] if data == new_row else data)

            edits = [script.CsvEdit(0, 5, b"other"), script.CsvEdit(len(original), len(original), new_row)]
            with patch.object(file, "write", partial_append), self.assertRaises(OSError):
                script.write_csv_edits(file, original, edits)
            self.assertEqual(file.getvalue(), original)

    def test_invalid_second_response_keeps_existing_csv(self):
        """Проверяет ручной выбор сертификата и сохранение CSV при ошибке ответа по второму активу."""
        import moex_futures_expirations as script

        valid = make_response([["RIH3", "RTS-3.23", "2022-09-01", "2023-03-16", "RTS", "RTSI", 0]])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "futures_expirations.csv"
            previous = b"ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\r\nRTS,RIH3,RTS-3.23,2023-03-16\r\n"
            output.write_bytes(previous)
            with patch.object(script, "OUTPUT_PATH", output), patch.object(
                script, "urlopen", side_effect=[valid, io.BytesIO(b"{}")]
            ), patch.object(script.ssl, "create_default_context") as create_context, patch(
                "sys.stderr", new_callable=io.StringIO
            ) as errors:
                self.assertEqual(script.main(["--ca-file", "local-ca.pem"]), 1)
                create_context.assert_called_once_with(cafile=Path("local-ca.pem"))
                self.assertIn("MIX: некорректная таблица series", errors.getvalue())
            self.assertEqual(output.read_bytes(), previous)

    def test_unavailable_certificate_keeps_existing_csv(self):
        """Проверяет, что без сертификата запросы к MOEX не начинаются и прежний CSV сохраняется."""
        import moex_futures_expirations as script

        def refuse_certificate(url, **_kwargs):
            """Имитирует сетевую ошибку при обращении к официальному адресу url."""
            self.assertEqual(url, CERTIFICATE_URL)
            raise OSError("Источник недоступен")

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "futures_expirations.csv"
            previous = b"ASSETCODE,SECID,SHORTNAME,EXPIRATION_DATE\r\n"
            output.write_bytes(previous)
            with patch.object(script, "OUTPUT_PATH", output), patch.object(
                script, "urlopen", refuse_certificate
            ), patch("sys.stderr", new_callable=io.StringIO) as errors:
                self.assertEqual(script.main([]), 1)
                self.assertIn("Не удалось получить сертификат", errors.getvalue())
            self.assertEqual(output.read_bytes(), previous)


if __name__ == "__main__":
    unittest.main()
