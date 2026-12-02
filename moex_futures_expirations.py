"""Выгружает даты экспирации фьючерсов Московской биржи в один CSV.

При запуске получает корневой сертификат НУЦ с Госуслуг по HTTPS и загружает
его в память для проверки соединения с MOEX ISS. Затем запрашивает реестр
архивных и действующих серий для каждого актива и исключает календарные спреды.
В C:\\data_quote\\futures_expirations.csv дописывает недостающие контракты от
указанной даты и исправляет существующие записи, если сохранённая экспирация
сегодня или позже по локальному времени. Исторические записи сохраняются.

Примеры запуска из корня проекта:
    python moex_futures_expirations.py
    python moex_futures_expirations.py --instruments RTS MIX --from 2023-01-01
    python moex_futures_expirations.py --instruments RTS MIX --from 2022-01-01
"""

import argparse
import csv
import io
import json
import os
import re
import ssl
import sys
import time
from collections.abc import Iterable
from datetime import date
from http.client import HTTPException
from itertools import accumulate
from pathlib import Path
from typing import BinaryIO, NamedTuple
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


CERTIFICATE_URL = "https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt"
SERIES_URL = "https://iss.moex.com/iss/statistics/engines/futures/markets/forts/series.json"
OUTPUT_PATH = Path(r"C:\data_quote\futures_expirations.csv")
CSV_COLUMNS = ("ASSETCODE", "SECID", "SHORTNAME", "EXPIRATION_DATE")
SERIES_COLUMNS = ("asset_code", "secid", "name", "expiration_date")
SPREAD_NAME = re.compile(r"-\d{1,2}\.\d{2}-\d{1,2}\.\d{2}$")


class Contract(NamedTuple):
    """Строка CSV с кодом актива, полным кодом серии, кратким именем и датой экспирации."""

    asset: str
    secid: str
    name: str
    expiry: date

    @property
    def key(self) -> tuple[str, str]:
        """Возвращает пару из кода актива без учёта регистра и полного кода серии."""
        return self.asset.casefold(), self.secid


class CsvEdit(NamedTuple):
    """Задаёт диапазон байтов исходного CSV и его новое содержимое."""

    start: int
    end: int
    data: bytes


def create_moex_context(ca_file: Path | None) -> ssl.SSLContext:
    """Возвращает контекст проверки MOEX с PEM из ca_file или с Госуслуг."""
    if ca_file is not None:
        return ssl.create_default_context(cafile=ca_file)
    try:
        with urlopen(CERTIFICATE_URL, timeout=20) as response:
            if response.geturl() != CERTIFICATE_URL:
                raise ValueError("Источник перенаправил запрос на другой адрес.")
            certificate = response.read().decode("ascii")
        return ssl.create_default_context(cadata=certificate)
    except (OSError, HTTPException, ValueError) as error:
        raise ValueError(f"Не удалось получить сертификат НУЦ с Госуслуг: {error}. "
                         "Можно указать доверенный PEM-файл через --ca-file.") from error


def get_series(asset: str, context: ssl.SSLContext) -> dict:
    """Возвращает JSON реестра для asset, используя context для проверки HTTPS."""
    query = urlencode({"asset_code": asset, "show_expired": 1, "iss.meta": "off"})
    request = Request(f"{SERIES_URL}?{query}", headers={"Accept": "application/json"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=20, context=context) as response:
                return json.load(response)
        except (OSError, HTTPException, ValueError) as error:
            if isinstance(getattr(error, "reason", error), ssl.SSLCertVerificationError):
                raise ValueError(f"{asset}: сертификат MOEX ISS не прошёл проверку. "
                                 "Укажите доверенный PEM-файл через --ca-file.") from error
            if isinstance(error, HTTPError) and 400 <= error.code < 500 and error.code not in (408, 429):
                raise ValueError(f"{asset}: MOEX ISS вернул HTTP {error.code}.") from error
            if attempt == 2:
                raise ValueError(f"{asset}: не удалось получить реестр MOEX ISS: {error}") from error
            time.sleep(2 ** attempt)


def read_contracts(payload: dict, asset: str) -> list[Contract]:
    """Возвращает фьючерсы актива asset с известной датой экспирации из ответа payload."""
    try:
        table = payload["series"]
        columns, rows = table["columns"], table["data"]
        if not isinstance(columns, list) or not isinstance(rows, list):
            raise TypeError("Столбцы и строки должны быть списками.")
        indexes = [columns.index(column) for column in SERIES_COLUMNS]
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"{asset}: некорректная таблица series в ответе MOEX ISS.") from error
    if not rows:
        raise ValueError(f"{asset}: MOEX ISS не нашёл ни одной серии для этого кода актива.")

    contracts = {}
    for row in rows:
        if not isinstance(row, list) or len(row) != len(columns):
            raise ValueError(f"{asset}: некорректная строка реестра MOEX ISS.")
        code, secid, name, expiry_text = (row[index] for index in indexes)
        if not all(isinstance(value, str) and value.strip() for value in (code, secid, name)):
            raise ValueError(f"{asset}: в реестре отсутствует код актива, SECID или имя серии.")
        if code.casefold() != asset.casefold():
            raise ValueError(f"{asset}: MOEX ISS вернул серию {secid} другого актива ({code}).")
        # Реестр содержит спреды с двумя сроками в имени, иногда с заполненной датой.
        if SPREAD_NAME.search(name) or expiry_text in (None, ""):
            continue
        try:
            expiry = date.fromisoformat(expiry_text)
        except (TypeError, ValueError) as error:
            raise ValueError(f"{asset}: неверная дата экспирации у {secid}: {expiry_text!r}.") from error
        contract = Contract(code, secid, name, expiry)
        if contracts.setdefault(secid, contract) != contract:
            raise ValueError(f"{asset}: MOEX ISS вернул разные данные для серии {secid}.")
    return list(contracts.values())


def lock_csv(file: BinaryIO) -> None:
    """Блокирует обновление file другими экземплярами скрипта до закрытия файла."""
    if sys.platform == "win32":
        import msvcrt

        msvcrt.locking(file.fileno(), msvcrt.LK_LOCK, 1)
    else:
        import fcntl

        fcntl.flock(file.fileno(), fcntl.LOCK_EX)


def read_csv_records(content: bytes) -> dict[tuple[str, str], tuple[Contract, int, int]]:
    """Возвращает контракты из content с границами исходных байтов каждой записи."""
    if not content:
        return {}
    lines = content.splitlines(keepends=True)
    offsets = list(accumulate(map(len, lines), initial=0))
    reader = csv.reader((line.decode("utf-8-sig" if index == 0 else "utf-8")
                         for index, line in enumerate(lines)), strict=True)
    if tuple(next(reader, ())) != CSV_COLUMNS:
        raise ValueError("В существующем CSV не совпадают заголовки столбцов.")

    records = {}
    previous_line = reader.line_num
    for row in reader:
        start, end = offsets[previous_line], offsets[reader.line_num]
        previous_line = reader.line_num
        if not row:
            continue
        if len(row) != len(CSV_COLUMNS) or not all(row[:3]):
            raise ValueError(f"Некорректная запись CSV у строки {reader.line_num}.")
        try:
            contract = Contract(*row[:3], date.fromisoformat(row[3]))
        except ValueError as error:
            raise ValueError(f"Некорректная дата экспирации в CSV у строки {reader.line_num}.") from error
        if contract.key in records:
            raise ValueError(f"В существующем CSV повторяется контракт {contract.asset} {contract.secid}.")
        records[contract.key] = (contract, start, end)
    return records


def encode_csv_rows(rows: Iterable[Iterable[object]]) -> bytes:
    """Кодирует rows в UTF-8 с экранированием CSV и окончанием строки CRLF."""
    buffer = io.StringIO(newline="")
    csv.writer(buffer).writerows(rows)
    return buffer.getvalue().encode("utf-8")


def write_csv_edits(file: BinaryIO, original: bytes, edits: list[CsvEdit]) -> None:
    """Применяет edits к открытому file и восстанавливает затронутые байты original при сбое."""
    edits.sort(key=lambda edit: edit.start)
    for index, edit in enumerate(edits):
        if edit.start == len(original) or len(edit.data) == edit.end - edit.start:
            continue
        # При изменении длины записи сдвигаются байты только после неё.
        tail = bytearray()
        position = edit.start
        for change in edits[index:]:
            tail.extend(original[position:change.start])
            tail.extend(change.data)
            position = change.end
        tail.extend(original[position:])
        edits[index:] = [CsvEdit(edit.start, len(original), bytes(tail))]
        break

    written = []
    try:
        for edit in edits:
            file.seek(edit.start)
            written.append(edit)
            if file.write(edit.data) != len(edit.data):
                raise OSError("Не удалось записать все байты обновления CSV.")
        size = len(original) + sum(len(edit.data) - (edit.end - edit.start) for edit in edits)
        if size < len(original):
            file.truncate(size)
    except (OSError, KeyboardInterrupt):
        file.truncate(len(original))
        for edit in written:
            file.seek(edit.start)
            old_data = original[edit.start:edit.end]
            if file.write(old_data) != len(old_data):
                raise OSError("Не удалось полностью восстановить CSV после ошибки записи.")
        raise


def update_csv(output: Path, contracts: list[Contract], start: date, today: date) -> tuple[int, int]:
    """Обновляет output по contracts и возвращает число добавленных и исправленных записей.

    Дата start ограничивает добавление. Сохранённые экспирации раньше today
    считаются историческими и правке не подлежат.
    """
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(output, os.O_CREAT | os.O_RDWR | getattr(os, "O_BINARY", 0))
    with open(descriptor, "r+b", buffering=0) as file:
        lock_csv(file)
        original = file.read()
        existing = read_csv_records(original)
        additions = []
        edits = []
        for contract in contracts:
            record = existing.get(contract.key)
            if record is None:
                if contract.expiry >= start:
                    additions.append(contract)
                continue
            previous, left, right = record
            if previous.expiry >= today and previous != contract:
                old_row = original[left:right]
                ending = old_row[len(old_row.rstrip(b"\r\n")):]
                replacement = encode_csv_rows([contract]).removesuffix(b"\r\n") + ending
                edits.append(CsvEdit(left, right, replacement))
        updated = len(edits)

        additions.sort(key=lambda row: (row.asset, row.expiry, row.secid))
        if not original:
            edits.append(CsvEdit(0, 0, encode_csv_rows([CSV_COLUMNS, *additions])))
        elif additions:
            separator = b"" if original.endswith((b"\r", b"\n")) else b"\r\n"
            edits.append(CsvEdit(len(original), len(original), separator + encode_csv_rows(additions)))
        if edits:
            write_csv_edits(file, original, edits)
    return len(additions), updated


def main(argv: list[str] | None = None) -> int:
    """Разбирает argv или аргументы командной строки, получает сертификат, обновляет CSV и возвращает код выхода."""
    parser = argparse.ArgumentParser(description="Выгружает даты экспирации фьючерсов MOEX в CSV.")
    parser.add_argument("--instruments", nargs="+", default=["RTS", "MIX"], metavar="КОД",
                        help="Коды базовых активов через пробел (по умолчанию RTS MIX).")
    parser.add_argument("--from", dest="start", type=date.fromisoformat, default="2023-01-01",
                        metavar="ГГГГ-ММ-ДД",
                        help="Первая дата экспирации для добавления (по умолчанию 2023-01-01).")
    parser.add_argument("--ca-file", type=Path, metavar="PEM",
                        help="Локальный сертификат для MOEX ISS вместо загрузки с Госуслуг.")
    args = parser.parse_args(argv)
    instruments = dict.fromkeys(asset.upper() for asset in args.instruments)
    try:
        context = create_moex_context(args.ca_file)
        contracts = []
        for asset in instruments:
            contracts.extend(read_contracts(get_series(asset, context), asset))
        added, updated = update_csv(OUTPUT_PATH, contracts, args.start, date.today())
    except (OSError, ValueError, csv.Error) as error:
        print(f"Ошибка обновления CSV: {error}", file=sys.stderr)
        return 1
    print(f"Добавлено: {added}. Обновлено: {updated}. Файл: {OUTPUT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
