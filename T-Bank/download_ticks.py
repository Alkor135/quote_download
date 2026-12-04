r"""Докачивает обезличенные тиковые сделки RTS и MIX из открытого архива Т-Банка.

Читает экспирации из CSV и запрашивает ближайший контракт для каждой даты.
В предыдущий торговый день и в день экспирации запрашивает также следующий
контракт. Сохраняет каждый доступный дневной архив, включая выходные, в
отдельный Parquet с Zstandard и временем сделки в МСК.
Реестр SQLite позволяет пропускать готовые файлы и повторять недавние пропуски.
В конце загрузки скрипт выводит последние даты готовых архивов RTS и MIX из всего реестра.

Примеры запуска из корня проекта

    python .\T-Bank\download_ticks.py
    python .\T-Bank\download_ticks.py --from 2023-03-15 --to 2023-03-17
    python .\T-Bank\download_ticks.py --instruments RTS --from 2023-03-15 --to 2023-03-16 --retry-missing

    # Обновление одной даты
    python .\T-Bank\download_ticks.py --from 2023-03-16 --to 2023-03-16 --refresh

    # Полное обновление с 2023 года по вчерашний день МСК
    python .\T-Bank\download_ticks.py --from 2023-01-01 --refresh
"""


from __future__ import annotations

import csv
import gzip
import io
import re
import sys
import zipfile
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import urlencode

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moex_futures_expirations import Contract
from tick_archive import (
    MOSCOW, ArchiveKey, ArchiveTransport, CalendarUnavailable, FetchArchive, MarketCalendar,
    WriteArchive, open_coverage, plan_jobs, resolve_rollovers, run_download, save_parquet,
    synchronize as synchronize_archive,
)


ARCHIVE_URL = "https://invest-public-api.tbank.ru/history-trades"
OUTPUT_PATH = Path(r"C:\data_quote\tick_data_T-Bank")
ARCHIVE_COLUMNS = {
    "TRADE_TS", "TICKER_CC", "DIRECTION", "PRICE", "QUANTITY", "TRADE_SOURCE", "INSTRUMENT_UID",
}
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z")
DIRECTIONS = {"BUY": 1, "SELL": -1, "UNSPECIFIED": 0, "UNKNOWN": 0, "": 0}


def unpack_csv(payload: bytes) -> bytes:
    """Возвращает содержимое CSV из ответа в gzip, ZIP или без сжатия."""
    if payload.startswith(b"\x1f\x8b"):
        return gzip.decompress(payload)
    if zipfile.is_zipfile(io.BytesIO(payload)):
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            members = [item for item in archive.infolist() if item.filename.lower().endswith(".csv")]
            if len(members) != 1:
                raise ValueError("В архиве ожидался один CSV.")
            return archive.read(members[0])
    return payload


def save_archive(output: Path, key: ArchiveKey, payload: bytes) -> int:
    """Проверяет CSV в payload, атомарно записывает Parquet для key и возвращает число сделок."""
    with io.TextIOWrapper(io.BytesIO(unpack_csv(payload)), encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if set(reader.fieldnames or ()) != ARCHIVE_COLUMNS or len(reader.fieldnames) != len(ARCHIVE_COLUMNS):
            raise ValueError("Заголовок CSV не соответствует формату архива Т-Банка.")
        trades = []
        uid = None
        for source_row, row in enumerate(reader, 1):
            try:
                ticker, instrument_uid = row["TICKER_CC"], row["INSTRUMENT_UID"]
                if ticker != f"{key.secid}_SPBFUT" or not instrument_uid or uid not in (None, instrument_uid):
                    raise ValueError("неожиданный идентификатор контракта")
                uid = instrument_uid
                if not TIMESTAMP.fullmatch(row["TRADE_TS"]):
                    raise ValueError("ожидалось время UTC с точностью до микросекунд")
                timestamp = datetime.fromisoformat(row["TRADE_TS"].removesuffix("Z") + "+00:00")
                price, quantity = Decimal(row["PRICE"]), int(row["QUANTITY"])
                if not price.is_finite() or price != price.to_integral_value() or quantity <= 0:
                    raise ValueError("ожидалась целая цена и положительный объём в лотах")
                if not row["TRADE_SOURCE"] or None in row:
                    raise ValueError("неполная или лишняя колонка в строке")
                timestamp_msk = timestamp.astimezone(MOSCOW).replace(tzinfo=None)
                trades.append((timestamp_msk, int(price), quantity, DIRECTIONS[row["DIRECTION"]],
                               row["TRADE_SOURCE"], source_row))
            except (TypeError, ValueError, InvalidOperation, KeyError) as error:
                raise ValueError(f"Строка данных {source_row}: {error}") from error

    return save_parquet(output, key, trades, archive_source="T-Bank",
                        metadata={"ticker_cc": f"{key.secid}_SPBFUT", "instrument_uid": uid or ""})


def make_source(_contracts: list[Contract], calendar: MarketCalendar) -> tuple[FetchArchive, WriteArchive]:
    """Возвращает чтение архива через контекст HTTPS из calendar и запись Parquet."""
    transport = ArchiveTransport("Т-Банк", lambda: calendar.context)

    def fetch(key: ArchiveKey) -> bytes | None:
        """Возвращает дневной архив key или отсутствие файла в Т-Банке."""
        query = urlencode({"instrumentId": f"{key.secid}_SPBFUT"})
        return transport.fetch(f"{ARCHIVE_URL}/{key.day}?{query}")

    return fetch, save_archive


def synchronize(output: Path, jobs: list[ArchiveKey], fetch_archive: Callable[[ArchiveKey], bytes | None],
                today: date, *, retry_missing: bool = False, refresh: bool = False) -> int:
    """Докачивает jobs в output с функцией fetch_archive и возвращает число ошибок."""
    return synchronize_archive(output, jobs, fetch_archive, today, write_archive=save_archive,
                               archive_source="T-Bank", retry_missing=retry_missing, refresh=refresh)


def main(argv: list[str] | None = None) -> int:
    """Читает параметры argv, запускает архив Т-Банка и возвращает код завершения."""
    return run_download(argv, archive_source="T-Bank", output_path=OUTPUT_PATH, make_source=make_source)


if __name__ == "__main__":
    raise SystemExit(main())
