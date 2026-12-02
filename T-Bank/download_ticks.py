r"""Докачивает обезличенные тиковые сделки RTS и MIX из открытого архива Т-Банка.

Читает экспирации из CSV и запрашивает ближайший контракт для каждой даты.
В предыдущий торговый день и в день экспирации запрашивает также следующий
контракт. Сохраняет каждый доступный дневной архив, включая выходные, в
отдельный Parquet с Zstandard и временем сделки в МСК.
Реестр SQLite позволяет пропускать готовые файлы и повторять недавние пропуски.

Примеры запуска из корня проекта:
    python .\T-Bank\download_ticks.py
    python .\T-Bank\download_ticks.py --from 2023-03-15 --to 2023-03-17
    python .\T-Bank\download_ticks.py --instruments RTS --from 2023-03-15 --to 2023-03-16 --retry-missing
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import os
import re
import sqlite3
import ssl
import sys
import time
import zipfile
import zlib
from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import cached_property
from http.client import HTTPException
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import NamedTuple
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import urlopen

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moex_futures_expirations import Contract, create_moex_context, lock_csv, read_csv_records


ARCHIVE_URL = "https://invest-public-api.tbank.ru/history-trades"
HISTORY_URL = "https://iss.moex.com/iss/history/engines/futures/markets/forts/securities"
EXPIRATIONS_PATH = Path(r"C:\data_quote\futures_expirations.csv")
OUTPUT_PATH = Path(r"C:\data_quote\tick_data_T-Bank")
START_DATE = date(2023, 1, 1)
MOSCOW = timezone(timedelta(hours=3))
ASSETS = ("RTS", "MIX")
RECENT_DAYS = 7
ROLLOVER_LOOKBACK = 30
ARCHIVE_COLUMNS = {
    "TRADE_TS", "TICKER_CC", "DIRECTION", "PRICE", "QUANTITY", "TRADE_SOURCE", "INSTRUMENT_UID",
}
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z")
DIRECTIONS = {"BUY": 1, "SELL": -1, "UNSPECIFIED": 0, "UNKNOWN": 0, "": 0}


class ArchiveKey(NamedTuple):
    """Идентифицирует дневной архив по дате, активу и коду контракта."""

    day: date
    asset: str
    secid: str

    @property
    def ticker(self) -> str:
        """Возвращает идентификатор контракта для URL Т-Банка."""
        return f"{self.secid}_SPBFUT"

    def path_in(self, output: Path) -> Path:
        """Возвращает путь к Parquet в каталоге output."""
        return output / self.asset / f"{self.day:%Y}" / f"{self.day:%m}" / f"{self.day}_{self.secid}.parquet"


class SourceUnavailable(Exception):
    """Сигнализирует об общей ошибке доступа, при которой следует прервать загрузку."""


class CalendarUnavailable(Exception):
    """Сигнализирует об ошибке получения предшествующей торговой даты."""


class MarketSources:
    """Получает архивы Т-Банка и проверяет даты перед экспирацией через ИСС."""

    def __init__(self, ca_file: Path | None) -> None:
        """Запоминает путь ca_file к доверенным сертификатам и время последнего запроса."""
        self.ca_file = ca_file
        self.next_archive_request = 0.0

    @cached_property
    def context(self) -> ssl.SSLContext:
        """Возвращает общий для двух источников контекст проверки HTTPS."""
        try:
            return create_moex_context(self.ca_file)
        except (OSError, ValueError) as error:
            raise SourceUnavailable(str(error)) from error

    def archive(self, key: ArchiveKey) -> bytes | None:
        """Возвращает архив key либо None при HTTP 404, повторяет временные ошибки."""
        url = f"{ARCHIVE_URL}/{key.day}?{urlencode({'instrumentId': key.ticker})}"
        context = self.context
        for attempt in range(3):
            time.sleep(max(0, self.next_archive_request - time.monotonic()))
            self.next_archive_request = time.monotonic() + 2.1
            try:
                with urlopen(url, context=context, timeout=30) as response:
                    return response.read()
            except HTTPError as error:
                status = error.code
                retry_after = error.headers.get("Retry-After", "")
                error.close()
                if status == 404:
                    return None
                if status in (401, 403):
                    raise SourceUnavailable(f"Т-Банк отказал в доступе, HTTP {status}.") from error
                if status != 429 and not 500 <= status < 600:
                    raise
                if attempt == 2:
                    raise
                delay = int(retry_after) if retry_after.isdecimal() else (60 if status == 429 else 2 ** attempt)
            except (OSError, HTTPException) as error:
                if isinstance(error, URLError) and isinstance(error.reason, ssl.SSLCertVerificationError):
                    raise SourceUnavailable(f"Не удалось проверить сертификат Т-Банка: {error}") from error
                if attempt == 2:
                    raise
                delay = 2 ** attempt
            time.sleep(delay)

        raise AssertionError("Попытки загрузки завершились без результата.")

    def previous_session(self, contract: Contract) -> tuple[date, bool]:
        """Возвращает предыдущую дату с торгами и признак публикации итогов экспирации."""
        query = urlencode({
            "from": contract.expiry - timedelta(days=ROLLOVER_LOOKBACK), "till": contract.expiry,
            "iss.only": "history", "iss.meta": "off", "history.columns": "BOARDID,TRADEDATE,NUMTRADES",
        })
        url = f"{HISTORY_URL}/{quote(contract.secid, safe='')}.json?{query}"
        context = self.context
        try:
            with urlopen(url, context=context, timeout=12) as response:
                history = json.load(response)["history"]
            trades = [dict(zip(history["columns"], row, strict=True)) for row in history["data"]]
            active_days = {date.fromisoformat(row["TRADEDATE"]) for row in trades
                           if row["BOARDID"] == "RFUD" and (row["NUMTRADES"] or 0) > 0}
            return max(day for day in active_days if day < contract.expiry), contract.expiry in active_days
        except (OSError, HTTPException, KeyError, TypeError, ValueError) as error:
            raise CalendarUnavailable(f"Не удалось определить предыдущий торговый день для {contract.secid}: {error}") from error


def open_coverage(output: Path) -> sqlite3.Connection:
    """Открывает или создаёт реестр покрытия и кэш подтверждённых дат в output."""
    output.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(output / "coverage.sqlite", timeout=15)
    try:
        connection.executescript("""
            CREATE TABLE IF NOT EXISTS coverage (
                archive_date TEXT NOT NULL, asset TEXT NOT NULL, secid TEXT NOT NULL,
                status TEXT NOT NULL, rows INTEGER, checked_at TEXT NOT NULL, detail TEXT,
                size_bytes INTEGER, mtime_ns INTEGER,
                PRIMARY KEY (archive_date, asset, secid)
            );
            CREATE TABLE IF NOT EXISTS rollover (
                secid TEXT NOT NULL, expiration_date TEXT NOT NULL, previous_session TEXT NOT NULL,
                PRIMARY KEY (secid, expiration_date)
            );
        """)
    except sqlite3.Error:
        connection.close()
        raise
    return connection


def resolve_rollovers(contracts: list[Contract], start: date, end: date, today: date,
                      connection: sqlite3.Connection, sources: MarketSources) -> tuple[dict[tuple[str, date], date], int]:
    """Возвращает предыдущие торговые дни для периода start–end и количество ошибок календаря."""
    last_expiry = min(today, end + timedelta(days=ROLLOVER_LOOKBACK))
    result = {}
    errors = 0
    for contract in contracts:
        if not start <= contract.expiry <= last_expiry:
            continue
        identity = (contract.secid, contract.expiry.isoformat())
        cached = connection.execute(
            "SELECT previous_session FROM rollover WHERE secid = ? AND expiration_date = ?", identity,
        ).fetchone()
        if cached is not None:
            result[contract.asset, contract.expiry] = date.fromisoformat(cached[0])
            continue
        try:
            previous_day, closed = sources.previous_session(contract)
        except CalendarUnavailable as error:
            errors += 1
            print(str(error), file=sys.stderr, flush=True)
            continue
        result[contract.asset, contract.expiry] = previous_day
        if closed:
            with connection:
                connection.execute("INSERT OR IGNORE INTO rollover VALUES (?, ?, ?)",
                                   (*identity, previous_day.isoformat()))
    return result, errors


def plan_jobs(contracts: Iterable[Contract], start: date, end: date,
              previous_sessions: dict[tuple[str, date], date]) -> list[ArchiveKey]:
    """Строит список дат и контрактов от end к start с учётом предыдущих сессий."""
    by_asset = defaultdict(list)
    for contract in contracts:
        by_asset[contract.asset].append(contract)
    jobs = []
    for asset, series in by_asset.items():
        series.sort(key=lambda contract: contract.expiry)
        expiries = [contract.expiry for contract in series]
        if len(set(expiries)) != len(expiries):
            raise ValueError(f"{asset}: несколько контрактов с одной датой экспирации.")
        if end >= expiries[-1]:
            raise ValueError(f"{asset}: обновите CSV экспираций, нет следующего контракта после {series[-1].secid}.")
        for offset in range((end - start).days + 1):
            day = end - timedelta(days=offset)
            index = bisect_left(expiries, day)
            front = series[index]
            jobs.append(ArchiveKey(day, asset, front.secid))
            if day in (front.expiry, previous_sessions.get((asset, front.expiry))):
                if index + 1 == len(series):
                    raise ValueError(f"{asset}: нет следующего контракта после {front.secid}.")
                jobs.append(ArchiveKey(day, asset, series[index + 1].secid))
    return sorted(jobs, key=lambda job: job.day, reverse=True)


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
    import pyarrow as pa
    import pyarrow.parquet as pq

    with io.TextIOWrapper(io.BytesIO(unpack_csv(payload)), encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if set(reader.fieldnames or ()) != ARCHIVE_COLUMNS or len(reader.fieldnames) != len(ARCHIVE_COLUMNS):
            raise ValueError("Заголовок CSV не соответствует формату архива Т-Банка.")
        trades = []
        uid = None
        for source_row, row in enumerate(reader, 1):
            try:
                ticker, instrument_uid = row["TICKER_CC"], row["INSTRUMENT_UID"]
                if ticker != key.ticker or not instrument_uid or uid not in (None, instrument_uid):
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

    if not trades:
        raise ValueError("Получен CSV без сделок.")
    trades.sort(key=lambda row: (row[0], row[-1]))
    schema = pa.schema([
        ("ts_msk", pa.timestamp("us")), ("price", pa.int32()), ("quantity", pa.int32()),
        ("direction", pa.int8()), ("trade_source", pa.string()), ("source_row", pa.int32()),
    ], metadata={"asset": key.asset, "secid": key.secid, "ticker_cc": key.ticker,
                 "archive_date": key.day.isoformat(), "instrument_uid": uid, "timezone": "Europe/Moscow"})
    table = pa.Table.from_arrays([pa.array(values, type=field.type)
                                  for values, field in zip(zip(*trades), schema, strict=True)], schema=schema)
    destination = key.path_in(output)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, prefix=f".{destination.stem}-", suffix=".tmp",
                            delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        pq.write_table(table, staged, compression="zstd", row_group_size=65_536,
                       use_dictionary=["direction", "trade_source", "price"])
        if pq.read_metadata(staged).num_rows != len(trades):
            raise ValueError("Число записанных сделок не совпадает с CSV.")
        os.replace(staged, destination)
    finally:
        staged.unlink(missing_ok=True)
    return len(trades)


def record_status(connection: sqlite3.Connection, key: ArchiveKey, status: str,
                  rows: int | None = None, detail: str | None = None, file: os.stat_result | None = None) -> None:
    """Записывает текущее состояние, объём и пояснение для пары key в реестре."""
    with connection:
        connection.execute("""
            INSERT INTO coverage VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (archive_date, asset, secid) DO UPDATE SET
                status = excluded.status, rows = excluded.rows,
                checked_at = excluded.checked_at, detail = excluded.detail,
                size_bytes = excluded.size_bytes, mtime_ns = excluded.mtime_ns
        """, (key.day.isoformat(), key.asset, key.secid, status, rows,
              datetime.now(MOSCOW).isoformat(timespec="seconds"), detail,
              file.st_size if file else None, file.st_mtime_ns if file else None))


def ready_rows(path: Path, key: ArchiveKey) -> int | None:
    """Восстанавливает число строк готового файла path после сбоя записи реестра."""
    import pyarrow.parquet as pq

    try:
        metadata = pq.read_metadata(path)
    except (OSError, ValueError):
        return None
    fields = metadata.metadata or {}
    if (fields.get(b"asset") == key.asset.encode() and fields.get(b"secid") == key.secid.encode()
            and fields.get(b"archive_date") == key.day.isoformat().encode()
            and fields.get(b"timezone") == b"Europe/Moscow"):
        return metadata.num_rows or None
    return None


def synchronize(output: Path, jobs: list[ArchiveKey], fetch_archive: Callable[[ArchiveKey], bytes | None],
                today: date, *, retry_missing: bool = False, refresh: bool = False) -> int:
    """Загружает запланированные архивы, восстанавливает реестр и возвращает число ошибок."""
    counts = Counter()
    latest = defaultdict(list)
    output.mkdir(parents=True, exist_ok=True)
    with (output / ".download.lock").open("a+b") as lock, closing(open_coverage(output)) as connection:
        lock.seek(0)
        lock_csv(lock)
        states = {ArchiveKey(date.fromisoformat(day), asset, secid): (status, size, mtime)
                  for day, asset, secid, status, size, mtime in connection.execute(
                      "SELECT archive_date, asset, secid, status, size_bytes, mtime_ns FROM coverage")}
        for key in jobs:
            status, size, mtime = states.get(key, (None, None, None))
            path = key.path_in(output)
            try:
                file = path.stat()
            except FileNotFoundError:
                file = None
            ready = file is not None and (status, size, mtime) == ("ready", file.st_size, file.st_mtime_ns)
            if not ready and file is not None and (rows := ready_rows(path, key)) is not None:
                record_status(connection, key, "ready", rows, file=file)
                ready = True

            recent = (today - key.day).days <= RECENT_DAYS
            if not refresh and ready:
                counts["skipped"] += 1
            elif not refresh and not retry_missing and status == "missing" and not recent:
                counts["missing"] += 1
            else:
                try:
                    payload = fetch_archive(key)
                    if payload is None:
                        if not ready:
                            record_status(connection, key, "pending" if recent else "missing", detail="HTTP 404")
                        counts["pending" if recent else "missing"] += 1
                        if recent or refresh:
                            print(f"{key.day} {key.secid}: архив пока недоступен (HTTP 404).", flush=True)
                    else:
                        rows = save_archive(output, key, payload)
                        record_status(connection, key, "ready", rows, file=path.stat())
                        counts["saved"] += 1
                        ready = True
                        print(f"{key.day} {key.secid}: сохранено {rows:,} сделок.", flush=True)
                except (OSError, HTTPException, ValueError, OverflowError, csv.Error,
                        EOFError, zipfile.BadZipFile, zlib.error) as error:
                    if not ready:
                        record_status(connection, key, "error", detail=str(error))
                    counts["errors"] += 1
                    print(f"{key.day} {key.secid}: {error}", file=sys.stderr, flush=True)

            if ready and (not latest[key.asset] or latest[key.asset][0].day == key.day):
                latest[key.asset].append(key)

    for asset, keys in sorted(latest.items()):
        secids = ", ".join(key.secid for key in keys)
        print(f"{asset}: последняя сохранённая дата {keys[0].day} ({secids}).")
    print(f"Сохранено {counts['saved']}, уже было {counts['skipped']}, ожидается {counts['pending']}, "
          f"нет архива {counts['missing']}, ошибок {counts['errors']}.")
    return counts["errors"]


def main(argv: list[str] | None = None) -> int:
    """Читает аргументы argv, синхронизирует архив и возвращает код выхода."""
    today = datetime.now(MOSCOW).date()
    parser = argparse.ArgumentParser(description="Загрузить тиковые сделки RTS и MIX из открытого архива Т-Банка.")
    parser.add_argument("--from", dest="start", type=date.fromisoformat, default=START_DATE,
                        help="первая дата включительно, по умолчанию 2023-01-01")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, default=today - timedelta(days=1),
                        help="последняя дата включительно, по умолчанию вчера по Москве")
    parser.add_argument("--instruments", nargs="+", choices=ASSETS, default=ASSETS, help="активы RTS и/или MIX")
    parser.add_argument("--expirations", type=Path, default=EXPIRATIONS_PATH, help="путь к CSV экспираций")
    parser.add_argument("--output", type=Path, default=OUTPUT_PATH, help="каталог архива Parquet")
    parser.add_argument("--retry-missing", action="store_true", help="повторить и старые ответы HTTP 404")
    parser.add_argument("--refresh", action="store_true", help="заново запросить все файлы выбранного периода")
    parser.add_argument("--ca-file", type=Path, help="доверенный PEM вместо сертификата НУЦ с Госуслуг")
    args = parser.parse_args(argv)
    if not START_DATE <= args.start <= args.end < today:
        parser.error("укажите даты с 2023-01-01 по вчерашний день включительно, в порядке возрастания")

    try:
        records = read_csv_records(args.expirations.read_bytes())
        contracts = [contract for contract, _, _ in records.values() if contract.asset in args.instruments]
        for asset in args.instruments:
            if not any(contract.asset == asset for contract in contracts):
                raise ValueError(f"В CSV экспираций отсутствуют контракты {asset}.")
        if any(not re.fullmatch(r"[A-Z0-9]+", contract.secid) for contract in contracts):
            raise ValueError("В CSV есть недопустимый код контракта SECID.")
        sources = MarketSources(args.ca_file)
        with closing(open_coverage(args.output)) as connection:
            previous_sessions, calendar_errors = resolve_rollovers(
                contracts, args.start, args.end, today, connection, sources,
            )
        jobs = plan_jobs(contracts, args.start, args.end, previous_sessions)
        download_errors = synchronize(args.output, jobs, sources.archive, today, retry_missing=args.retry_missing,
                                      refresh=args.refresh)
        return int(calendar_errors + download_errors > 0)
    except ImportError as error:
        print(f"Для записи Parquet установите зависимость из T-Bank/requirements.txt: {error}", file=sys.stderr)
    except (OSError, ValueError, SourceUnavailable, sqlite3.Error, csv.Error) as error:
        print(f"Ошибка загрузки: {error}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
