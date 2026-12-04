r"""Общие операции для дневных архивов тиков RTS и MIX.

Планирует даты и контракты, следит за покрытием каждого источника, публикует
дневные Parquet и пропускает готовые файлы при повторном запуске. Загрузчики
архивов сохраняют поле trade_source, объединитель записывает схему без него.
После загрузки выводит последние даты готовых архивов из реестра.

Примеры запуска загрузчиков из корня проекта

    python .\T-Bank\download_ticks.py --from 2023-03-15 --to 2023-03-16
    python .\QScalp\download_ticks.py --from 2023-03-15 --to 2023-03-16
    python .\tick_data_merged\merge_ticks.py --from 2023-03-15 --to 2023-03-16
"""


from __future__ import annotations

import argparse
import csv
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
from functools import cached_property
from http.client import HTTPException
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import NamedTuple
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import urlopen


from moex_futures_expirations import Contract, create_moex_context, lock_csv, read_csv_records


HISTORY_URL = "https://iss.moex.com/iss/history/engines/futures/markets/forts/securities"
EXPIRATIONS_PATH = Path(r"C:\data_quote\futures_expirations.csv")
START_DATE = date(2023, 1, 1)
MOSCOW = timezone(timedelta(hours=3))
ASSETS = ("RTS", "MIX")
RECENT_DAYS = 7
ROLLOVER_LOOKBACK = 30


class ArchiveKey(NamedTuple):
    """Идентифицирует дневной архив по дате, активу и коду контракта."""

    day: date
    asset: str
    secid: str

    def path_in(self, output: Path) -> Path:
        """Возвращает путь к Parquet в каталоге output."""
        return output / self.asset / f"{self.day:%Y}" / f"{self.day:%m}" / f"{self.day}_{self.secid}.parquet"


FetchArchive = Callable[[ArchiveKey], bytes | None]
WriteArchive = Callable[[Path, ArchiveKey, bytes], int]


class SourceUnavailable(Exception):
    """Сигнализирует об общей ошибке доступа, при которой следует прервать загрузку."""


class CalendarUnavailable(Exception):
    """Сигнализирует об ошибке получения предшествующей торговой даты."""


class ArchiveTransport:
    """Читает публичный архив и ограничивает частоту запросов одного запуска."""

    def __init__(self, source: str, supplied_context: Callable[[], ssl.SSLContext] = ssl.create_default_context,
                 *, interval: float = 2.1) -> None:
        """Запоминает источник source, фабрику контекста HTTPS и интервал в секундах."""
        self.source = source
        self.supplied_context = supplied_context
        self.interval = interval
        self.next_archive_request = 0.0

    @cached_property
    def context(self) -> ssl.SSLContext:
        """Возвращает контекст проверки HTTPS для запросов архива."""
        return self.supplied_context()

    def fetch(self, url: str) -> bytes | None:
        """Читает данные по url, возвращает None при HTTP 404 и повторяет временные ошибки."""
        context = self.context
        for attempt in range(3):
            time.sleep(max(0, self.next_archive_request - time.monotonic()))
            self.next_archive_request = time.monotonic() + self.interval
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
                    raise SourceUnavailable(f"{self.source}: отказ в доступе, HTTP {status}.") from error
                if status != 429 and not 500 <= status < 600:
                    raise
                if attempt == 2:
                    raise
                delay = int(retry_after) if retry_after.isdecimal() else (60 if status == 429 else 2 ** attempt)
            except (OSError, HTTPException) as error:
                if isinstance(error, URLError) and isinstance(error.reason, ssl.SSLCertVerificationError):
                    raise SourceUnavailable(f"{self.source}: не удалось проверить сертификат: {error}") from error
                if attempt == 2:
                    raise
                delay = 2 ** attempt
            time.sleep(delay)

        raise AssertionError("Попытки загрузки завершились без результата.")


class MarketCalendar:
    """Читает итоги торгов для определения дат перед экспирацией."""

    def __init__(self, ca_file: Path | None) -> None:
        """Запоминает путь ca_file к доверенным сертификатам ИСС."""
        self.ca_file = ca_file

    @cached_property
    def context(self) -> ssl.SSLContext:
        """Возвращает общий для двух источников контекст проверки HTTPS."""
        try:
            return create_moex_context(self.ca_file)
        except (OSError, ValueError) as error:
            raise SourceUnavailable(str(error)) from error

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


def parquet_origin(fields: dict[bytes, bytes]) -> bytes | None:
    """Возвращает источник из метаданных fields, включая старые файлы Т-Банка."""
    origin = fields.get(b"archive_source")
    if origin is None and b"instrument_uid" in fields and b"ticker_cc" in fields:
        return b"T-Bank"
    return origin


def check_parquet_origins(output: Path, archive_source: str) -> None:
    """Проверяет принадлежащие архиву файлы в output перед привязкой пустого реестра."""
    files = [path for asset in ASSETS for path in (output / asset).glob("*/*/*.parquet") if path.is_file()]
    if not files:
        return

    import pyarrow.parquet as pq

    for path in files:
        try:
            origin = parquet_origin(pq.read_metadata(path).metadata or {})
        except (OSError, ValueError) as error:
            raise ValueError(f"{path}: не удалось определить источник существующего Parquet.") from error
        if origin is None:
            raise ValueError(f"{path}: в существующем Parquet не указан источник.")
        if origin != archive_source.encode():
            source = origin.decode(errors="replace")
            raise ValueError(f"{path}: существующий Parquet принадлежит источнику {source}.")


def open_coverage(output: Path, *, archive_source: str = "T-Bank") -> sqlite3.Connection:
    """Открывает реестр покрытия в output и проверяет его принадлежность archive_source."""
    output.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(output / "coverage.sqlite", timeout=15)
    try:
        connection.execute("BEGIN IMMEDIATE")
        legacy = connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'coverage'"
        ).fetchone()
        connection.execute("""
            CREATE TABLE IF NOT EXISTS archive_identity (
                id INTEGER PRIMARY KEY CHECK (id = 1), source TEXT NOT NULL
            )
        """)
        found = connection.execute("SELECT source FROM archive_identity WHERE id = 1").fetchone()
        owner = found[0] if found else ("T-Bank" if legacy else archive_source)
        if owner != archive_source:
            raise ValueError(f"{output}: реестр принадлежит источнику {owner}, для {archive_source} нужен свой каталог.")
        if found is None:
            if not legacy:
                check_parquet_origins(output, archive_source)
            connection.execute("INSERT INTO archive_identity VALUES (1, ?)", (archive_source,))
        connection.execute("""
            CREATE TABLE IF NOT EXISTS coverage (
                archive_date TEXT NOT NULL, asset TEXT NOT NULL, secid TEXT NOT NULL,
                status TEXT NOT NULL, rows INTEGER, checked_at TEXT NOT NULL, detail TEXT,
                size_bytes INTEGER, mtime_ns INTEGER,
                PRIMARY KEY (archive_date, asset, secid)
            )
        """)
        connection.execute("""
            CREATE TABLE IF NOT EXISTS rollover (
                secid TEXT NOT NULL, expiration_date TEXT NOT NULL, previous_session TEXT NOT NULL,
                PRIMARY KEY (secid, expiration_date)
            )
        """)
        connection.commit()
    except BaseException:
        connection.close()
        raise
    return connection


def resolve_rollovers(contracts: list[Contract], start: date, end: date, today: date,
                      connection: sqlite3.Connection, sources: MarketCalendar) -> tuple[dict[tuple[str, date], date], int]:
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


def save_parquet(output: Path, key: ArchiveKey, trades: list[tuple], *, archive_source: str,
                 metadata: dict[str, str], extra_fields: tuple = (), include_trade_source: bool = True) -> int:
    """Записывает строки trades в дневной Parquet key и возвращает число сделок.

    В metadata передаются поля источника, extra_fields задаёт дополнительные
    колонки после общей схемы. При include_trade_source=False поле
    trade_source отсутствует и в trades, и в файле. Новый файл публикуется
    атомарно после проверки.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not trades:
        raise ValueError("Получен архив без сделок.")
    source_fields = [("trade_source", pa.string())] if include_trade_source else []
    schema = pa.schema([
        ("ts_msk", pa.timestamp("us")), ("price", pa.int32()), ("quantity", pa.int32()),
        ("direction", pa.int8()), *source_fields, ("source_row", pa.int32()),
        *extra_fields,
    ], metadata={**metadata, "asset": key.asset, "secid": key.secid, "archive_date": key.day.isoformat(),
                 "timezone": "Europe/Moscow", "archive_source": archive_source})
    row_index = schema.get_field_index("source_row")
    trades.sort(key=lambda row: (row[0], row[row_index]))
    table = pa.Table.from_arrays([pa.array(values, type=field.type)
                                  for values, field in zip(zip(*trades), schema, strict=True)], schema=schema)
    destination = key.path_in(output)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=destination.parent, prefix=f".{destination.stem}-", suffix=".tmp",
                            delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        dictionary_columns = [name for name in ("direction", "trade_source", "price") if name in schema.names]
        pq.write_table(table, staged, compression="zstd", row_group_size=65_536, use_dictionary=dictionary_columns)
        if pq.read_metadata(staged).num_rows != len(trades):
            raise ValueError("Число записанных сделок не совпадает с исходным архивом.")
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


def ready_rows(path: Path, key: ArchiveKey, archive_source: str) -> int | None:
    """Восстанавливает число строк готового файла path после сбоя записи реестра."""
    import pyarrow.parquet as pq

    try:
        metadata = pq.read_metadata(path)
    except (OSError, ValueError):
        return None
    fields = metadata.metadata or {}
    origin = parquet_origin(fields)
    if origin is not None and origin != archive_source.encode():
        raise ValueError(f"{path}: файл относится к другому источнику ({origin.decode(errors='replace')}).")
    if (origin == archive_source.encode() and fields.get(b"asset") == key.asset.encode() and fields.get(b"secid") == key.secid.encode()
            and fields.get(b"archive_date") == key.day.isoformat().encode()
            and fields.get(b"timezone") == b"Europe/Moscow"):
        return metadata.num_rows or None
    return None


def synchronize(output: Path, jobs: list[ArchiveKey], fetch_archive: FetchArchive,
                today: date, *, write_archive: WriteArchive, archive_source: str,
                retry_missing: bool = False, refresh: bool = False) -> int:
    """Докачивает jobs в output и выводит последние готовые даты RTS и MIX из реестра.

    Функции fetch_archive и write_archive читают и записывают архивы archive_source.
    Дата today определяет давность пропусков. Флаги retry_missing и refresh
    включают повторную проверку старых пропусков и обновление готовых файлов.
    Возвращает число ошибок загрузки и записи.
    """
    counts = Counter()
    output.mkdir(parents=True, exist_ok=True)
    with (output / ".download.lock").open("a+b") as lock, closing(open_coverage(output, archive_source=archive_source)) as connection:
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
            if not ready and file is not None and (rows := ready_rows(path, key, archive_source)) is not None:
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
                            record_status(connection, key, "pending" if recent else "missing", detail="Архив не найден")
                        counts["pending" if recent else "missing"] += 1
                        if recent or refresh:
                            print(f"{key.day} {key.secid}: архив пока недоступен.", flush=True)
                    else:
                        rows = write_archive(output, key, payload)
                        record_status(connection, key, "ready", rows, file=path.stat())
                        counts["saved"] += 1
                        print(f"{key.day} {key.secid}: сохранено {rows:,} сделок.", flush=True)
                except (OSError, HTTPException, ValueError, OverflowError, csv.Error,
                        EOFError, zipfile.BadZipFile, zlib.error) as error:
                    if not ready:
                        record_status(connection, key, "error", detail=str(error))
                    counts["errors"] += 1
                    print(f"{key.day} {key.secid}: {error}", file=sys.stderr, flush=True)

        for asset in sorted(ASSETS):
            latest = connection.execute("""
                SELECT archive_date, secid FROM coverage
                WHERE asset = :asset AND status = 'ready' AND archive_date = (
                    SELECT MAX(archive_date) FROM coverage WHERE asset = :asset AND status = 'ready'
                )
                ORDER BY secid
            """, {"asset": asset}).fetchall()
            if latest:
                secids = ", ".join(secid for _, secid in latest)
                print(f"{asset}: последняя сохранённая дата {latest[0][0]} ({secids}).")
            else:
                print(f"{asset}: сохранённых данных нет.")

    print(f"Сохранено {counts['saved']}, уже было {counts['skipped']}, ожидается {counts['pending']}, "
          f"нет архива {counts['missing']}, ошибок {counts['errors']}.")
    return counts["errors"]


def run_download(argv: list[str] | None, *, archive_source: str, output_path: Path,
                 make_source: Callable[[list[Contract], MarketCalendar], tuple[FetchArchive, WriteArchive]]) -> int:
    """Разбирает argv и загружает архив источника archive_source в output_path по умолчанию.

    Функция make_source получает контракты и календарь, возвращает функции чтения
    и записи конкретного архива. Результат равен коду завершения команды.
    """
    today = datetime.now(MOSCOW).date()
    parser = argparse.ArgumentParser(description=f"Загрузить тиковые сделки RTS и MIX из открытого архива {archive_source}.")
    parser.add_argument("--from", dest="start", type=date.fromisoformat, default=START_DATE,
                        help="первая дата включительно, по умолчанию 2023-01-01")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, default=today - timedelta(days=1),
                        help="последняя дата включительно, по умолчанию вчера по Москве")
    parser.add_argument("--instruments", nargs="+", choices=ASSETS, default=ASSETS, help="активы RTS и/или MIX")
    parser.add_argument("--expirations", type=Path, default=EXPIRATIONS_PATH, help="путь к CSV экспираций")
    parser.add_argument("--output", type=Path, default=output_path, help="каталог архива Parquet")
    parser.add_argument("--retry-missing", action="store_true", help="перепроверить и старые пропуски архива")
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
        calendar = MarketCalendar(args.ca_file)
        fetch_archive, write_archive = make_source(contracts, calendar)
        with closing(open_coverage(args.output, archive_source=archive_source)) as connection:
            previous_sessions, calendar_errors = resolve_rollovers(
                contracts, args.start, args.end, today, connection, calendar,
            )
        jobs = plan_jobs(contracts, args.start, args.end, previous_sessions)
        download_errors = synchronize(args.output, jobs, fetch_archive, today, write_archive=write_archive,
                                      archive_source=archive_source, retry_missing=args.retry_missing,
                                      refresh=args.refresh)
        return int(calendar_errors + download_errors > 0)
    except ImportError as error:
        print(f"Для записи Parquet установите зависимость из {archive_source}/requirements.txt: {error}", file=sys.stderr)
    except (OSError, ValueError, SourceUnavailable, sqlite3.Error, csv.Error) as error:
        print(f"Ошибка загрузки: {error}", file=sys.stderr)
    return 1
