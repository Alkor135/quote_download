r"""Собирает сверенную историю сделок RTS и MIX из Т-Банка, QScalp и QUIK.

Обрабатывает календарные даты по вчерашний день МСК. В QUIK читает короткие
снимки недельных SQLite, в других источниках читает дневные Parquet. Сохраняет
биржевые сделки в отдельный Parquet на дату и контракт с полями source и
source_mask для происхождения строк. Сопоставление сделок выполняет модуль
src/reconcile.py. Реестр фиксирует входные данные и сверку. Полоса прогресса
показывает этапы поиска источников и обработки разделов. В конце скрипт
выводит первую и последнюю даты со сделками в реестре по RTS и MIX.
При дозаписи полный дневной файл пересчитывается только для изменившихся
источников или версии сверки. Сделки QScalp и QUIK с биржевыми номерами
сохраняются, а Т-Банк дополняет отсутствующие даты, контракты и минуты.

Примеры запуска из корня проекта

    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py --output C:\data_quote\tick_data_merged
    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py --output C:\data_quote\tick_data_merged --from 2026-11-30 --to 2026-12-01
    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py --output C:\data_quote\tick_data_merged --instruments RTS --from 2026-12-01 --refresh
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from collections.abc import Callable
from contextlib import closing
from datetime import date, datetime, timedelta
from functools import partial
from hashlib import blake2b
from pathlib import Path
from struct import Struct

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pyarrow as pa
import pyarrow.parquet as pq

from moex_futures_expirations import lock_csv, read_csv_records
from tick_archive import ASSETS, EXPIRATIONS_PATH, MOSCOW, START_DATE, ArchiveKey, parquet_origin, save_parquet
from tick_data_merged.src.progress import Progress
from tick_data_merged.src.reconcile import (BANK, MILLISECOND_US, QSCALP, QUIK, SECOND_US, SOURCE_NAMES,
                                            Tick, merge_ticks, minute_differences)


DATA_ROOT = Path(r"C:\data_quote")
EPOCH = date(1970, 1, 1)
DAY_US = 86_400_000_000
MSK_OFFSET_US = 10_800_000_000
QUIK_RECORD = Struct("<qqdqq")
PARTITION_NAME = re.compile(r"(\d{4}-\d{2}-\d{2})_([A-Z0-9]+)\.parquet\Z")
VERSION = 3
QUIK_COLUMNS = "exchange_ts_us, trade_num, price, qty, flags"


def file_stamp(path: Path) -> list[int] | None:
    """Возвращает размер и время модификации path, если файл существует."""
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return [stat.st_size, stat.st_mtime_ns]


def open_quik(path: Path) -> sqlite3.Connection:
    """Открывает SQLite QUIK path для чтения с учётом зафиксированных записей в WAL."""
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)


def quik_inventory(path: Path, cache: sqlite3.Connection, today: date,
                   report: Callable[[str], None]) -> list[tuple[str, int, str]]:
    """Возвращает контрольные суммы дат до today из path и сообщает report о ходе чтения."""
    wal = path.with_name(path.name + "-wal")
    version = json.dumps([VERSION, file_stamp(path), file_stamp(wal)])
    cached = cache.execute("SELECT version, inventory, before_date FROM quik_inventory WHERE path=?",
                           (str(path),)).fetchone()
    today_text = today.isoformat()
    if cached and cached[0] == version and (cached[2] is None or cached[2] == today_text):
        return json.loads(cached[1])

    limit = (today - EPOCH).days * DAY_US - MSK_OFFSET_US
    digests = {}
    with closing(open_quik(path)) as db:
        db.execute("BEGIN")
        has_newer = db.execute("SELECT 1 FROM trades WHERE exchange_ts_us >= ? LIMIT 1", (limit,)).fetchone()
        rows = db.execute(f"SELECT contract_code, {QUIK_COLUMNS} FROM trades "
                          "WHERE exchange_ts_us < ? ORDER BY contract_code, exchange_ts_us, trade_num", (limit,))
        for count, (code, *row) in enumerate(rows, start=1):
            day = (row[0] + MSK_OFFSET_US) // DAY_US
            key = code, day
            if key not in digests:
                digests[key] = blake2b(digest_size=16)
            digests[key].update(QUIK_RECORD.pack(*row))
            if count % 20_000 == 0:
                report(f"прочитано строк {count} | {path.name}")
    inventory = [(code, day, value.hexdigest()) for (code, day), value in digests.items()]
    if version == json.dumps([VERSION, file_stamp(path), file_stamp(wal)]):
        with cache:
            cache.execute("INSERT OR REPLACE INTO quik_inventory VALUES (?, ?, ?, ?)",
                          (str(path), version, json.dumps(inventory), today_text if has_newer else None))
    return inventory


def collect_inputs(args: argparse.Namespace, cache: sqlite3.Connection) -> dict:
    """Показывает поиск источников и возвращает версии файлов по датам и контрактам из args."""
    inputs = defaultdict(lambda: defaultdict(list))
    folders = [(source, folder, asset) for source, folder in ((BANK, args.tbank), (QSCALP, args.qscalp))
               for asset in args.instruments]
    with closing(Progress("Поиск Parquet", len(folders))) as progress:
        for index, (source, folder, asset) in enumerate(folders):
            progress.show(index, f"{SOURCE_NAMES[source]} {asset}")
            for path in (folder / asset).glob("*/*/*.parquet"):
                found = PARTITION_NAME.fullmatch(path.name)
                if found is None:
                    continue
                day = date.fromisoformat(found[1])
                key = ArchiveKey(day, asset, found[2])
                if args.start <= day <= args.end and path == key.path_in(folder):
                    stamp = file_stamp(path)
                    if stamp is not None:
                        inputs[key][source].append((path, stamp))
        progress.show(len(folders), force=True)

    contracts = {contract.secid: contract.asset
                 for contract, _, _ in read_csv_records(args.expirations.read_bytes()).values()
                 if contract.asset in args.instruments}
    databases = sorted(args.quik.glob("ticks_*.sqlite"))
    with closing(Progress("Проверка SQLite QUIK", len(databases))) as progress:
        for index, path in enumerate(databases):
            progress.show(index, path.name)
            for code, offset, digest in quik_inventory(path, cache, args.today, partial(progress.show, index)):
                day = EPOCH + timedelta(days=offset)
                if code in contracts and args.start <= day <= args.end:
                    inputs[ArchiveKey(day, contracts[code], code)][QUIK].append((path, digest))
        progress.show(len(databases), force=True)
    return inputs


def read_quik(path: Path, key: ArchiveKey, expected: str) -> list[Tick]:
    """Читает только сутки key из SQLite path и подтверждает контрольную сумму expected."""
    lower = (key.day - EPOCH).days * DAY_US - MSK_OFFSET_US
    digest = blake2b(digest_size=16)
    ticks = []
    with closing(open_quik(path)) as db:
        for row in db.execute(f"SELECT {QUIK_COLUMNS} FROM trades "
                              "WHERE contract_code=? AND exchange_ts_us>=? AND exchange_ts_us<? "
                              "ORDER BY exchange_ts_us, trade_num", (key.secid, lower, lower + DAY_US)):
            ts, number, price, qty, flags = row
            digest.update(QUIK_RECORD.pack(*row))
            if not float(price).is_integer() or qty <= 0:
                raise ValueError(f"{path.name}: некорректная цена или объём в сделке {number}.")
            ticks.append(Tick(ts + MSK_OFFSET_US, int(price), qty, {1: -1, 2: 1}.get(flags & 3, 0),
                              QUIK, QUIK, 1, number if number > 0 else None))
    if digest.hexdigest() != expected:
        raise ValueError(f"{path.name}: данные за {key.day} изменились во время сверки.")
    if any(tick.number is None for tick in ticks):
        raise ValueError(f"{path.name}: найдена сделка QUIK без биржевого номера.")
    return ticks


def read_archive(path: Path, key: ArchiveKey, source: int, expected: list[int]) -> list[Tick]:
    """Читает биржевые сделки key из Parquet path и проверяет версию expected.

    Для QScalp использует секунду, если все биржевые метки файла кратны секунде.
    Метки служебных кадров не участвуют в определении точности.
    """
    base_columns = ["ts_msk", "price", "quantity", "direction", "trade_source"]
    extra = ["trade_num", "open_interest", "exchange_time"] if source == QSCALP else []
    with closing(pq.ParquetFile(path)) as parquet:
        fields = parquet.metadata.metadata or {}
        if (parquet_origin(fields) != SOURCE_NAMES[source].encode()
                or fields.get(b"asset") != key.asset.encode() or fields.get(b"secid") != key.secid.encode()
                or fields.get(b"archive_date") != key.day.isoformat().encode()
                or fields.get(b"timezone") != b"Europe/Moscow"):
            raise ValueError(f"{path.name}: метаданные не соответствуют ожидаемой дате, контракту или источнику.")
        table = parquet.read(columns=base_columns + extra)
    if file_stamp(path) != expected:
        raise ValueError(f"{path.name}: файл обновился во время чтения.")
    lower = (key.day - EPOCH).days * DAY_US
    stamp = table["ts_msk"].cast(pa.timestamp("us")).cast(pa.int64()).to_pylist()
    columns = [table[column].to_pylist() for column in base_columns[1:] + extra]
    qscalp_precision = MILLISECOND_US
    if source == QSCALP and all(ts % SECOND_US == 0 for ts, origin, exchange in
                               zip(stamp, columns[3], columns[-1], strict=True)
                               if ts is not None and origin == "EXCHANGE" and exchange):
        qscalp_precision = SECOND_US
    ticks = []
    for ts, price, qty, side, origin, *details in zip(stamp, *columns, strict=True):
        if ts is None or not lower <= ts < lower + DAY_US:
            raise ValueError(f"{path.name}: метка сделки вне даты файла по Москве.")
        if origin != "EXCHANGE":
            continue
        if side not in (-1, 0, 1) or qty <= 0:
            raise ValueError(f"{path.name}: некорректное направление или объём сделки.")
        if source == QSCALP:
            number, interest, exchange_time = details
            ticks.append(Tick(ts, price, qty, side, source, source, qscalp_precision if exchange_time else None,
                              number, interest))
        else:
            ticks.append(Tick(ts, price, qty, side, source, source, 1))
    return ticks


def reconcile_partition(output: Path, key: ArchiveKey, sources: dict, cache: sqlite3.Connection,
                        *, refresh: bool) -> str:
    """Собирает раздел key заново при изменении sources, версии или при refresh.

    Публикует дневной Parquet в output атомарно, обновляет реестр cache и
    возвращает состояние раздела. При ошибке чтения прежний файл сохраняется.
    """
    identifiers = json.dumps({source: [(str(path), version) for path, version in files]
                              for source, files in sources.items()}, sort_keys=True)
    identity = f"{VERSION}:{identifiers}"
    params = key.day.isoformat(), key.asset, key.secid
    path = key.path_in(output)
    previous = cache.execute("SELECT inputs, output_file FROM partitions WHERE archive_date=? AND asset=? AND secid=?",
                             params).fetchone()
    stamp = file_stamp(path)
    if not refresh and previous == (identity, json.dumps(stamp)):
        return "unchanged"
    if stamp is not None and (not (previous and previous[1] == json.dumps(stamp))):
        if (pq.read_metadata(path).metadata or {}).get(b"archive_source") != b"Merged":
            raise ValueError(f"{path}: существующий файл принадлежит другому архиву.")

    inputs = {}
    for source in (BANK, QSCALP, QUIK):
        ticks = []
        for filename, version in sources.get(source, []):
            rows = read_quik(filename, key, version) if source == QUIK else read_archive(filename, key, source, version)
            ticks.extend(rows)
        inputs[source] = ticks
    combined, stats = merge_ticks(inputs[BANK], inputs[QSCALP], inputs[QUIK])
    comparison = minute_differences(inputs)
    counts = {SOURCE_NAMES[source]: len(rows) for source, rows in inputs.items()}
    published = Counter(SOURCE_NAMES[tick.source] for tick in combined)
    if combined:
        rows = [(tick.ts, tick.price, tick.qty, tick.side, index, tick.number, tick.interest,
                 SOURCE_NAMES[tick.source], tick.mask, tick.precision)
                for index, tick in enumerate(combined, start=1)]
        save_parquet(output, key, rows, archive_source="Merged", metadata={"merge_version": str(VERSION)},
                     extra_fields=(("trade_num", pa.int64()), ("open_interest", pa.int64()), ("source", pa.string()),
                                   ("source_mask", pa.uint8()), ("time_precision_us", pa.int32())),
                     include_trade_source=False)
    elif stamp is not None:
        raise ValueError(f"{key.day} {key.secid}: входные файлы пусты, предыдущий Parquet сохранён.")

    with cache:
        cache.execute("INSERT OR REPLACE INTO partitions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                      (*params, identity, json.dumps(file_stamp(path)), len(combined), json.dumps(counts),
                       json.dumps(published), json.dumps(stats)))
        cache.execute("DELETE FROM minute_differences WHERE archive_date=? AND asset=? AND secid=?", params)
        cache.executemany("INSERT INTO minute_differences VALUES (?, ?, ?, ?, ?)",
                          ((*params, minute % 1440, json.dumps(counts)) for minute, counts in comparison.items()))
    return "saved" if combined else "empty"


def synchronize(args: argparse.Namespace) -> int:
    """Сверяет разделы по args, выводит прогресс и даты сделок в реестре, возвращает код завершения."""
    print("Подготовка сверки тиков.", flush=True)
    args.output.mkdir(parents=True, exist_ok=True)
    lock_path = args.output / ".merge.lock"
    totals = Counter()
    with lock_path.open("a+b") as lock, closing(sqlite3.connect(args.output / "reconciliation.sqlite")) as cache:
        lock.seek(0)
        lock_csv(lock)
        cache.executescript("""
            CREATE TABLE IF NOT EXISTS quik_inventory (
                path TEXT PRIMARY KEY, version TEXT NOT NULL, inventory TEXT NOT NULL, before_date TEXT);
            CREATE TABLE IF NOT EXISTS partitions (
                archive_date TEXT, asset TEXT, secid TEXT, inputs TEXT NOT NULL, output_file TEXT NOT NULL,
                rows INTEGER NOT NULL, input_rows TEXT NOT NULL, output_sources TEXT NOT NULL, stats TEXT NOT NULL,
                PRIMARY KEY (archive_date, asset, secid));
            CREATE TABLE IF NOT EXISTS minute_differences (
                archive_date TEXT, asset TEXT, secid TEXT, minute_msk INTEGER, source_counts TEXT NOT NULL,
                PRIMARY KEY (archive_date, asset, secid, minute_msk));
        """)
        inputs = collect_inputs(args, cache)
        with closing(Progress("Сверка", len(inputs))) as progress:
            for index, key in enumerate(sorted(inputs, reverse=True)):
                progress.show(index, f"{key.day} {key.secid}")
                try:
                    totals[reconcile_partition(args.output, key, inputs[key], cache, refresh=args.refresh)] += 1
                except (OSError, ValueError, sqlite3.Error) as error:
                    totals["errors"] += 1
                    progress.close()
                    print(f"{key.day} {key.secid}: {error}", file=sys.stderr, flush=True)
            progress.show(len(inputs), force=True)
        date_ranges = {asset: (first_day, last_day) for asset, first_day, last_day in cache.execute("""
            SELECT asset, MIN(archive_date), MAX(archive_date)
            FROM partitions
            WHERE rows > 0
            GROUP BY asset
        """)}

    print(f"Сохранено {totals['saved']}, без изменений {totals['unchanged']}, "
          f"пустых {totals['empty']}, ошибок {totals['errors']}.", flush=True)
    print("Первая и последняя даты в БД (МСК)", flush=True)
    for asset in ASSETS:
        date_range = " — ".join(date_ranges[asset]) if asset in date_ranges else "нет данных"
        print(f"{asset}  {date_range}", flush=True)
    return int(bool(totals["errors"]))


def main(argv: list[str] | None = None, *, today: date | None = None) -> int:
    """Разбирает параметры argv, ограничивает даты по today и запускает сверку."""
    today = today if today is not None else datetime.now(MOSCOW).date()
    parser = argparse.ArgumentParser(description="Собрать сверенную историю тиков RTS и MIX по вчерашний день МСК.")
    parser.add_argument("--from", dest="start", type=date.fromisoformat, default=START_DATE, help="первая дата МСК")
    parser.add_argument("--to", dest="end", type=date.fromisoformat, default=today - timedelta(days=1),
                        help="последняя дата МСК, по умолчанию вчера")
    parser.add_argument("--instruments", nargs="+", choices=ASSETS, default=ASSETS, help="активы RTS и/или MIX")
    parser.add_argument("--tbank", type=Path, default=DATA_ROOT / "tick_data_T-Bank", help="каталог архива Т-Банка")
    parser.add_argument("--qscalp", type=Path, default=DATA_ROOT / "tick_data_QScalp", help="каталог архива QScalp")
    parser.add_argument("--quik", type=Path, default=DATA_ROOT / "tick_data", help="каталог недельной SQLite QUIK")
    parser.add_argument("--output", type=Path, default=DATA_ROOT / "tick_data_merged", help="каталог результата")
    parser.add_argument("--expirations", type=Path, default=EXPIRATIONS_PATH, help="справочник биржевых кодов для QUIK")
    parser.add_argument("--refresh", action="store_true", help="заново собрать разделы выбранного периода")
    args = parser.parse_args(argv)
    args.today = today
    if not args.start <= args.end < today:
        parser.error("укажите даты в порядке возрастания по вчерашний день МСК включительно")

    try:
        args.output = args.output.resolve()
        for source in (args.tbank, args.qscalp, args.quik):
            if not source.is_dir():
                raise ValueError(f"Каталог источника отсутствует: {source}")
            path = source.resolve()
            if args.output.is_relative_to(path) or path.is_relative_to(args.output):
                raise ValueError(f"Каталог результата должен быть отдельно от источника: {source}")
        return synchronize(args)
    except (OSError, ValueError, sqlite3.Error, csv.Error) as error:
        print(f"Ошибка сверки: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
