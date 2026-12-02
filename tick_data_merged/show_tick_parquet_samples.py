r"""Показывает в консоли первые и последние пять строк тиковых Parquet.

Без аргументов показывает края всей доступной истории RTS и MIX отдельно.
С указанным файлом показывает строки в порядке их записи. Из архива
читаются только файлы и группы строк, необходимые для выборки.

Примеры запуска из корня проекта

    .\.venv\Scripts\python.exe .\tick_data_merged\show_tick_parquet_samples.py
    .\.venv\Scripts\python.exe .\tick_data_merged\show_tick_parquet_samples.py "C:\data_quote\tick_data_merged\MIX\2026\12\2026-12-01_MXZ6.parquet"
"""

import argparse
import sys
from contextlib import closing
from datetime import datetime
from itertools import groupby
from pathlib import Path

import pyarrow.parquet as pq


DEFAULT_ROOT = Path(r"C:\data_quote\tick_data_merged")
SAMPLE_SIZE = 5


def read_edge(parquet: pq.ParquetFile, limit: int, *, tail: bool) -> list[dict]:
    """Возвращает до limit строк parquet в порядке чтения от выбранного края."""
    rows = []
    if tail:
        for index in reversed(range(parquet.num_row_groups)):
            size = parquet.metadata.row_group(index).num_rows
            if size > 0:
                group = parquet.read_row_group(index)
                offset = max(0, size - (limit - len(rows)))
                rows.extend(reversed(group.slice(offset).to_pylist()))
            if len(rows) == limit:
                break
    else:
        for batch in parquet.iter_batches(batch_size=limit):
            rows.extend(batch.slice(0, limit - len(rows)).to_pylist())
            if len(rows) == limit:
                break
    return rows


def history_edge(paths: list[Path], *, tail: bool) -> list[dict]:
    """Собирает до пяти строк архива paths от начала или конца, возвращая их по времени МСК."""
    rows = []
    ordered = sorted(paths, key=lambda path: path.name, reverse=tail)
    for _, daily_files in groupby(ordered, key=lambda path: path.name[:10]):
        remaining = SAMPLE_SIZE - len(rows)
        daily = []
        for path in daily_files:
            secid = path.stem.split("_", 1)[1]
            with closing(pq.ParquetFile(path)) as parquet:
                daily.extend({"secid": secid, **row} for row in read_edge(parquet, remaining, tail=tail))
        daily.sort(key=lambda row: (row["ts_msk"], row["secid"], row.get("source_row", 0)), reverse=tail)
        rows.extend(daily[:remaining])
        if len(rows) == SAMPLE_SIZE:
            break
    return rows[::-1] if tail else rows


def print_sample(title: str, rows: list[dict]) -> None:
    """Печатает заголовок title и значения rows со всеми доступными колонками."""
    print(title)
    if not rows:
        print("Строк нет.")
        return
    columns = list(dict.fromkeys(column for row in rows for column in row))
    values = [columns]
    for row in rows:
        cells = []
        for column in columns:
            value = row.get(column)
            if isinstance(value, datetime):
                cells.append(value.isoformat(sep=" "))
            else:
                cells.append("NULL" if value is None else str(value))
        values.append(cells)
    widths = [max(map(len, column)) for column in zip(*values, strict=True)]
    for line in values:
        print(" | ".join(value.ljust(width) for value, width in zip(line, widths, strict=True)).rstrip())


def main(argv: list[str] | None = None) -> int:
    """Разбирает argv, печатает выбранные строки и возвращает код завершения."""
    parser = argparse.ArgumentParser(description="Показать первые и последние пять строк тиковых Parquet.")
    parser.add_argument("file", nargs="?", type=Path, help="отдельный Parquet для просмотра")
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help="каталог архива RTS и MIX")
    args = parser.parse_args(argv)
    try:
        if args.file is not None:
            with closing(pq.ParquetFile(args.file)) as parquet:
                first = read_edge(parquet, SAMPLE_SIZE, tail=False)
                last = read_edge(parquet, SAMPLE_SIZE, tail=True)[::-1]
            print(args.file)
            print_sample("Первые строки", first)
            print_sample("Последние строки", last)
            return 0

        found = False
        for asset in ("RTS", "MIX"):
            paths = list((args.root / asset).glob("*/*/????-??-??_*.parquet"))
            if not paths:
                print(f"{asset} — файлы Parquet не найдены в {args.root / asset}.")
                continue
            print(f"\n{asset}")
            print_sample("Первые строки", history_edge(paths, tail=False))
            print_sample("Последние строки", history_edge(paths, tail=True))
            found = True
        return int(not found)
    except (OSError, ValueError, KeyError) as error:
        print(f"Не удалось прочитать Parquet: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
