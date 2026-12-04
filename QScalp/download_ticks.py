r"""Докачивает тиковые сделки RTS и MIX из открытого архива QScalp.

Проверяет дневные каталоги, находит файлы Deals по старым и новым кодам
контрактов и читает бинарный QSH v4. Сохраняет сделки с временем МСК в
дневные Parquet. Список дат и контрактов, реестр покрытия и правила повторных
запусков общие с загрузчиком Т-Банка. Данные источников хранятся отдельно.
В конце загрузки скрипт выводит последние даты готовых архивов RTS и MIX из всего реестра.

Примеры запуска из корня проекта

    python .\QScalp\download_ticks.py
    python .\QScalp\download_ticks.py --from 2023-03-15 --to 2023-03-16
    python .\QScalp\download_ticks.py --from 2023-03-15 --to 2023-03-15 --retry-missing
    python .\QScalp\download_ticks.py --from 2023-03-15 --to 2023-03-15 --refresh
    python .\QScalp\download_ticks.py --from 2023-01-01 --refresh
"""

from __future__ import annotations

import gzip
import io
import struct
import sys
from collections.abc import Callable
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moex_futures_expirations import Contract
from tick_archive import (
    MOSCOW, ArchiveKey, ArchiveTransport, FetchArchive, MarketCalendar, WriteArchive, run_download, save_parquet,
)


ARCHIVE_URL = "https://erinrv.qscalp.ru"
OUTPUT_PATH = Path(r"C:\data_quote\tick_data_QScalp")
SIGNATURE = b"QScalp History Data\x04"
GROWING_MARKER = 268_435_455
QSH_EPOCH = datetime(1, 1, 1)
FRAME_EPOCH_MSK = QSH_EPOCH + MOSCOW.utcoffset(None)
DIRECTIONS = {0: 0, 1: 1, 2: -1}
DEAL_EXTENSIONS = (".Deals.qsh", ".Deals.qsh.gz")
DEAL_SUFFIXES = tuple(extension.casefold() for extension in DEAL_EXTENSIONS)


def read_byte(stream: io.BytesIO) -> int:
    """Возвращает следующий байт stream и сообщает об обрыве потока."""
    value = stream.read(1)
    if not value:
        raise EOFError("Файл QSH обрывается внутри записи.")
    return value[0]


def read_leb(stream: io.BytesIO, *, signed: bool = False) -> int:
    """Читает из stream целое LEB128 со знаком, если signed=True."""
    value = 0
    for shift in range(0, 70, 7):
        byte = read_byte(stream)
        value |= (byte & 127) << shift
        if byte < 128:
            return value - (1 << (shift + 7)) if signed and byte & 64 else value
    raise ValueError("Слишком длинное число LEB128 в QSH.")


def read_growing(stream: io.BytesIO) -> int:
    """Читает дельту Growing из stream, в том числе отрицательную."""
    delta = read_leb(stream)
    if delta > GROWING_MARKER:
        raise ValueError("Некорректное значение Growing в QSH.")
    return read_leb(stream, signed=True) if delta == GROWING_MARKER else delta


def read_string(stream: io.BytesIO) -> str:
    """Читает UTF-8 строку из stream по длине перед её содержимым."""
    size = read_leb(stream)
    data = stream.read(size)
    if len(data) != size:
        raise EOFError("В QSH обрывается строка заголовка.")
    return data.decode("utf-8")


def decode_deals(payload: bytes, tickers: tuple[str, ...]) -> tuple[str, list[tuple]]:
    """Проверяет код контракта по tickers и возвращает полный код QSH и список сделок."""
    data = gzip.decompress(payload) if payload.startswith(b"\x1f\x8b") else payload
    stream = io.BytesIO(data)
    if stream.read(len(SIGNATURE)) != SIGNATURE:
        raise ValueError("Ожидался файл QSH версии 4.")
    read_string(stream)  # Приложение, записавшее архив.
    read_string(stream)  # Комментарий архива.
    start = stream.read(8)
    if len(start) != 8:
        raise EOFError("В QSH обрывается заголовок времени.")
    frame_ms = struct.unpack("<q", start)[0] // 10_000
    if stream.read(2) != b"\x01\x20":
        raise ValueError("Ожидался QSH с одним потоком сделок Deals.")
    instrument = read_string(stream)
    parts = instrument.split(":")
    if len(parts) != 5 or parts[1].casefold() not in {ticker.casefold() for ticker in tickers}:
        raise ValueError(f"Неожиданный код инструмента в QSH: {instrument}.")
    try:
        step = Decimal(parts[4].replace(",", "."))
        if not step.is_finite() or step <= 0 or step != step.to_integral_value():
            raise ValueError(f"Ожидался целый положительный шаг цены: {instrument}.")
    except InvalidOperation as error:
        raise ValueError(f"Некорректный шаг цены: {instrument}.") from error
    point_step = int(step)

    trade_ms = trade_num = price_ticks = quantity = interest = 0
    has_interest = False
    trades = []
    while stream.tell() < len(data):
        frame_ms += read_growing(stream)
        flags = read_byte(stream)
        direction = DIRECTIONS.get(flags & 3)
        if direction is None:
            raise ValueError("В QSH обнаружен зарезервированный код направления сделки.")
        if flags & 4:
            trade_ms += read_growing(stream)
        if flags & 8:
            trade_num += read_growing(stream)
        if flags & 16:
            read_leb(stream, signed=True)  # Номер заявки в выходной схеме не используется.
        if flags & 32:
            price_ticks += read_leb(stream, signed=True)
        if flags & 64:
            quantity = read_leb(stream, signed=True)
        if flags & 128:
            interest += read_leb(stream, signed=True)
            has_interest = True
        if price_ticks <= 0 or quantity <= 0:
            raise ValueError(f"Запись {len(trades) + 1}: ожидались положительная цена и объём сделки.")
        # В ERINRV биржевая метка уже в МСК, а служебное время кадра хранится в UTC.
        timestamp = (QSH_EPOCH + timedelta(milliseconds=trade_ms) if trade_ms
                     else FRAME_EPOCH_MSK + timedelta(milliseconds=frame_ms))
        trades.append((timestamp, price_ticks * point_step, quantity, direction, "EXCHANGE", len(trades) + 1,
                       trade_num or None, interest if has_interest else None, bool(trade_ms)))
    return instrument, trades


class DealLinks(HTMLParser):
    """Извлекает имена файлов сделок и распознаёт индекс дневного каталога."""

    def __init__(self) -> None:
        """Подготавливает словарь имён и признак ссылки на родительскую папку."""
        super().__init__()
        self.files: dict[str, str] = {}
        self.has_parent = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Сохраняет имя Deals из href ссылки tag с атрибутами attrs."""
        href = dict(attrs).get("href") if tag == "a" else None
        if not href:
            return
        path = urlsplit(href).path
        if path in ("/", "..", "../"):
            self.has_parent = True
        name = unquote(path.rsplit("/", 1)[-1])
        if name.casefold().endswith(DEAL_SUFFIXES):
            self.files[name.casefold()] = name


class QScalpSource:
    """Получает дневные файлы QScalp и сохраняет сделки в совместимом Parquet."""

    def __init__(self, contracts: list[Contract], request: Callable[[str], bytes | None] | None = None) -> None:
        """Запоминает имена contracts и функцию request для чтения URL архива."""
        self.tickers = {(contract.asset, contract.secid): (contract.secid, f"{contract.name}_FT", contract.name)
                        for contract in contracts}
        self.request = request if request is not None else ArchiveTransport("QScalp").fetch
        self.index_url = ""
        self.files: dict[str, str] = {}

    def fetch(self, key: ArchiveKey) -> bytes | None:
        """Скачивает файл сделок key по имени из дневного каталога либо возвращает None."""
        directory = f"{ARCHIVE_URL}/{key.day}/"
        if directory != self.index_url:
            listing = self.request(directory)
            index = DealLinks()
            if listing is not None:
                index.feed(listing.decode("utf-8-sig", errors="replace"))
                index.close()
                if not index.has_parent and not index.files:
                    raise ValueError(f"{key.day}: ответ QScalp не похож на дневной каталог архива.")
            self.files = index.files
            self.index_url = directory

        for ticker in self.tickers[key.asset, key.secid]:
            for extension in DEAL_EXTENSIONS:
                filename = self.files.get(f"{ticker}.{key.day}{extension}".casefold())
                if filename is not None:
                    payload = self.request(directory + quote(filename, safe=""))
                    if payload is not None:
                        return payload
        return None

    def save(self, output: Path, key: ArchiveKey, payload: bytes) -> int:
        """Записывает файл сделок key из payload в output и возвращает число строк."""
        import pyarrow as pa

        instrument, trades = decode_deals(payload, self.tickers[key.asset, key.secid])
        return save_parquet(output, key, trades, archive_source="QScalp", metadata={"qsh_instrument": instrument},
                            extra_fields=(("trade_num", pa.int64()), ("open_interest", pa.int64()),
                                          ("exchange_time", pa.bool_())))


def make_source(contracts: list[Contract], _calendar: MarketCalendar) -> tuple[FetchArchive, WriteArchive]:
    """Возвращает функции чтения и записи QScalp по contracts, ИСС использует общий загрузчик."""
    source = QScalpSource(contracts)
    return source.fetch, source.save


def main(argv: list[str] | None = None) -> int:
    """Разбирает параметры argv, запускает архив QScalp и возвращает код завершения."""
    return run_download(argv, archive_source="QScalp", output_path=OUTPUT_PATH, make_source=make_source)


if __name__ == "__main__":
    raise SystemExit(main())
