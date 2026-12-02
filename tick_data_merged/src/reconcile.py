r"""Сопоставляет тики по биржевому номеру и точности времени источника.

Подключается скриптом merge_ticks.py. Пример запуска объединителя из корня проекта

    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py
"""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from heapq import heappop, heappush
from itertools import accumulate


BANK, QSCALP, QUIK = 1, 2, 4
SOURCE_NAMES = {BANK: "T-Bank", QSCALP: "QScalp", QUIK: "QUIK"}


@dataclass(frozen=True, slots=True)
class Tick:
    """Сделка с временем МСК в микросекундах, источниками и доступными биржевыми полями."""

    ts: int
    price: int
    qty: int
    side: int
    source: int
    mask: int
    precision: int | None
    number: int | None = None
    interest: int | None = None

    def signature(self) -> tuple[int, int, int]:
        """Возвращает точные признаки сделки для сопоставления по времени."""
        return self.price, self.qty, self.side

    def limits(self) -> tuple[int, int]:
        """Возвращает допустимый интервал времени второго источника относительно сделки."""
        if self.precision == 1000:
            return self.ts, self.ts + 999
        return self.ts - 1, self.ts + 1


def enrich(base: Tick, other: Tick) -> Tick:
    """Добавляет к подтверждённой сделке base происхождение и биржевые поля other."""
    return replace(base, mask=base.mask | other.mask,
                   number=base.number if base.number is not None else other.number,
                   interest=base.interest if base.interest is not None else other.interest)


def unique_by_number(ticks: list[Tick], stats: Counter) -> dict[int, Tick]:
    """Выбирает одну строку на известный номер и учитывает числовые конфликты в stats."""
    by_id = {}
    for tick in ticks:
        if tick.number is None:
            continue
        existing = by_id.setdefault(tick.number, tick)
        if existing.signature() != tick.signature():
            stats["conflicts"] += 1
    return by_id


def interval_excess(ranges: list[tuple[int, int, Tick]]) -> list[Tick]:
    """Возвращает избыток после максимально возможного сопоставления интервалов с позициями."""
    if not ranges:
        return []
    pending = sorted(enumerate(ranges), key=lambda item: item[1][0], reverse=True)
    active = []
    excess = []
    for index in range(pending[-1][1][0], max(end for _, end, _ in ranges)):
        while pending and pending[-1][1][0] <= index:
            sequence, (_, end, tick) = pending.pop()
            heappush(active, (end, sequence, tick))
        while active and active[0][0] <= index:
            excess.append(heappop(active)[2])
        if active:
            heappop(active)
    excess.extend(tick for _, _, tick in active)
    return excess


def merge_by_time(base: list[Tick], other: list[Tick], stats: Counter, *, bank_clock: bool = False) -> list[Tick]:
    """Сопоставляет other с base один к одному, учитывая округление времени при bank_clock."""
    if not base:
        return other.copy()
    if not other:
        return base.copy()
    base_groups = defaultdict(list)
    side_times = defaultdict(list)
    unknown_times = defaultdict(list)
    for index, tick in sorted(enumerate(base), key=lambda item: item[1].ts):
        if tick.precision is not None:
            base_groups[tick.signature()].append((tick.ts, index))
            side_times[tick.price, tick.qty].append(tick.ts)
            if tick.side == 0:
                unknown_times[tick.price, tick.qty].append(tick.ts)

    other_groups = defaultdict(list)
    result = base.copy()
    for tick in other:
        if tick.precision is None:
            stats["ambiguous"] += 1
            continue
        other_groups[tick.signature()].append(tick)

    for signature, ticks in other_groups.items():
        positions = base_groups[signature]
        values = [value for value, _ in positions]
        sides = (unknown_times if signature[2] else side_times)[signature[:2]]
        changes = [0] * (len(values) + 1)
        candidates = []
        for tick in ticks:
            first, last = tick.limits()
            left, exact_right = bisect_left(values, first), bisect_right(values, last)
            # Метка Т-Банка иногда округлена вверх на 1 мкс. Граница даёт только возможное совпадение.
            possible_last = last + int(bank_clock and tick.precision == 1000)
            right = bisect_right(values, possible_last) if last != possible_last else exact_right
            if left < right:
                candidates.append((left, right, exact_right, tick))
                changes[left] += 1
                changes[right] -= 1
            elif bisect_left(sides, first) < bisect_right(sides, possible_last):
                stats["conflicts"] += 1
            else:
                result.append(tick)
                stats[f"added_{SOURCE_NAMES[tick.source]}"] += 1

        degrees = list(accumulate(changes))
        ambiguous = []
        for left, right, exact_right, tick in candidates:
            if right == exact_right == left + 1 and degrees[left] == 1:
                index = positions[left][1]
                result[index] = enrich(result[index], tick)
                stats["matched_time"] += 1
            else:
                ambiguous.append((left, right, tick))
        stats["ambiguous"] += len(ambiguous)
        for tick in interval_excess(ambiguous):
            # Известно число сделок, но нельзя восстановить соответствие биржевых номеров.
            result.append(replace(tick, number=None, interest=None))
            stats[f"added_{SOURCE_NAMES[tick.source]}"] += 1
    return result


def merge_ticks(bank: list[Tick], qscalp: list[Tick], quik: list[Tick]) -> tuple[list[Tick], Counter]:
    """Возвращает сверенные сделки из трёх списков и счётчики принятых решений."""
    stats = Counter()
    quik_ids = unique_by_number(quik, stats)
    qscalp_ids = unique_by_number(qscalp, stats)
    unmatched_quik = []
    reference = []
    for number, tick in quik_ids.items():
        peer = qscalp_ids.pop(number, None)
        if peer is None:
            unmatched_quik.append(tick)
        elif tick.signature() != peer.signature():
            stats["conflicts"] += 1
            reference.append(tick)
        else:
            stats["matched_id"] += 1
            reference.append(enrich(tick, peer))

    # Строка QScalp без номера может совпасть только с ещё несопоставленной строкой QUIK.
    qscalp_without_id = [tick for tick in qscalp if tick.number is None]
    secondary = Counter()
    reference.extend(merge_by_time(unmatched_quik, qscalp_without_id, secondary))
    for metric in ("matched_time", "ambiguous", "conflicts"):
        stats[metric] += secondary[metric]
    reference.extend(qscalp_ids.values())
    result = merge_by_time(bank, reference, stats, bank_clock=True)
    return sorted(result, key=lambda tick: tick.ts), stats


def minute_differences(inputs: dict[int, list[Tick]]) -> dict[int, dict[str, list[int]]]:
    """Считает расхождения доступных источников по минутам МСК, включая объём без направления."""
    providers = {SOURCE_NAMES[source]: defaultdict(lambda: [0, 0, 0, 0])
                 for source, ticks in inputs.items() if ticks}
    if len(providers) < 2:
        return {}
    minutes = set()
    for source, ticks in inputs.items():
        for tick in ticks:
            minute = tick.ts // 60_000_000
            counts = providers[SOURCE_NAMES[source]][minute]
            counts[0] += 1
            counts[{1: 1, -1: 2, 0: 3}[tick.side]] += tick.qty
            minutes.add(minute)
    result = {}
    for minute in sorted(minutes):
        comparison = {name: values.get(minute, [0, 0, 0, 0]) for name, values in providers.items()}
        if len({tuple(values) for values in comparison.values()}) > 1:
            result[minute] = comparison
    return result
