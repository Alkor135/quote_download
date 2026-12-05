r"""Сопоставляет тики по биржевому номеру и точности времени источника.

Подключается скриптом merge_ticks.py. Пример запуска объединителя из корня проекта

    .\.venv\Scripts\python.exe .\tick_data_merged\merge_ticks.py
"""

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from heapq import heappop, heappush
from itertools import accumulate


BANK, QSCALP, QUIK = 1, 2, 4
SOURCE_NAMES = {BANK: "T-Bank", QSCALP: "QScalp", QUIK: "QUIK"}
MILLISECOND_US = 1_000
SECOND_US = 1_000_000
MINUTE_US = 60 * SECOND_US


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
        """Возвращает включительные границы сопоставления по биржевому времени."""
        if self.precision in (MILLISECOND_US, SECOND_US):
            return self.ts, self.ts + self.precision - 1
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


@dataclass(slots=True)
class TimePoints:
    """Хранит упорядоченные метки одной сигнатуры и границы диапазонов их совпадений."""

    indices: list[int] = field(default_factory=list)
    times: list[int] = field(default_factory=list)
    changes: list[int] = field(default_factory=lambda: [0])
    intervals: int = 0


@dataclass(slots=True)
class TimeMatches:
    """Хранит подтверждённые пары, строки без кандидатов и счётчики спорных точных меток."""

    pairs: dict[int, Tick]
    unmatched_points: list[Tick]
    unmatched_intervals: list[Tick]
    ambiguous_points: int
    excess_points: int


def interval_excess(ranges: list[tuple[int, int, int]]) -> list[int]:
    """Возвращает индексы окон QScalp, оставшихся после максимального сопоставления.

    Каждый входной кортеж задаёт полуоткрытый диапазон индексов подходящих
    сделок QUIK внутри одной сигнатуры и индекс строки QScalp.
    """
    pending = sorted(ranges, reverse=True)
    active = []
    excess = []
    for point in range(pending[-1][0], max(right for _, right, _ in ranges)):
        while pending and pending[-1][0] <= point:
            _, right, index = pending.pop()
            heappush(active, (right, index))
        while active and active[0][0] <= point:
            excess.append(heappop(active)[1])
        if active:
            heappop(active)
    excess.extend(index for _, index in active)
    return excess


def match_by_time(points: list[Tick], intervals: list[Tick], *, bank_clock: bool = False,
                  keep_interval_excess: bool = False) -> TimeMatches:
    """Сверяет точные метки points с окнами intervals и возвращает пары по индексам intervals.

    При bank_clock учитывает округление Т-Банка вверх на 1 мкс как возможное
    совпадение. Строки со служебным временем конкурируют за точные метки
    с совместимой сигнатурой на протяжении всего раздела. Они и сделки
    с неизвестным направлением не подтверждают пару. При keep_interval_excess
    в несопоставленные окна QScalp включается доказуемый избыток относительно
    QUIK. Избыток точек оценивается снизу по числу доступных окон.
    """
    groups = defaultdict(TimePoints)
    for index, tick in sorted(enumerate(points), key=lambda item: item[1].ts):
        group = groups[tick.signature()]
        group.indices.append(index)
        group.times.append(tick.ts)
        group.changes.append(0)
    has_unknown_side = any(side == 0 for _, _, side in groups)
    claims = {}
    unmatched_intervals = []
    excess_ranges = defaultdict(list)
    for index, tick in enumerate(intervals):
        sides = (tick.side,)
        if tick.side == 0:
            sides = (0, -1, 1)
        elif has_unknown_side:
            sides = (tick.side, 0)
        candidates = 0
        exact_index = None
        compatible_groups = 0
        if tick.precision is not None:
            first, last = tick.limits()
            possible_last = last + int(bank_clock and tick.precision > 1)
        for side in sides:
            signature = (tick.price, tick.qty, side)
            group = groups.get(signature)
            if group is None:
                continue
            if tick.precision is None:
                left, right = 0, len(group.times)
            else:
                left = bisect_left(group.times, first)
                right = bisect_right(group.times, possible_last, lo=left)
            if left == right:
                continue
            group.changes[left] += 1
            group.changes[right] -= 1
            group.intervals += 1
            candidates += right - left
            if keep_interval_excess:
                compatible_groups += 1
                excess_group, excess_range = signature, (left, right, index)
            if tick.precision is not None and side == tick.side and side != 0 and group.times[left] <= last:
                exact_index = group.indices[left]
        if candidates == 0:
            unmatched_intervals.append(tick)
        elif candidates == 1 and exact_index is not None:
            claims[index] = exact_index
        if keep_interval_excess and compatible_groups == 1 and tick.precision is not None:
            excess_ranges[excess_group].append(excess_range)

    degrees = [0] * len(points)
    excess = 0
    for group in groups.values():
        covered = 0
        for index, degree in zip(group.indices, accumulate(group.changes)):
            degrees[index] = degree
            covered += degree > 0
        excess += max(0, covered - group.intervals)
    pairs = {index: points[point] for index, point in claims.items() if degrees[point] == 1}
    for ranges in excess_ranges.values():
        unmatched_intervals.extend(intervals[index] for index in interval_excess(ranges))
    unmatched_points = [tick for tick, degree in zip(points, degrees, strict=True) if degree == 0]
    return TimeMatches(pairs, unmatched_points, unmatched_intervals, len(points) - len(unmatched_points) - len(pairs),
                       excess)


def merge_ticks(bank: list[Tick], qscalp: list[Tick], quik: list[Tick]) -> tuple[list[Tick], Counter]:
    """Возвращает сверенные сделки и счётчики, сохраняя известные биржевые номера.

    Т-Банк дополняет дни без других источников и пустые минуты с надёжными
    биржевыми метками в остальных минутах. Спорные строки учитываются в счётчиках.
    """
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
    if unmatched_quik and qscalp_without_id:
        matched = match_by_time(unmatched_quik, qscalp_without_id, keep_interval_excess=True)
        updates = {tick.number: enrich(tick, qscalp_without_id[index]) for index, tick in matched.pairs.items()}
        reference.extend(updates.get(tick.number, tick) for tick in unmatched_quik)
        reference.extend(matched.unmatched_intervals)
        stats["matched_time"] += len(updates)
        stats["ambiguous_qscalp"] = len(qscalp_without_id) - len(updates) - len(matched.unmatched_intervals)
        stats["ambiguous"] += stats["ambiguous_qscalp"]
    else:
        reference.extend(unmatched_quik)
        reference.extend(qscalp_without_id)
    reference.extend(qscalp_ids.values())

    if not reference:
        stats["added_T-Bank"] = len(bank)
        return sorted(bank, key=lambda tick: tick.ts), stats
    if bank:
        matched = match_by_time(bank, reference, bank_clock=True)
        for index, tick in matched.pairs.items():
            reference[index] = enrich(reference[index], tick)
        stats["matched_time"] += len(matched.pairs)
        stats["ambiguous_bank"] = matched.ambiguous_points
        stats["ambiguous_bank_excess"] = matched.excess_points
        stats["ambiguous"] += matched.ambiguous_points
        added = []
        unknown_clock = any(tick.precision is None for tick in qscalp_without_id)
        if not unknown_clock and all(tick.precision is not None for tick in reference):
            occupied = {tick.ts // MINUTE_US for tick in reference}
            added = [tick for tick in matched.unmatched_points if tick.ts // MINUTE_US not in occupied]
        stats["added_T-Bank"] = len(added)
        stats["unverified_bank"] = len(matched.unmatched_points) - len(added)
        reference.extend(added)
    return sorted(reference, key=lambda tick: tick.ts), stats


def minute_differences(inputs: dict[int, list[Tick]]) -> dict[int, dict[str, list[int]]]:
    """Считает расхождения доступных источников по минутам МСК, включая объём без направления."""
    providers = {SOURCE_NAMES[source]: defaultdict(lambda: [0, 0, 0, 0])
                 for source, ticks in inputs.items() if ticks}
    if len(providers) < 2:
        return {}
    minutes = set()
    for source, ticks in inputs.items():
        for tick in ticks:
            minute = tick.ts // MINUTE_US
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
