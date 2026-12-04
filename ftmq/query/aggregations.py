"""
Aggregations: a projection over the matched entities, not a filter.

[`A`][ftmq.query.aggregations.A] builds one immutable
[`Agg`][ftmq.query.aggregations.Agg] spec per `func=<ref>` pair and is passed to
[`Query.aggregate`][ftmq.Query.aggregate].
[`Aggregator`][ftmq.query.aggregations.Aggregator] runs the specs in memory; the
SQL backend compiles the same specs.
"""

from __future__ import annotations

import re
import statistics
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable, Iterator, Mapping, TypeAlias, cast

from anystore.util import clean_dict
from banal import ensure_list
from followthemoney.types import registry

from ftmq.query.exceptions import QueryError
from ftmq.query.leaves import MATCHERS, ORDERED_COMPARATORS
from ftmq.query.refs import Ref, ref_from_wire
from ftmq.types import Entity

Value: TypeAlias = int | float | str
Values: TypeAlias = list[Value]

AggregatorResult: TypeAlias = dict[str, Any]

FUNCTIONS: frozenset[str] = frozenset({"min", "max", "sum", "avg", "count"})
# buckets per facet (Aleph's default)
DEFAULT_FACET_SIZE = 20
# a facet filter's bound: a plain decimal, spelled the same in python and js,
# its integer part inside sql's bigint
THRESHOLD = re.compile(r"-?[0-9]{1,18}(\.[0-9]+)?")


@dataclass(frozen=True)
class Agg:
    """An immutable aggregation spec: a function over a ref, optionally grouped.

    Built via [`A`][ftmq.query.aggregations.A].
    """

    func: str
    ref: Ref
    groups: tuple[Ref, ...] = ()

    @property
    def key(self) -> str:
        """The wire spelling of the aggregated field."""
        return self.ref.wire


def make_agg(func: str, ref: Ref, groups: Iterable[Ref] = ()) -> Agg:
    """Validate and build an `Agg` spec; groups are sorted, so their order is moot."""
    if func not in FUNCTIONS:
        raise QueryError(
            f"Invalid aggregation function: `{func}` - one of "
            f"({', '.join(sorted(FUNCTIONS))})"
        )
    return Agg(
        func=func, ref=_ensure_ref(ref), groups=tuple(sorted(map(_ensure_ref, groups)))
    )


@dataclass(frozen=True)
class FacetOrder:
    """Ranks facet buckets by a grouped metric instead of by entity count.

    Wire spelling: `<func>:<field>[:asc]`.
    """

    func: str
    ref: Ref
    ascending: bool = False

    @property
    def wire(self) -> str:
        """E.g. `sum:properties.amountEur` or `count:id:asc`."""
        wire = f"{self.func}:{self.ref.wire}"
        return f"{wire}:asc" if self.ascending else wire

    @classmethod
    def from_wire(cls, value: str) -> FacetOrder:
        """Parse the wire spelling (`:desc` is accepted too).

        Args:
            value: E.g. `sum:properties.amountEur:asc`.

        Returns:
            The facet order.
        """
        func, _, rest = value.partition(":")
        field, _, direction = rest.partition(":")
        if direction not in ("", "asc", "desc"):
            raise QueryError(
                f"Invalid facet sort: `{value}` - expected `<func>:<field>[:asc]`"
            )
        return make_facet_order(func, ref_from_wire(field), direction == "asc")

    def orders(self, agg: Agg) -> bool:
        """Whether this ranks by `agg` (ignoring its grouping).

        Args:
            agg: An aggregation spec.

        Returns:
            `True` if `agg` has this function and field.
        """
        return agg.func == self.func and agg.ref == self.ref


def make_facet_order(func: str, ref: Ref, ascending: bool = False) -> FacetOrder:
    """Validate and build a `FacetOrder`.

    Args:
        func: The aggregation function.
        ref: The aggregated field.
        ascending: Rank the smallest values first.

    Returns:
        The facet order.
    """
    agg = make_agg(func, ref)
    return FacetOrder(func=agg.func, ref=agg.ref, ascending=ascending)


@dataclass(frozen=True)
class FacetFilter:
    """Keeps the facet buckets whose grouped metric passes a bound.

    Wire spelling: `<func>:<field>:<op>:<value>`.
    """

    func: str
    ref: Ref
    op: str
    value: str

    @property
    def wire(self) -> str:
        """E.g. `sum:properties.amountEur:gte:1000000`."""
        return f"{self.func}:{self.ref.wire}:{self.op}:{self.value}"

    @classmethod
    def from_wire(cls, value: str) -> FacetFilter:
        """Parse the wire spelling.

        Args:
            value: E.g. `sum:properties.amountEur:gte:1000000`.

        Returns:
            The facet filter.
        """
        parts = value.split(":")
        if len(parts) != 4:
            raise QueryError(
                f"Invalid facet filter: `{value}` - expected "
                "`<func>:<field>:<op>:<value>`"
            )
        func, field, op, bound = parts
        return make_facet_filter(func, ref_from_wire(field), op, bound)

    @property
    def number(self) -> int | float:
        """The bound as a number."""
        return float(self.value) if "." in self.value else int(self.value)

    def filters(self, agg: Agg) -> bool:
        """Whether this filters by `agg` (ignoring its grouping)."""
        return agg.func == self.func and agg.ref == self.ref

    def match(self, value: Value | None) -> bool:
        """Whether a bucket's metric passes the bound (a missing one never does)."""
        return value is not None and bool(MATCHERS[self.op](value, self.number))


def make_facet_filter(
    func: str, ref: Ref, op: str, value: int | float | str
) -> FacetFilter:
    """Validate and build a `FacetFilter`.

    Args:
        func: The aggregation function.
        ref: The aggregated field; a number unless `func` is `count`.
        op: `gt`, `gte`, `lt` or `lte`.
        value: The bound, a plain decimal (no exponent, at most 18 integer
            digits).

    Returns:
        The facet filter.
    """
    agg = make_agg(func, ref)
    if op not in ORDERED_COMPARATORS:
        raise QueryError(
            f"Invalid facet filter comparator: `{op}` - one of "
            f"({', '.join(sorted(ORDERED_COMPARATORS))})"
        )
    if func != "count" and not agg.ref.is_numeric:
        raise QueryError(
            f"Invalid facet filter: `{func}` of `{agg.ref.wire}` is not a number"
        )
    if isinstance(value, float):
        # as javascript spells it: no exponent, a whole number as an int, no -0
        value = format(Decimal(repr(value + 0)), "f").removesuffix(".0")
    bound = value if isinstance(value, str) else str(value)
    if isinstance(value, bool) or not THRESHOLD.fullmatch(bound):
        raise QueryError(
            f"Invalid facet filter bound: `{value}` - not a plain decimal of at "
            "most 18 integer digits"
        )
    return FacetFilter(func=agg.func, ref=agg.ref, op=op, value=bound)


def filters_for(
    group: Ref, aggs: Iterable[Agg], filters: Iterable[FacetFilter]
) -> dict[Agg, list[FacetFilter]]:
    """The filters on the buckets of facet `group`, keyed by the spec they read."""
    grouped = [a for a in aggs if group in a.groups]
    res: dict[Agg, list[FacetFilter]] = defaultdict(list)
    for f in filters:
        agg = next((a for a in grouped if f.filters(a)), None)
        if agg is not None:
            res[agg].append(f)
    return dict(res)


def groupers(aggs: Iterable[Agg]) -> set[Ref]:
    """The fields the given specs group by (the facets of a query)."""
    return {g for agg in aggs for g in agg.groups}


def _ensure_ref(ref: Ref) -> Ref:
    """Reject a bare field name: only a `Ref` says which family it means."""
    if isinstance(ref, Ref):
        return ref
    raise QueryError(
        f"Invalid aggregation field: `{ref}` - expected a field reference such "
        'as `P("amountEur")`, `G("countries")`, `M("dataset")` or `Year()`'
    )


def reduce_values(func: str, values: Values) -> Value | None:
    """Reduce collected values with an aggregation function (`None` if empty)."""
    if not values:
        return None
    if func == "min":
        return min(values)
    if func == "max":
        return max(values)
    if func == "sum":
        return sum(cast("list[float]", values))
    if func == "avg":
        return statistics.mean(cast("list[float]", values))
    if func == "count":
        return len(set(values))
    return None


class A:
    """An aggregation projection node: `A(sum=P("amountEur"), by=P("beneficiary"))`.

    Each keyword is a function (`min`, `max`, `sum`, `avg`, `count`) over one or
    more refs; `by=` groups by one or more refs. It does not compose with
    `& | ~`; pass it to [`Query.aggregate`][ftmq.Query.aggregate].

    Examples:
        ```python
        A(sum=P("amountEur"), by=P("beneficiary"))
        A(count=M("id"), by=[G("countries"), Year()])
        A(sum=P("amountEur"), by=Year(P("date")))
        A(sum=[P("amountEur"), P("amount")])
        ```
    """

    def __init__(
        self,
        *,
        by: Ref | Iterable[Ref] | None = None,
        **funcs: Ref | Iterable[Ref],
    ) -> None:
        groups: tuple[Ref, ...] = tuple(cast("list[Ref]", ensure_list(by)))
        aggs: list[Agg] = []
        for func, refs in funcs.items():
            for ref in cast("list[Ref]", ensure_list(refs)):
                aggs.append(make_agg(func, ref, groups))
        if not aggs:
            raise QueryError("Empty aggregation: pass at least one `func=<ref>`")
        self.aggs: tuple[Agg, ...] = tuple(aggs)


class Aggregator:
    """In-memory accumulator running [`Agg`][ftmq.query.aggregations.Agg] specs.

    Holds all mutable state, so use a fresh instance per run.
    """

    def __init__(
        self,
        aggs: Iterable[Agg],
        sizes: Mapping[Ref, int] | None = None,
        order: FacetOrder | None = None,
        filters: Iterable[FacetFilter] = (),
        offsets: Mapping[Ref, int] | None = None,
    ) -> None:
        self.aggs: list[Agg] = list(aggs)
        self.sizes: dict[Ref, int] = dict(sizes or {})
        self.order = order
        self.filters: tuple[FacetFilter, ...] = tuple(filters)
        self.offsets: dict[Ref, int] = dict(offsets or {})
        self._groupers = groupers(self.aggs)
        self._values: dict[Agg, Values] = defaultdict(list)
        self._grouped: dict[Agg, dict[Ref, dict[str, Values]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(list))
        )
        # entity ids per group value, to rank buckets by count
        self._entities: dict[Ref, dict[str, set[str | None]]] = defaultdict(
            lambda: defaultdict(set)
        )

    def collect(self, proxy: Entity) -> None:
        """Accumulate one entity's values into every spec."""
        for group in self._groupers:
            for g in group.values(proxy):
                self._entities[group][g].add(proxy.id)
        for agg in self.aggs:
            for raw in agg.ref.values(proxy):
                value: Any = (
                    registry.number.to_number(raw) if agg.ref.is_numeric else raw
                )
                if value is None:
                    continue
                self._values[agg].append(value)
                for group in agg.groups:
                    for g in group.values(proxy):
                        self._grouped[agg][group][g].append(value)

    def apply(self, proxies: Iterable[Entity]) -> Iterator[Entity]:
        """Collect every entity while passing the stream through unchanged."""
        for proxy in proxies:
            self.collect(proxy)
            yield proxy

    def _passing(self, group: Ref) -> set[str] | None:
        """The buckets of `group` passing its facet filters, `None` if unfiltered."""
        applicable = filters_for(group, self.aggs, self.filters)
        if not applicable:
            return None
        passing = set(self._entities[group])
        for agg, filters in applicable.items():
            grouped = self._grouped[agg][group]
            passing = {
                g
                for g in passing
                if all(
                    f.match(reduce_values(agg.func, grouped.get(g, [])))
                    for f in filters
                )
            }
        return passing

    def _top(self, group: Ref, passing: set[str] | None = None) -> list[str]:
        """A page of the passing buckets of `group`, ranked by entity count or
        facet sort (a bucket without that metric last), ties by value."""
        order = self.order
        ranking = next(
            (a for a in self.aggs if order and order.orders(a) and group in a.groups),
            None,
        )
        if order is None or ranking is None:
            entities = self._entities[group]
            ranked = sorted(entities, key=lambda g: (-len(entities[g]), g))
        else:
            values = {
                g: reduce_values(ranking.func, v)
                for g, v in self._grouped[ranking][group].items()
            }
            ranked = sorted(g for g, v in values.items() if v is not None)
            ranked.sort(key=lambda g: cast(Any, values[g]), reverse=not order.ascending)
            ranked += sorted(g for g in self._entities[group] if values.get(g) is None)
        if passing is not None:
            ranked = [g for g in ranked if g in passing]
        offset = self.offsets.get(group, 0)
        return ranked[offset : offset + self.sizes.get(group, DEFAULT_FACET_SIZE)]

    @property
    def result(self) -> AggregatorResult:
        """The reduced result, keyed by the wire spelling of each field.

        `{func: {field: value}, "groups": {group: {func: {field: {bucket: value}}}},
        "totals": {group: passing buckets}}`, empties removed, each group cut to
        its page of buckets. `totals` only has the facets a facet filter applies to.
        """
        res: Any = defaultdict(dict)
        groups: Any = defaultdict(lambda: defaultdict(dict))
        passing = {group: self._passing(group) for group in self._groupers}
        top = {group: self._top(group, passing[group]) for group in self._groupers}
        for agg in self.aggs:
            res[agg.func][agg.key] = reduce_values(agg.func, self._values[agg])
            for group in agg.groups:
                grouped = self._grouped[agg][group]
                groups[group.wire][agg.func][agg.key] = {
                    g: reduce_values(agg.func, grouped[g])
                    for g in top[group]
                    if g in grouped
                }
        res["groups"] = groups
        res["totals"] = {g.wire: len(p) for g, p in passing.items() if p is not None}
        return clean_dict(res)


def aggregations_to_dict(aggs: Iterable[Agg]) -> list[dict[str, Any]]:
    """Serialize specs to sorted `{"func", "field", "by"?}` dicts (wire spellings)."""
    specs: list[dict[str, Any]] = []
    for agg in sorted(aggs, key=lambda a: (a.func, a.key, a.groups)):
        spec: dict[str, Any] = {"func": agg.func, "field": agg.key}
        if agg.groups:
            spec["by"] = [g.wire for g in agg.groups]
        specs.append(spec)
    return specs


def aggregations_from_dict(data: Iterable[dict[str, Any]]) -> set[Agg]:
    """Rebuild specs from the output of `aggregations_to_dict`."""
    return {
        make_agg(
            spec["func"],
            ref_from_wire(spec["field"]),
            [ref_from_wire(g) for g in spec.get("by", [])],
        )
        for spec in data
    }
