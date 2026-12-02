# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""The tool interface: verify a record, build a model, read it back.

The seam between a tool-agnostic record and one modelling framework. The call runs from the tool inward (`PyPSA.build(revision.record)`), so the
record layer imports nothing from here, and a tool reads through `Record`.
Tools are module-level objects imported by name - no registry.

Notes
-----
- [the Record protocol](https://energy-models.github.io/datarecord/reference/record/)
- [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from duckdb import DuckDBPyConnection, DuckDBPyRelation

from datarecord.settle import settle

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from datarecord.protocols import Flags, RecordLike


@dataclass(frozen=True)
class Requirements:
    """What a tool needs from a record, and what a given record fails to supply.

    Parameters
    ----------
    dimensions : frozenset of str
        Dimensions the tool cannot build a model without.
    categories : frozenset of str
        Categories the tool requires the record to define labels of, or, in a
        `verify` result, ones it has no counterpart for.
    attributes : frozenset of tuple of (str, str)
        `(category, attribute)` pairs: an attribute the tool requires a value
        for on the labels of that category. Named in the *record's*
        vocabulary, not the tool's, so a caller can act on them: an attribute
        the tool renames or computes (`Schema`) is reported by the source
        attribute it is missing.
    unsupported_partial
        Dimensions the schema declares in `partial` that this tool cannot honour.
        The record layer trusts every `partial`, so this is a tool's verdict
        on the record it was handed, not a schema rejection.
    unsupported_dimensions : frozenset of str
        Dimensions the record declares that this tool has no place for in the model
        it builds.
    unsupported_values : frozenset of tuple of (str, str)
        `(category, attribute)` pairs whose stored *shape* this tool
        cannot represent, as opposed to a value it is missing - a
        piecewise-linear attribute where the tool takes a scalar, or one
        whose rows differ along a dimension the tool holds it without.
    names : frozenset of str
        Labels claimed more than once: by two of the framework's categories,
        which it scopes per category where a record has one axis row per
        label, or by two members of one category.
    dangling : frozenset of tuple of (str, str)
        `(category, attribute)` pairs whose value or rows name a label the
        record or plan lacks, such as a bus that no member of `Bus` is.
    ignored : frozenset of tuple of (str, str)
        `(category, attribute)` pairs the record stores a value for that the
        tool's category does not take, so the build leaves it out. A report,
        not a failure: it leaves the result falsy and `describe` silent.

    Notes
    -----
    - [wide and long rows](https://energy-models.github.io/datarecord/reference/data-model/#wide-and-long-rows)
    - [a label is unique within its dimension](https://energy-models.github.io/datarecord/reference/format/#labels)
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    - [checking a plan](https://energy-models.github.io/datarecord/reference/tools/#checking-a-plan)
    """

    dimensions: frozenset[str] = frozenset()
    categories: frozenset[str] = frozenset()
    attributes: frozenset[tuple[str, str]] = frozenset()
    unsupported_partial: frozenset[str] = frozenset()
    unsupported_dimensions: frozenset[str] = frozenset()
    unsupported_values: frozenset[tuple[str, str]] = frozenset()
    names: frozenset[str] = frozenset()
    dangling: frozenset[tuple[str, str]] = frozenset()
    ignored: frozenset[tuple[str, str]] = frozenset()

    def __bool__(self) -> bool:
        """Whether anything is required (or, for a `verify` result, missing); `ignored` aside."""
        return bool(
            self.dimensions
            or self.categories
            or self.attributes
            or self.unsupported_partial
            or self.unsupported_dimensions
            or self.unsupported_values
            or self.names
            or self.dangling
        )

    def __or__(self, other: Requirements) -> Requirements:
        """Everything either requires, or either fails to supply: each field's union."""
        theirs = asdict(other)
        return Requirements(**{k: v | theirs[k] for k, v in asdict(self).items()})

    def describe(self) -> str:
        """A one-line summary, for an error message or a log line."""
        parts = []
        if self.dimensions:
            parts.append(f"dimensions {sorted(self.dimensions)}")
        if self.categories:
            parts.append(f"categories {sorted(self.categories)}")
        if self.attributes:
            parts.append(f"attributes {sorted(self.attributes)}")
        if self.unsupported_partial:
            parts.append(f"unsupported partial {sorted(self.unsupported_partial)}")
        if self.unsupported_dimensions:
            parts.append(
                f"unsupported dimensions {sorted(self.unsupported_dimensions)}"
            )
        if self.unsupported_values:
            parts.append(f"unsupported values {sorted(self.unsupported_values)}")
        if self.names:
            parts.append(
                f"labels claimed by more than one category "
                f"(https://energy-models.github.io/datarecord/reference/format/#labels) "
                f"or member (https://energy-models.github.io/datarecord/reference/tools/#checking-a-plan) "
                f"{sorted(self.names)}"
            )
        if self.dangling:
            parts.append(
                f"dangling references {sorted(self.dangling)} "
                f"(https://energy-models.github.io/datarecord/reference/tools/#checking-a-plan)"
            )
        return ", ".join(parts) if parts else "nothing"


# -- record -> tool attribute mapping ---------------------------------------


@dataclass(frozen=True)
class Attr:
    """One tool attribute and the record attribute(s) it is built from.

    The vocabulary seam: a rename, or a value computed from several,
    declared rather than open-coded in a `build`.

    Parameters
    ----------
    name : str
        The tool's name for the attribute.
    source : tuple of str
        Record attribute name(s) it is read from. A rename has one.
    compute : callable, optional
        Maps one settled long relation per `source` (`settle`), in order, to
        this attribute's long relation; `None` for a plain rename, which requires
        exactly one `source`. A relation in, a relation out, so the plan stays
        unmaterialised and a computed attribute needs no special case downstream.

    Notes
    -----
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    """

    name: str
    source: tuple[str, ...]
    compute: Callable[..., DuckDBPyRelation] | None = None

    def __post_init__(self) -> None:
        if self.compute is None and len(self.source) != 1:
            msg = (
                f"attribute {self.name!r} maps {len(self.source)} sources with no "
                "compute; a plain rename needs exactly one"
            )
            raise ValueError(msg)

    def resolve(
        self,
        record: RecordLike,
        labels: Mapping[str, DuckDBPyRelation],
        flags: Mapping[str, Flags],
        *,
        filter: bool = True,
    ) -> DuckDBPyRelation:
        """This attribute's long relation, each source settled (`settle`) before `compute`.

        Parameters
        ----------
        flags
            Per source, its `Flags` as `settle` takes them.
        filter
            As `settle` takes it.

        Notes
        -----
        - [the Record protocol](https://energy-models.github.io/datarecord/reference/record/)
        - [settling rows](https://energy-models.github.io/datarecord/reference/record/#settle)
        """
        rels = [
            settle(record.attributes[s], labels, flags[s], filter=filter)
            for s in self.source
        ]
        if self.compute is None:
            return rels[0]
        return self.compute(*rels)


@dataclass(frozen=True)
class Schema:
    """A tool's attribute mapping against the record's vocabulary.

    Only differing attributes need an entry; anything unlisted is read under the
    same name, so an empty `Schema` is the identity. `Attr.source` names
    attributes in the *record's* vocabulary.

    Parameters
    ----------
    attrs : dict of str to tuple of Attr
        Per `ctype`, the attributes that are renamed or computed.

    Notes
    -----
    - [AttributeSpec](https://energy-models.github.io/datarecord/reference/schema/#attributes)
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    """

    attrs: dict[str, tuple[Attr, ...]] = field(default_factory=dict)

    def attr(self, ctype: str, name: str) -> Attr:
        """`ctype`'s mapping for `name`, or the identity when it has none."""
        for a in self.attrs.get(ctype, ()):
            if a.name == name:
                return a
        return Attr(name=name, source=(name,))

    def sources(self, ctype: str, name: str) -> tuple[str, ...]:
        """Which record attribute(s) `ctype`'s `name` needs; itself, if unmapped.

        What `verify` checks resolvability against: a renamed or computed
        attribute is satisfied by its sources, not by its own name.
        """
        return self.attr(ctype, name).source

    def resolve(
        self,
        record: RecordLike,
        ctype: str,
        name: str,
        labels: Mapping[str, DuckDBPyRelation],
        flags: Mapping[str, Flags],
        *,
        filter: bool = True,
    ) -> DuckDBPyRelation:
        """`ctype`'s `name` as a long relation over `record`, mapping applied and settled (`Attr.resolve`)."""
        return self.attr(ctype, name).resolve(record, labels, flags, filter=filter)


class UnsupportedRecordError(ValueError):
    """A record does not define everything the tool needs (`Tool.verify`)."""

    def __init__(self, tool: str, missing: Requirements) -> None:
        lacking = Requirements(
            dimensions=missing.dimensions, attributes=missing.attributes
        )
        rest = replace(missing, dimensions=frozenset(), attributes=frozenset())
        found = [f"missing {lacking.describe()}"] if lacking else []
        if rest:
            found.append(rest.describe())
        super().__init__(
            f"the {tool} tool cannot build from this record: {'; '.join(found)}"
        )
        self.missing = missing


@runtime_checkable
class Tool(Protocol):
    """One modelling framework's view of a record.

    Implementations are stateless (a module-level singleton is fine): every
    method takes the record or model it operates on. A structural type, for
    annotating code that takes any tool - not a dispatch table; tools are
    reached by importing them.

    A `Record` rather than a record throughout, so a tool builds from a
    directory as readily as from an overlay and has no reason to know layering
    exists.

    Notes
    -----
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    """

    name: str
    schema: Schema

    def requires(self, record: RecordLike) -> Requirements:
        """What this tool needs from `record` to build a model.

        Record-dependent, not a constant: which attributes are required
        follows the categories the record's labels have and its declared
        schema.
        """
        ...

    def verify(self, record: RecordLike) -> Requirements:
        """What `record` fails to supply; falsy when the record is usable."""
        ...

    def build(self, record: RecordLike) -> Any:
        """The tool's model object, built from the resolved record."""
        ...

    def to_datarecord(
        self,
        model: Any,
        con: DuckDBPyConnection,
        *,
        results_only: bool = False,
        base: RecordLike | None = None,
    ) -> RecordLike:
        """`model` presented as a layer `write_layer` can persist.

        The inverse of `build`. Framework-specific: undoing a framework's own
        shape is exactly what a tool knows and the record layer does not.

        Parameters
        ----------
        con
            The connection the relations are planned on - in practice `ws.con` of
            the workspace that will write them.
        results_only
            Present only what a solve produced - its result attributes and the
            intermediates they need - as a thin layer to write as a child of
            `base`.
        base
            The record the layer is written over as a child: required with
            `results_only`.

        Raises
        ------
        ValueError
            If `base` is missing with `results_only`.

        Notes
        -----
        - [the record format](https://energy-models.github.io/datarecord/reference/format/)
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        """
        ...
