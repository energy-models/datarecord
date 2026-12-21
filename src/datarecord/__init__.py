# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Labeled data with a declared schema, stored as parquet, read as DuckDB relations.

A record holds dimensions, properties and attributes. It is one directory or
a tree of layers, and `RecordLike` is the interface a reader codes against.

Notes
-----
- [overview](https://energy-models.github.io/datarecord/about/)
- [the package](https://energy-models.github.io/datarecord/development/package/)
"""

import importlib.metadata
import warnings

try:
    __version__ = importlib.metadata.version(__name__)
except importlib.metadata.PackageNotFoundError as e:  # pragma: no cover
    warnings.warn(f"Could not determine version of {__name__}\n{e!s}", stacklevel=2)
    __version__ = "unknown"

from datarecord.mutable import WorkingRecord
from datarecord.protocols import (
    Flags,
    LazyRelations,
    RecordLike,
    Relations,
)
from datarecord.resolve import Record
from datarecord.schema import (
    AttributeSpec,
    Dimension,
    Points,
    PointValue,
    PropertySpec,
    Schema,
)
from datarecord.select import Selection, select
from datarecord.settle import settle
from datarecord.store import (
    Claim,
    Manifest,
    Revision,
    S3Credentials,
    Store,
    Workspace,
)

__all__ = [
    "AttributeSpec",
    "Claim",
    "Dimension",
    "Flags",
    "LazyRelations",
    "Manifest",
    "PointValue",
    "Points",
    "PropertySpec",
    "Record",
    "RecordLike",
    "Relations",
    "Revision",
    "S3Credentials",
    "Schema",
    "Selection",
    "Store",
    "WorkingRecord",
    "Workspace",
    "select",
    "settle",
]
