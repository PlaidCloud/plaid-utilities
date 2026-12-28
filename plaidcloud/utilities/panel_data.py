"""Data API for Panel apps: ``table("sales").filter(region=...).page(1, 200, sort=["-amount"])``.

Every statement is an ordinary SQLAlchemy Select sent through ``Connection.execute``; ORDER BY, LIMIT,
OFFSET and GROUP BY travel in the SQL text and the server applies the caller's row-level security.
Inside a Panel app a bare ``PlaidConnection()`` already authenticates as the opening user, so no
token handling happens here.
"""
import copy
import logging
import os
from collections.abc import Iterable, Set
from typing import TYPE_CHECKING

import pandas as pd
import sqlalchemy
from sqlalchemy.sql import quoted_name

from plaidcloud.utilities.data_helpers import text_as_object

if TYPE_CHECKING:
    from plaidcloud.utilities.query import Connection

logger = logging.getLogger(__name__)

PROJECT_ENV = 'PLAID_PANEL_PROJECT_ID'
_AGGREGATES = {'sum': sqlalchemy.func.sum, 'count': sqlalchemy.func.count, 'avg': sqlalchemy.func.avg,
               'min': sqlalchemy.func.min, 'max': sqlalchemy.func.max}


def table(name: str, project: str | None = None, conn: 'Connection | None' = None) -> 'Table':
    """A query handle on table `name`. `project` (id, name or path) overrides ``PLAID_PANEL_PROJECT_ID``.

    Raises LookupError for a missing table; a read never creates one."""
    if conn is None:
        from plaidcloud.utilities.connect import PlaidConnection
        project = project or os.environ.get(PROJECT_ENV)
        if not project:
            logger.warning(
                '%s is not set and no project was passed; using the connection default project. '
                'Pass table(name, project=...) to name one.', PROJECT_ENV,
            )
        conn = PlaidConnection(project_id=project) if project else PlaidConnection()
    return Table(conn, conn.get_table(name, create_on_missing=False))


class Table:
    """Immutable: ``filter`` returns a new handle."""

    def __init__(self, conn: 'Connection', sa_table: sqlalchemy.Table) -> None:
        self._conn = conn
        self._table = sa_table
        self._conditions: tuple = ()
        # The SQLAlchemy StarRocks dialect quotes only MySQL's reserved words, and StarRocks reserves more
        # (an unquoted `deferred` is error 1064). Elsewhere quoting is left to the dialect: forcing it would
        # make Snowflake match stored names case-sensitively.
        self._quote_all = conn.dialect.name == 'starrocks'
        if self._quote_all:
            self._table = sqlalchemy.table(
                quoted_name(sa_table.name, True),
                *(sqlalchemy.column(quoted_name(c.name, True), c.type) for c in sa_table.c),
                schema=quoted_name(sa_table.schema, True) if sa_table.schema else None,
            )

    def _col(self, name):
        try:
            return self._table.c[name]
        except KeyError:
            raise ValueError(f'Table {self._table.name!r} has no column {name!r}') from None

    def filter(self, **values: object) -> 'Table':
        """Equality per column; a list/tuple/set matches any member. ``None``, ``''`` and empty
        collections mean "no filter", so a blank FilterBar widget does not narrow the data."""
        conditions = list(self._conditions)
        for name, value in values.items():
            col = self._col(name)
            if value is None or value == '' or (isinstance(value, (list, tuple, Set)) and not value):
                continue
            conditions.append(col.in_(list(value)) if isinstance(value, (list, tuple, Set)) else col == value)
        narrowed = copy.copy(self)
        narrowed._conditions = tuple(conditions)
        return narrowed

    def _select(self, *entities):
        stmt = sqlalchemy.select(*entities)
        for condition in self._conditions:
            stmt = stmt.where(condition)
        return stmt

    def page(self, n: int = 1, size: int = 200, sort: str | Iterable[str] = (), key: str | list[str] | None = None) -> pd.DataFrame:
        """Page `n` (1-based) of `size` rows as a DataFrame.

        `sort` is column names, ``-name`` for descending. Offset paging is only stable under a total
        order, so `key` (the unique column(s), default every column) is appended after `sort`.
        """
        if n < 1 or size < 1:
            raise ValueError('page n and size must be >= 1')
        order = []
        seen = set()
        sort = [sort] if isinstance(sort, str) else sort
        for item in sort:
            name = item.lstrip('-')
            order.append(self._col(name).desc() if item.startswith('-') else self._col(name))
            seen.add(name)
        key = [key] if isinstance(key, str) else (key or [c.name for c in self._table.c])
        order += [self._col(name) for name in key if name not in seen]
        stmt = self._select(self._table).order_by(*order).limit(size).offset((n - 1) * size)
        return text_as_object(pd.DataFrame(self._conn.execute(stmt)))

    def count(self):
        """Rows matching the filters."""
        rows = self._conn.execute(self._select(sqlalchemy.func.count().label('n')).select_from(self._table))
        return int(rows[0]['n'])

    def aggregate(self, by: Iterable[str] = (), limit: int = 1000, **aggs: tuple[str, str]) -> pd.DataFrame:
        """``aggregate(by=['region'], total=('amount', 'sum'))`` -> one row per group, ordered by `by`.
        With no `by` it is a single totals row over the filtered set."""
        if not aggs:
            raise ValueError('aggregate needs at least one measure, e.g. total=("amount", "sum")')
        for _, fn in aggs.values():
            if fn not in _AGGREGATES:
                raise ValueError(f'Unknown aggregate {fn!r}; use one of {sorted(_AGGREGATES)}')
        groups = [self._col(name) for name in by]
        measures = [_AGGREGATES[fn](self._col(col)).label(quoted_name(label, True) if self._quote_all else label) for label, (col, fn) in aggs.items()]
        stmt = self._select(*groups, *measures).group_by(*groups).order_by(*groups).limit(limit)
        return text_as_object(pd.DataFrame(self._conn.execute(stmt)))
