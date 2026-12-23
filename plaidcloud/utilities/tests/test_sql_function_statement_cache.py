# coding=utf-8
"""Every SQL function class says, truthfully, whether SQLAlchemy may reuse its compiled SQL.

SQLAlchemy keeps compiled SQL under the statement's structure, which leaves out the values its arguments hold. A class
whose SQL is built from a value, or from anything else the structure leaves out, has to set `inherit_cache = False`:
set to True, a second statement of the same shape silently runs the first one's SQL.
"""

from contextlib import suppress
from datetime import date
from itertools import chain
from typing import Any

import pytest
import sqlalchemy
from sqlalchemy.dialects import registry
from sqlalchemy.engine import Dialect
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.exc import NoSuchModuleError, SQLAlchemyError
from sqlalchemy.sql.elements import ClauseElement
from sqlalchemy.util import walk_subclasses

from plaidcloud.utilities import sqlalchemy_functions as sf

CLASSES = sorted((c for c in walk_subclasses(ClauseElement) if c.__module__ == sf.__name__), key=lambda c: c.__name__)
CACHED = [c for c in CLASSES if c.__dict__.get('inherit_cache')]
UNCACHED = [c for c in CLASSES if c not in CACHED]


def _caching_dialect(name: str) -> Dialect:
    """The installed dialect, or where there is none a stand-in of its name, which is all `@compiles` goes by. Its
    statement cache is on even if the vendor has it off, so that these classes stay right when a vendor turns it on."""
    try:
        dialect = registry.load(name)()
    except NoSuchModuleError:
        dialect = DefaultDialect()
        dialect.name = name
    dialect._supports_statement_cache = True
    return dialect


DIALECTS = [_caching_dialect(name) for name in sorted(
    {'postgresql', 'greenplum'}.union(*(c._compiler_dispatcher.specs for c in CLASSES if hasattr(c, '_compiler_dispatcher')))
    - {'default'})]

#: What an argument may hold: units, metrics, a dtype, a pattern, and the values code tends to test for.
VALUES = {
    sqlalchemy.Text: ['day', 'month', 'cosine', 'l2', 'date', '(?i)a', '', None],
    sqlalchemy.Integer: [2, 0, -3, None],
    sqlalchemy.Float: [1.5, 0.0, None],
    sqlalchemy.Date: [date(2026, 1, 31), None],
}


def _argument_lists(count: int) -> list[list[list[Any]]]:
    """Lists of `count` arguments, grouped by shape: in a group only the values differ, and each argument takes them all."""
    groups = [[[None] * count]]
    for type_, values in VALUES.items():
        groups.append([
            [sqlalchemy.bindparam(None, values[(first + place) % len(values)], type_, unique=True) for place in range(count)]
            for first in range(len(values))])
    return groups


ARGUMENT_LISTS = [_argument_lists(count) for count in range(5)]


def _sent(function: type[ClauseElement], arguments: list[Any], dialect: Dialect, cache: dict | None) -> tuple[Any, bool]:
    """The SQL and parameters the driver is given, or the refusal's text, and whether that SQL came out of `cache`."""
    try:
        compiled, extracted, *_, cache_hit = sqlalchemy.select(function(*arguments))._compile_w_cache(
            dialect, compiled_cache=cache, column_keys=[])
    except Exception as refusal:
        return repr(refusal), False
    parameters = compiled.construct_params(extracted_parameters=extracted)
    return (compiled.string, compiled.positiontup, parameters), cache_hit is dialect.CACHE_HIT


def _describe_call(function: type[ClauseElement], arguments: list[Any], dialect: Dialect) -> str:
    return f'{function.__name__}({", ".join(repr(getattr(a, "value", a)) for a in arguments)}) on {dialect.name}'


def _assert_reused_sql_is_right(function: type[ClauseElement], most_arguments: int = 3) -> None:
    assert function.__init__.__module__ != sf.__name__, 'its own __init__ keeps what the cache key leaves out'
    for dialect in DIALECTS:
        cache = {}
        refusals = []
        for same_shape in chain.from_iterable(ARGUMENT_LISTS[:most_arguments + 1]):
            compiled_before = False
            for arguments in same_shape:
                expected, _ = _sent(function, arguments, dialect, None)
                actual, reused = _sent(function, arguments, dialect, cache)
                assert actual == expected, f'{_describe_call(function, arguments, dialect)} ran the SQL of other values'
                if isinstance(expected, str):
                    refusals.append(expected)
                    continue
                assert reused or not compiled_before, f'{_describe_call(function, arguments, dialect)} was compiled again'
                compiled_before = True
        assert cache or all(r.startswith('CompileError(') for r in refusals), \
            f'{function.__name__} takes none of the arguments tried on {dialect.name}: {refusals[-1]}'


class _UnreadableArgument(sqlalchemy.BindParameter):
    inherit_cache = True

    @property
    def value(self) -> Any:
        raise AssertionError('the rendering reads the value of an argument')

    @value.setter
    def value(self, value: Any) -> None:
        pass


def test_every_class_says_whether_its_sql_may_be_reused() -> None:
    assert {sf.custom_values, sf.modulo, sf.geom_point} <= set(CLASSES)  # a FromClause, and two that a call creates
    assert [c.__name__ for c in CLASSES if not isinstance(c.__dict__.get('inherit_cache'), bool)] == []


@pytest.mark.parametrize('function', CACHED, ids=lambda c: c.__name__)
def test_reused_sql_is_what_the_new_values_compile_to(function: type[ClauseElement]) -> None:
    _assert_reused_sql_is_right(function)


@pytest.mark.parametrize('function', CACHED, ids=lambda c: c.__name__)
def test_reused_sql_is_compiled_without_reading_a_value(function: type[ClauseElement]) -> None:
    """So no value that the test above leaves out makes a difference either."""
    for dialect in DIALECTS:
        for count in range(len(ARGUMENT_LISTS)):
            arguments = [_UnreadableArgument(None, None, sqlalchemy.Text, unique=True) for _ in range(count)]
            with suppress(LookupError, TypeError, ValueError, SQLAlchemyError):  # a count or a dialect it does not take
                sqlalchemy.select(function(*arguments)).compile(dialect=dialect)


@pytest.mark.parametrize('function', UNCACHED, ids=lambda c: c.__name__)
def test_a_class_that_must_not_be_cached_would_be_caught(function: type[ClauseElement]) -> None:
    """The proof is only as good as the values it tries: every class known to need False has to fail it when True."""
    wrongly_cached = type(function.__name__, (function,), {
        'inherit_cache': True, '_register': False, 'name': getattr(function, 'name', None)})
    with pytest.raises(AssertionError, match='ran the SQL of other values|keeps what the cache key leaves out'):
        _assert_reused_sql_is_right(wrongly_cached, most_arguments=4)  # import_col and import_cast take four
