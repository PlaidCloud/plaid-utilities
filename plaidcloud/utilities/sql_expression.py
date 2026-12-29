#!/usr/bin/env python
# coding=utf-8

"""Utility library for sqlalchemy metaprogramming used in analyze transforms"""

import ast
import logging
import re
import uuid
from collections import Counter
from collections.abc import Iterator
from copy import deepcopy
from functools import cached_property
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import sqlalchemy
import sqlalchemy.orm
from plaidcloud.rpc.database import GUIDHyphens, PlaidCurrency, PlaidVector
from plaidcloud.rpc.type_conversion import UnsupportedDtype, require_dtype_capability, sqlalchemy_from_dtype
from sqlalchemy.sql import operators, visitors
from toolz.dicttoolz import assoc, merge, valfilter
from toolz.functoolz import compose, curry, juxt
from toolz.functoolz import identity as ident

from plaidcloud.utilities import sqlalchemy_functions as sf
from plaidcloud.utilities.frame_join_multi_validator import TYPE_AGNOSTIC_AGGS
from plaidcloud.utilities.stringtransforms import apply_variables

if TYPE_CHECKING:
    import pandas


__author__ = 'Adams Tower'
__maintainer__ = 'Adams Tower <adams.tower@tartansolutions.com>'
__copyright__ = '© Copyright 2017-2023, Tartan Solutions, Inc'
__license__ = 'Apache 2.0'

logger = logging.getLogger(__name__)

# TODO: move transform functions here, document them, and refactor their api

MAGIC_COLUMN_MAPPING = {
    'path': ':::DOCUMENT_PATH:::',
    'file_name': ':::FILE_NAME:::',
    'tab_name': ':::TAB_NAME:::',
    'last_modified': ':::LAST_MODIFIED:::',
    'source_row_number': ':::SOURCE_ROW_NUMBER:::',
    'source_table_name': ':::SOURCE_TABLE_NAME:::',
}

CSV_TYPE_DELIMITER = '::'
table_dot_column_regex = re.compile(r'^table(\d*)\..*')

class SQLExpressionError(Exception):
    # A user-facing refusal. plaid's step dispatcher handles this type explicitly and renders
    # the message verbatim (plaid/app/analyze/execution/error_text.py), so the text below is
    # what the user reads — name the column and what to do about it. workflow-runner's
    # transform_handler converts it to a UserError on the five sub-workflow steps it still
    # owns; plaid does not import transform_handler at all.
    pass


# --- Expression sandbox (sc-22664) -----------------------------------------
# eval_expression / eval_rule eval() user-authored strings (calc fields,
# filters, rules, allocations), so the eval context must not be escapable.
# Two layers, neither to be relaxed without re-checking the escapes below:
#   1. get_safe_dict() pins __builtins__ to a curated pure-function set — else
#      eval() injects the real builtins module (__import__/open/exec).
#   2. _assert_safe_expression() is a strict allowlist. A denylist is unwinnable
#      because arbitrary modules are reachable through NON-underscore attribute
#      chains (sqlalchemy.log.logging.os.system, ...) with nothing to match on.
_SAFE_BUILTINS = {
    name: __builtins__[name] if isinstance(__builtins__, dict) else getattr(__builtins__, name)
    for name in ('abs', 'round', 'min', 'max', 'len', 'sum', 'str', 'int', 'bool')
}

# Allowlisted AST node types; every other node (lambda, comprehensions,
# ternary, f-strings, dict/set, walrus, await/yield) is rejected by default.
_ALLOWED_NODES = frozenset({
    ast.Expression, ast.Constant, ast.Name, ast.Load,
    ast.Call, ast.keyword, ast.Attribute, ast.Subscript,
    ast.BinOp, ast.Add, ast.Sub, ast.Mult, ast.Div, ast.Mod, ast.Pow,
    ast.BitAnd, ast.BitOr,
    ast.BoolOp, ast.And, ast.Or,
    ast.UnaryOp, ast.USub, ast.UAdd, ast.Invert, ast.Not,
    ast.Compare, ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
    ast.In, ast.NotIn,
    # `is` / `is not` / `not` were omitted from the original allowlist and
    # that broke saved expressions doing `x is None` (sc-23186). They are pure
    # operators — no attribute access, call, or name resolution — so they add
    # no escape surface. NB they are usually a semantic no-op on a Column
    # (`col is None` is Python identity: always False, so the branch is dead),
    # but that is the author's bug to fix with `.is_(None)`, not the sandbox's
    # to reject. The one shape that fails *silently* rather than loudly —
    # `not (a == b)` — is rejected below; see `_assert_safe_expression`.
    ast.Is, ast.IsNot,
    ast.List, ast.Tuple, ast.Starred,
})

# Attrs allowed on a `sqlalchemy`-rooted chain: type constructors + expression
# helpers only, no text()/engine/DDL/module re-exports. Other roots (table
# aliases, extra_keys) resolve to column collections, not modules, so are not
# root-restricted. Mirrors plaid/app/ai/expression.py::ALLOWED_SQLALCHEMY_ATTRS.
_ALLOWED_SQLALCHEMY_ATTRS = frozenset({
    'Text', 'Integer', 'Float', 'Boolean', 'DateTime', 'Date', 'Time',
    'String', 'Numeric', 'BigInteger', 'SmallInteger', 'LargeBinary',
    'Interval', 'ARRAY', 'JSON',
    'cast', 'literal', 'literal_column', 'type_coerce', 'case',
    'and_', 'or_', 'not_', 'null', 'true', 'false', 'asc', 'desc',
    # Query constructor for scalar-subquery expressions (e.g. the Table
    # Explorer facet's distinct-count: sqlalchemy.select(...).subquery()).
    # select() itself is inert (its string-accepting builder methods —
    # where/order_by/group_by/add_columns — already require text() in SA 2.0,
    # which stays blocked); its ONLY raw-SQL splice methods are blocked by
    # _RAW_SQL_METHODS below, so it cannot re-introduce a text()-style vector.
    'select',
})
#: What an expression is given as `sqlalchemy`: these attributes and nothing else, by whatever route it reads them.
_ALLOWED_SQLALCHEMY = SimpleNamespace(**{name: getattr(sqlalchemy, name) for name in _ALLOWED_SQLALCHEMY_ATTRS})
_FORMAT_METHODS = frozenset({'format', 'format_map'})
# Statement methods that splice a raw, unparsed string literally into the
# compiled SQL — the same raw-SQL injection primitive as text(). They live on
# select()'s RESULT (and are reachable via a subquery's .element back-ref), so
# the sqlalchemy-root allowlist can't see them (a Call result's root is None);
# they must be blocked by name regardless of root. No SQL function shares these
# names, so — unlike _FORMAT_METHODS — there is no func.* exemption.
# argument_for splices one into statements still to come: it sets a default for
# every table that the process creates from then on.
_RAW_SQL_METHODS = frozenset({'prefix_with', 'suffix_with', 'with_hint', 'with_statement_hint', 'argument_for'})
#: Methods that change an object in place. A supplied column leads to the step's own query, so with one of these an
#: expression could write SQL into that query and still evaluate to something harmless.
_CHANGING_METHODS = frozenset({
    'add', 'append', 'clear', 'difference_update', 'discard', 'extend', 'insert', 'intersection_update', 'pop', 'popitem',
    'remove', 'reverse', 'setdefault', 'sort', 'symmetric_difference_update', 'update',
    'append_column', 'append_constraint', 'append_foreign_key', 'add_is_dependent_on', 'to_metadata', 'tometadata',
})

_FUNCTION_GENERATOR = type(sqlalchemy.func)
#: What `func.<name>` finds on the generator itself instead of building a SQL function of that name.
_FUNCTION_GENERATOR_ATTRS = frozenset(name for name in dir(_FUNCTION_GENERATOR()) if not name.startswith('__'))


def _attr_off_func(node):
    """True when the attribute is accessed directly off the ``func`` name."""
    return isinstance(node.value, ast.Name) and node.value.id == 'func'


# Comparisons that produce a plain Python bool rather than a SQL clause, so
# wrapping them in `not` yields a constant instead of a SQL NOT. `==`/`!=` go
# through BinaryExpression.__bool__ (an id()-based special case); `is`/`is not`
# are Python identity; `in`/`not in` go through tuple.__contains__, which
# bool()s the per-element `==`. Value is the operator that builds real SQL.
_NEGATED_COMPARISON_HINTS = {
    ast.Eq: '`a != b` (or `~(a == b)` for an explicit SQL NOT)',
    ast.NotEq: '`a == b`',
    ast.Is: '`a.is_not(None)`',
    ast.IsNot: '`a.is_(None)`',
    ast.In: '`a.notin_([...])`',
    ast.NotIn: '`a.in_([...])`',
}

# A compound operand (`not (a == 1 or b == 2)`) collapses just as silently, but
# the per-op steers don't apply — the whole clause has to be rebuilt from SQL
# combinators. `~(a == 1 or b == 2)` does NOT work: the inner Python `or`
# collapses before `~` runs, so steer to not_() over an explicit and_()/or_().
_NEGATED_COMPOUND_HINT = (
    '`not_(and_(...))` / `not_(or_(...))` to build an explicit SQL NOT over the '
    'whole clause (a plain `not (... or ...)` collapses before the NOT applies)'
)

# The comparison is reached through a wrapper (a builtin call, an index, a
# concat) that turns it into a plain Python value, so no per-operator steer is
# meaningful — point at the SQL-NOT combinators over whatever clause was meant.
_NEGATED_WRAPPED_HINT = (
    '`not_(...)` / `~(...)` over the SQL clause you meant to negate — the `not` '
    'here collapses it to a Python value instead of building a SQL NOT'
)


def _is_static_constant(node, safe_dict=None):
    """True when a node evaluates to a pure Python value with no SQL clause.

    Literals, literal collections, and arithmetic over them — plus a call to
    one of the sandbox's pure builtins (`_SAFE_BUILTINS`) whose arguments are
    themselves static constants. Such a call operates only on literals, so it
    cannot return a Column/clause; `sum([table.a])` or `func.lower(col)` fail
    the recursion because a column reference is an Attribute/Name, never a
    constant. This is what keeps a comparison of pure constants (`not ('ABC' ==
    'CORP')`, `not (len('abc') == 3)`) out of the negated-collapse rejection
    without exempting anything that touches a column.

    A builtin name shadowed in ``safe_dict`` (an alias/extra_key literally
    named `sum`/`len`/…) is NOT treated as pure — eval() resolves the global
    before `__builtins__`, so the call hits the shadowing object, not the
    builtin.
    """
    if isinstance(node, ast.Constant):
        return True
    if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        return all(_is_static_constant(elt, safe_dict) for elt in node.elts)
    if isinstance(node, ast.UnaryOp):
        return _is_static_constant(node.operand, safe_dict)
    if isinstance(node, ast.BinOp):
        return (_is_static_constant(node.left, safe_dict)
                and _is_static_constant(node.right, safe_dict))
    if isinstance(node, ast.BoolOp):
        return all(_is_static_constant(value, safe_dict) for value in node.values)
    if isinstance(node, ast.Call):
        return (
            isinstance(node.func, ast.Name)
            and node.func.id in _SAFE_BUILTINS
            and node.func.id not in (safe_dict or {})
            and not node.keywords
            and all(_is_static_constant(arg, safe_dict) for arg in node.args)
        )
    return False


def _comparison_collapses(compare, safe_dict=None):
    """True when `not (<compare>)` would silently collapse to a constant.

    Its first operator must be one of the bool()-returning kinds (only op1
    matters — a chained comparison expands to `(a op1 b) and (b op2 c)` and
    `and` bool()s the left side, so `not (a < b == c)` raises loudly at `<`
    and is left alone), AND at least one operand must not be a pure constant
    (a comparison of literals is correct Python, drops no column, and must not
    be rejected — sc-23186).
    """
    if type(compare.ops[0]) not in _NEGATED_COMPARISON_HINTS:
        return False
    operands = [compare.left, *compare.comparators]
    return not all(_is_static_constant(operand, safe_dict) for operand in operands)


def _boolness_bearing_comparisons(operand, safe_dict=None):
    """Comparisons whose collapse the enclosing `not` would carry to its bool(),
    plus whether an `and`/`or` joins them and whether a wrapper sits in between.

    Descends the operand with these boundaries:

    * A ``Compare`` is recorded but not descended into — its own operands are
      evaluated to values *before* the comparison, so a `BoolOp`/`Call` inside
      a comparator (`table.a == (1 and 2)`) neither adds a comparison nor makes
      the negation compound.
    * A ``Call`` to a pure-Python builtin (`_SAFE_BUILTINS`, unless shadowed in
      ``safe_dict``) is transparent — `bool`/`str`/`len`/`min`/… hand back a
      plain Python value, so a comparison in their args or keywords still
      collapses. Descend into both. Any OTHER call — the clause builders
      `case(...)`/`func.*(...)`/`.in_(...)` — is a leaf: it builds a fresh SQL
      clause whose bool() raises loudly, so `not <that call>` is left to raise.
    * `and`/`or` (recorded via ``saw_boolop``) and a nested `not` pass their
      operand through directly. Anything else — indexing/concatenating a literal
      collection (`(a == 1, b == 2)[0]`), a builtin call, etc. — is a *wrapper*
      (``saw_wrapper``): the comparison still collapses, but through a shape for
      which a per-operator steer would be misleading.

    Returns (comparisons, saw_boolop, saw_wrapper).
    """
    comparisons = []
    saw_boolop = False
    saw_wrapper = False

    def visit(node):
        nonlocal saw_boolop, saw_wrapper
        if isinstance(node, ast.Compare):
            comparisons.append(node)
            return
        if isinstance(node, ast.Call):
            name = node.func.id if isinstance(node.func, ast.Name) else None
            if name in _SAFE_BUILTINS and name not in (safe_dict or {}):
                saw_wrapper = True
                for child in (*node.args, *(kw.value for kw in node.keywords)):
                    visit(child)
            return
        if isinstance(node, ast.BoolOp):
            saw_boolop = True
            for value in node.values:
                visit(value)
            return
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            visit(node.operand)
            return
        saw_wrapper = True
        for child in ast.iter_child_nodes(node):
            visit(child)

    visit(operand)
    return comparisons, saw_boolop, saw_wrapper


def _negated_comparison_hint(node, safe_dict=None):
    """For a silently-collapsing `not (...)`, the steer to give; None otherwise.

    A bare comparison gets the specific per-op steer; comparisons joined by
    `and`/`or` get the compound steer; a comparison reached through a wrapper
    (a builtin call, an index) gets the generic not_()/~() steer, since neither
    a per-op nor an and_/or_ replacement describes what to write there.
    """
    if not (isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not)):
        return None
    comparisons, saw_boolop, saw_wrapper = _boolness_bearing_comparisons(node.operand, safe_dict)
    collapsing = [c for c in comparisons if _comparison_collapses(c, safe_dict)]
    if not collapsing:
        return None
    if saw_wrapper:
        return _NEGATED_WRAPPED_HINT
    if saw_boolop:
        return _NEGATED_COMPOUND_HINT
    return _NEGATED_COMPARISON_HINTS[type(collapsing[0].ops[0])]


def _attr_is_column(node, underscore_columns):
    """True when the attribute names a real column off a table alias.

    Only ``<alias>.<name>`` is accepted — a chain like ``table.a._impl`` has a
    non-Name value and stays blocked.
    """
    return (
        isinstance(node.value, ast.Name)
        and node.attr in underscore_columns.get(node.value.id, ())
    )


def _attr_root_name(node):
    """Walk an attribute chain to its root ast.Name id, or None."""
    while isinstance(node, ast.Attribute):
        node = node.value
    if isinstance(node, ast.Name):
        return node.id
    return None


def _underscore_columns_by_alias(safe_dict):
    """Map each table alias in the eval context to its underscore-led columns.

    A column may legitimately be named `_MajorAccountFlag` (sc-23186), and
    `table._MajorAccountFlag` is how the UI writes it. Blanket-blocking
    underscore attrs broke those steps, so the guard needs to know which
    underscore names are real columns rather than SQLAlchemy internals.

    The identity check is what keeps this from re-opening the escape it is
    relaxing: a column named after a ColumnCollection internal (`_index`,
    `_all_columns`, ...) does NOT shadow it — attribute access still returns
    the internal — so such a name is left blocked and stays reachable only
    through `get_column(table, '_index')`, which cannot return internals.
    """
    def exposed_columns(collection):
        names = set()
        for name in collection.keys():
            if not (isinstance(name, str) and name.startswith('_')):
                continue
            if name.startswith('__'):
                continue  # Never exempt a dunder, whatever it resolves to.
            if getattr(collection, name, None) is collection[name]:
                names.add(name)
        return names

    return {
        key: exposed_columns(val)
        for key, val in (safe_dict or {}).items()
        if isinstance(val, sqlalchemy.sql.base.ColumnCollection)
    }


def _supplies_columns(safe_dict: dict[str, Any] | None) -> bool:
    """Whether an expression is evaluated over the columns of a query. The pandas steps of plaid check theirs here too, and
    supply frames, whose `add` and `pop` change no query. Without a context to look in, it may be."""
    return safe_dict is None or any(isinstance(value, sqlalchemy.sql.base.ColumnCollection) for value in safe_dict.values())


def _assert_safe_expression(source, safe_dict=None):
    """Reject a Python expression string that could escape the eval sandbox.

    Runs on the post-variable-substitution source (exactly what gets eval'd).
    A SyntaxError is left for compile() to report with the normal user-facing
    message — this guard only vetoes *parseable* code that is unsafe.

    ``safe_dict`` is the eval context the source will run against; it is used
    only to recognise underscore-led *column* names. Omitting it falls back to
    blocking every underscore attr — safe, but it will reject an expression
    over a legitimately underscore-named column.
    """
    # Built lazily on the first underscore-led attribute — deriving the per-alias
    # column map (a getattr identity probe per underscore column) is wasted work
    # on the common expression that has no underscore attribute at all.
    underscore_columns = None

    def is_underscore_column(attr_node):
        nonlocal underscore_columns
        if underscore_columns is None:
            underscore_columns = _underscore_columns_by_alias(safe_dict)
        return _attr_is_column(attr_node, underscore_columns)

    try:
        tree = ast.parse(source, mode='eval')
    except SyntaxError:
        return

    for node in ast.walk(tree):
        negated_hint = _negated_comparison_hint(node, safe_dict)
        if negated_hint:
            # `not (<comparison>)` where the comparison returns a plain Python
            # bool rather than a SQL clause: the branch collapses to a constant
            # (`CASE WHEN true THEN ...`) and the comparison never reaches the
            # query. Every *other* `not` shape raises "Boolean value of this
            # clause is not defined" — loud and safe — so the guard leaves it
            # alone. NB the same silent collapse also afflicts a bare `a == 1
            # and b == 2` / `in (...)`, which this guard does NOT touch: those
            # shipped for years (ast.Not did not), so tightening them is a
            # behaviour change tracked separately (sc-23189), not part of this
            # regression fix. Reject only what restoring ast.Not newly reopened.
            raise SQLExpressionError(
                'Error in expression:\n    {}\n'
                '`not (...)` around a comparison does not build a SQL NOT — on '
                'a column it collapses to a constant and drops the comparison '
                'from the query. Use {}.'.format(source, negated_hint)
            )
        if type(node) not in _ALLOWED_NODES:
            raise SQLExpressionError(
                'Error in expression:\n    {}\n{} is not permitted in an expression.'.format(
                    source, type(node).__name__
                )
            )
        if isinstance(node, ast.Name) and node.id.startswith('__'):
            raise SQLExpressionError(
                'Error in expression:\n    {}\nReference to {!r} is not permitted.'.format(
                    source, node.id
                )
            )
        if isinstance(node, ast.keyword) and (node.arg is None or node.arg.startswith('_')):
            raise SQLExpressionError(
                'Error in expression:\n    {}\nKeyword argument {!r} is not permitted.'.format(
                    source, node.arg or '**'
                )
            )
        if isinstance(node, ast.Attribute):
            is_generator_attr = node.attr in _FUNCTION_GENERATOR_ATTRS and _attr_root_name(node) in ('func', None)
            # Underscore attrs are the escape vector (__class__, __globals__,
            # _impl, ...); allow only a single-underscore SQL function off func
            # (Databend func._if) or a real underscore-led column off a table
            # alias (sc-23186). Dunders stay blocked either way — a column
            # named `__x` is reachable via get_column(table, '__x').
            if is_generator_attr or node.attr.startswith('_') and not (
                not node.attr.startswith('__')
                and (_attr_off_func(node) or is_underscore_column(node))
            ):
                raise SQLExpressionError(
                    'Error in expression:\n    {}\nAccess to attribute {!r} is not permitted.'.format(
                        source, node.attr
                    )
                )
            # str.format/format_map do attribute lookups from inside the format
            # string at runtime, past every static check; func.format is a real
            # SQL function.
            if node.attr in _FORMAT_METHODS and not _attr_off_func(node):
                raise SQLExpressionError(
                    'Error in expression:\n    {}\nAccess to attribute {!r} is not permitted.'.format(
                        source, node.attr
                    )
                )
            # Raw-SQL splice methods off a select() result / subquery .element
            # back-ref reach past the sqlalchemy-root allowlist (result root is
            # None); block by name unconditionally.
            if node.attr in _RAW_SQL_METHODS:
                raise SQLExpressionError(
                    'Error in expression:\n    {}\nAccess to attribute {!r} is not permitted.'.format(
                        source, node.attr
                    )
                )
            # Directly off a name it is a column (`table.sort`), and off func a
            # SQL function; the collection behind `table` refuses changes itself.
            if (node.attr in _CHANGING_METHODS and not isinstance(node.value, ast.Name)
                    and _attr_root_name(node) != 'func' and _supplies_columns(safe_dict)):
                raise SQLExpressionError(
                    f'Error in expression:\n    {source}\nAccess to attribute {node.attr!r} is not permitted.')
            # A sqlalchemy-rooted chain otherwise reaches os/subprocess via
            # non-underscore re-exports (sqlalchemy.log.logging.os) or raw SQL
            # (sqlalchemy.text).
            if _attr_root_name(node) == 'sqlalchemy' and node.attr not in _ALLOWED_SQLALCHEMY_ATTRS:
                raise SQLExpressionError(
                    'Error in expression:\n    {}\nAccess to attribute {!r} is not permitted.'.format(
                        source, node.attr
                    )
                )


filter_nulls = curry(valfilter, lambda v: v is not None)

_QUOTED = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*"|`(?:[^`]|``)*`""")
#: What is left of a quote that is not closed, or a `$$` or `$tag$` quote, once `_QUOTED` text is taken out.
_UNREADABLE_QUOTING = re.compile(r"""['"`]|(?<![\w$])\$\w*\$""")
_FROM_BEFORE_A_VALUE = re.compile(
    r'\b((?:extract|trim|substring|overlay)\s*\([^()]*[^()\s]|is\s+(?:not\s+)?distinct)\s+from\b', re.IGNORECASE)
_STATEMENT_WORDS = re.compile(
    r'\b(?:select|from|union|intersect|except|insert|update|delete|drop|create|alter|merge|with|values|into|join|table)\b',
    re.IGNORECASE)
_CUSTOM_OPERATOR = re.compile(r'[!%&*+:?\-/<=>@^|~]{1,4}|[A-Za-z]+(?: [A-Za-z]+){0,3}')
#: A number or a single name, which is all that a type's length, precision, scale or collation can be. A collation such as
#: `en-US-x-icu` has hyphens in it, but never two together, which would start a comment.
_PLAIN_TYPE_PARAMETER = re.compile(r'\w+(?:[.@-]\w+)*', re.ASCII)
#: What SQLAlchemy keeps on a type for itself; no SQL is written from it.
_TYPE_BOOKKEEPING = frozenset({'dispatch', 'comparator_factory'})


def _holds_a_statement(sql: str) -> bool:
    """Whether SQL, its quoted text already taken out, has a word of a statement, a separator or a comment. A FROM that comes
    before a value, as in `EXTRACT(YEAR FROM x)`, is not one; what follows it still counts."""
    return any(mark in sql for mark in (';', '--', '/*', '#')) or (
        _STATEMENT_WORDS.search(_FROM_BEFORE_A_VALUE.sub(r'\1 ', sql)) is not None)


class _SuppliedColumns:
    """The columns an eval context gives an expression, with the tables they are columns of and the queries those tables
    stand for. The step built them, not the author of the expression, so they are not checked."""

    def __init__(self, context: dict[str, Any]) -> None:
        self._collections = [value for value in context.values() if isinstance(value, sqlalchemy.sql.base.ColumnCollection)]

    @cached_property
    def _source_ids(self) -> set[int]:
        """The tables and their queries. An alias of a CTE is another CTE of the same query, and not an alias of the first."""
        tables = [column.table for columns in self._collections for column in columns
                  if isinstance(getattr(column, 'table', None), sqlalchemy.FromClause)]
        queries = [table.element for table in tables if isinstance(table, sqlalchemy.sql.selectable.AliasedReturnsRows)]
        return {id(source) for source in (*tables, *queries)}

    def __contains__(self, element: sqlalchemy.sql.ClauseElement) -> bool:
        if isinstance(element, sqlalchemy.ColumnElement):
            return any(columns.contains_column(element) for columns in self._collections)
        return id(element) in self._source_ids


def _sql_within(value: object) -> Iterator[sqlalchemy.sql.ClauseElement]:
    value = sf.sql_it_stands_for(value)
    if isinstance(value, sqlalchemy.sql.ClauseElement):
        yield value
    elif isinstance(value, (tuple, list, set, frozenset, dict)):
        for item in (*value, *value.values()) if isinstance(value, dict) else value:
            yield from _sql_within(item)


def _elements_added_by(result: sqlalchemy.sql.ClauseElement, supplied: _SuppliedColumns) -> Iterator[sqlalchemy.sql.ClauseElement]:
    """Every element an expression adds to the query, stopping at what it was supplied with.

    `visitors.iterate` takes a column for a leaf, but the subquery, CTE or function it is a column of is written into
    the FROM, and an element may be written from SQL that it holds and does not count among its children. So this goes on
    to everything an element holds. `visited` holds the elements themselves because one that was freed could give its id
    to the next.
    """
    visited = {}
    waiting = [result]
    while waiting:
        element = waiting.pop()
        if id(element) in visited or element in supplied:
            continue
        visited[id(element)] = element
        yield element
        waiting.extend(element.get_children())
        waiting.extend(_sql_within(vars(element)))


def _literal_column_reason(element: sqlalchemy.sql.ClauseElement) -> str | None:
    if not (isinstance(element, sqlalchemy.sql.elements.ColumnClause) and element.is_literal):
        return None
    text = str(element.name)
    unquoted = _QUOTED.sub(' ? ', text)
    if _UNREADABLE_QUOTING.search(unquoted) or re.search(r"""\\['"`]""", text):
        return (f'literal_column({text!r}) has quotes that cannot be checked. Close each one, write a quote '
                'inside quoted text as two, and do not put a backslash before a quote or use $$ or $tag$.')
    if _holds_a_statement(unquoted):
        return f'literal_column({text!r}) may not contain a statement or subquery.'
    return None


def _operator_reason(element: sqlalchemy.sql.ClauseElement) -> str | None:
    opstring = getattr(getattr(element, 'operator', None), 'opstring', None)
    if opstring is not None and (
            not _CUSTOM_OPERATOR.fullmatch(opstring) or _holds_a_statement(opstring)
            or {w.lower() for w in opstring.split()} & {'or', 'xor'}):
        return f'operator {opstring!r} is not permitted.'
    return None


def _sources_of(element: sqlalchemy.sql.ClauseElement) -> list[object]:
    """What an element was told to take rows from: the `select_from` and `join` of a SELECT, the sides of a join, or what
    an alias stands for.

    `Select.get_final_froms` is public and gives the first of these, but by compiling the query for no dialect in
    particular, and an expression need only compile for the engine it runs on."""
    if isinstance(element, sqlalchemy.Select):
        return [*element._from_obj, *(side for target, _, left, _ in element._setup_joins for side in (target, left))]
    if isinstance(element, sqlalchemy.Join):
        return [element.left, element.right]
    if isinstance(element, sqlalchemy.sql.selectable.AliasedReturnsRows):
        return [element.element]
    return []


def _outside_source_reason(element: sqlalchemy.sql.ClauseElement) -> str | None:
    """Why an element that reads or writes rows outside the step's own tables is refused. No string has to name the
    table: `table.a.table.to_metadata(..., schema=..., name=...)` is any table in the warehouse."""
    if isinstance(element, sqlalchemy.sql.dml.UpdateBase):
        return 'An expression may not insert, update or delete rows.'
    if isinstance(element, sqlalchemy.TableClause):
        return f"An expression may only read this step's tables, and {element.name!r} is not one of them."
    if any(isinstance(source, sqlalchemy.sql.functions.FunctionElement) for source in _sources_of(element)):
        return "An expression may only read this step's tables, not the rows a function returns."
    return None


def _types_within(value_type: sqlalchemy.types.TypeEngine) -> Iterator[sqlalchemy.types.TypeEngine]:
    """A type, and any type inside it or standing in for it on one engine."""
    yield value_type
    for held in (*vars(value_type).values(), *value_type._variant_mapping.values()):
        if isinstance(held, sqlalchemy.types.TypeEngine):
            yield from _types_within(held)


def _type_parameters(value_type: sqlalchemy.types.TypeEngine) -> Iterator[object]:
    """The parameters of a type and of the types within it."""
    for each_type in _types_within(value_type):
        yield from (value for name, value in vars(each_type).items() if not (
            name.startswith('_') or name in _TYPE_BOOKKEEPING or isinstance(value, sqlalchemy.types.TypeEngine)))


def _is_plain_type_parameter(parameter: object) -> bool:
    return parameter is None or isinstance(parameter, (int, float)) or (
        isinstance(parameter, str) and _PLAIN_TYPE_PARAMETER.fullmatch(parameter) is not None)


def _type_reason(element: sqlalchemy.sql.ClauseElement) -> str | None:
    """Why an element is refused for its type or collation. A CAST writes the parameters of a type into SQL as they are, so
    `String('10)) || ...')` would close the CAST and go on."""
    parameters = [element.collation] if isinstance(element, sqlalchemy.sql.elements.CollationClause) else []
    value_type = getattr(element, 'type', None)
    if isinstance(value_type, sqlalchemy.types.TypeEngine):
        parameters.extend(_type_parameters(value_type))
    for parameter in parameters:
        if not _is_plain_type_parameter(parameter):
            return f'{str(parameter)!r} is not a length, precision, scale or collation. Give a number or a single name.'
    return None


def _is_date(value_type: sqlalchemy.types.TypeEngine) -> bool:
    return issubclass(value_type._type_affinity, sqlalchemy.Date)


def _dates_written(value: object, value_type: sqlalchemy.types.TypeEngine) -> list[object]:
    """What is written as a date for a value of this type: the value, or each item of an array of dates. A list where one
    date belongs is written as the text of that list, quotes and all, so it is not taken apart."""
    if any(map(_is_date, (value_type, *value_type._variant_mapping.values()))):
        return [value]
    if any(map(_is_date, _types_within(value_type))):
        return list(value) if isinstance(value, (tuple, list)) else [value]
    return []


def _date_reason(value: object, value_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine]) -> str | None:
    """Why a value is refused as a date. When a query is written out with its values in it, as an export is, StarRocks has the
    text of a date between quotes that the text itself can close."""
    for text in map(str, _dates_written(value, sqlalchemy.types.to_instance(value_type))):
        if "'" in text or '\\' in text:
            return f'The date {text!r} may not contain a quote or a backslash.'
    return None


def _bound_value_reason(element: sqlalchemy.sql.ClauseElement) -> str | None:
    """Why a bound value is refused. SQLAlchemy writes the value in a `type_coerce` as the type it is coerced to."""
    if isinstance(element, sqlalchemy.TypeCoerce):
        element = element.typed_expression
    if not isinstance(element, sqlalchemy.BindParameter):
        return None
    values = element.effective_value if element.expanding else [element.effective_value]
    return next(filter(None, (_date_reason(value, element.type) for value in values)), None)


def _raw_sql_reason(
    result: object, context: dict[str, Any],
    value_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine] | None = None,
) -> str | None:
    """Why an evaluated expression is refused for the SQL it writes, when it is: `_assert_safe_expression` checks names,
    never the strings handed to them or the tables reached through them. The text of a `literal_column` or `.op()` is
    searched for words and not parsed. `context` is what the expression was evaluated with, and `value_type` the type the
    caller binds a bare result as. A bound value with no type of its own is given that type too, when an UPDATE is written."""
    result = sf.sql_it_stands_for(result)
    if isinstance(result, sqlalchemy.BindParameter) and result.type._isnull:
        result = result.effective_value
    if not isinstance(result, sqlalchemy.sql.ClauseElement):
        return None if value_type is None else _date_reason(result, value_type)
    supplied = _SuppliedColumns(context)
    for element in _elements_added_by(result, supplied):
        reason = (_literal_column_reason(element) or _operator_reason(element) or _outside_source_reason(element)
                  or _type_reason(element) or _bound_value_reason(element))
        if reason:
            return reason
    return None


def _one_value_of(sequence: tuple | list, value_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine] | None) -> bool:
    """Whether a tuple or list is a single value of `value_type`: of a JSON or ARRAY type, read by affinity so that a
    TypeDecorator such as PlaidJSON answers for its impl, or of plaid's vector, an ARRAY whose StarRocks affinity is
    neither. Not when it holds a column or other SQL, which none of them can serialise."""
    if value_type is None:
        return False
    value_type = sqlalchemy.types.to_instance(value_type)
    return (
        (isinstance(value_type, PlaidVector) or issubclass(value_type._type_affinity, (sqlalchemy.ARRAY, sqlalchemy.JSON)))
        and not any(isinstance(item, sqlalchemy.sql.ClauseElement) for item in sequence)
    )


def _binds_several_values(node: sqlalchemy.sql.ClauseElement) -> bool:
    return (
        isinstance(node, sqlalchemy.sql.elements.BindParameter)
        and isinstance(node.value, (tuple, list))
        and not node.expanding
        and not _one_value_of(node.value, node.type)
    )


def several_values_reason(result: object, value_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine] | None = None) -> str | None:
    """Why an evaluated expression is not a single SQL value, when it is, or passes, a tuple or list.

    SQLAlchemy binds the whole sequence as one parameter, which each driver renders its own way; Databend's raises
    only at execution, after the step has emptied its target. A one-element tuple that some drivers happen to read
    as its value is refused with the rest, so an expression means the same on every warehouse. `in_` expands its
    list, and a bind typed JSON, ARRAY or vector is one value by declaration, whether or not a given driver can bind
    it. `value_type` is the type the caller binds a bare result as, such as its target column's.
    """
    if isinstance(result, (tuple, list)) and _one_value_of(result, value_type):
        return None
    if isinstance(result, tuple):
        return ('This expression is a list of values, but a column or filter needs a single value. '
                'Remove any trailing comma, or any comma that is not inside brackets.')
    if isinstance(result, list):
        return ('This expression is a list of values, but a column or filter needs a single value. Square brackets '
                'make a list; to match a column against any of several values, use .in_([...]) on the column.')
    result = sf.sql_it_stands_for(result)
    if not isinstance(result, sqlalchemy.sql.ClauseElement):
        return None
    for node in visitors.iterate(result):
        if (isinstance(node, sqlalchemy.sql.elements.BinaryExpression) and node.operator in (operators.eq, operators.ne)
                and _binds_several_values(node.right)):
            return ('Part of this expression compares with a list of values, but a comparison takes a single value. '
                    'To match any of several values, use .in_([...]) in place of ==, or .not_in([...]) in place of !=.')
        if _binds_several_values(node):
            return ('Part of this expression is a list of values where a single value is needed. Check the brackets '
                    'and commas around each value it passes to a function.')
    return None


def eval_expression(expression: str, variables: dict | None, tables: list[sqlalchemy.Table], extra_keys: dict | None = None, disable_variables: bool = False, table_numbering_start: int = 1, tables_by_alias: dict | None = None, *, value_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine] | None = None) -> Any:
    """`value_type` is the type a bare result is bound as, where the caller binds it as a value, as a target column's
    cast and an update's column do; see `several_values_reason`."""
    safe_dict = get_safe_dict(tables, extra_keys, table_numbering_start=table_numbering_start, tables_by_alias=tables_by_alias)

    try:
        expression_with_variables = apply_variables(expression, variables)
    except Exception:
        if disable_variables:
            expression_with_variables = expression
        else:
            raise

    _assert_safe_expression(expression_with_variables, safe_dict)
    compiled_expression = compile(expression_with_variables, '<string>', 'eval')

    try:
        result = eval(compiled_expression, safe_dict)
    except Exception as e:
        message = str(e)
        raise SQLExpressionError(
            'Error in expression:\n'
            + '    {}\n'.format(expression)
            + message
        )
    if reason := _raw_sql_reason(result, safe_dict, value_type) or several_values_reason(result, value_type):
        raise SQLExpressionError(f'Error in expression:\n    {expression}\n{reason}')
    return result


def on_clause(table_a: sqlalchemy.Table, table_b: sqlalchemy.Table, join_map: list[dict], special_null_handling: bool = False):
    """ Given two analyze tables, and a map of join keys with the structure:
    [{'a_column': COLUMN_NAME, 'b_column: COLUMN_NAME}...]
    returns a sqlalchemy clause filtering on those join keys, suitable for
    passing to sqlalchemy.join

    If special_null_handling is set to True, it will generate a clause suitable
    for a WHERE clause, so that it can be used in an anti-join subquery for
    example. Specifically, it will have extra checks to join on null columns.

    Example:

        join_query = select_query.select_from(sqlalchemy.join(
            table_a, table_b,
            on_clause(table_a, table_b, self.config['join_map'])
        ))

    """

    def column_a(jm):
        return next((c for c in table_a.columns if c.name == jm['a_column']), getattr(table_a.columns, jm['a_column']))

    def column_b(jm):
        return next((c for c in table_b.columns if c.name == jm['b_column']), getattr(table_b.columns, jm['b_column']))

    def column_a_equals_column_b(jm):
        return column_a(jm) == column_b(jm)

    def both_columns_null(jm):
        return sqlalchemy.and_(
            column_a(jm).is_(None),
            column_b(jm).is_(None),
        )

    def my_or(lst):
        # Calls sqlalchemy.or_ on a single argument list instead of an *args list
        return sqlalchemy.or_(*lst)

    if special_null_handling:
        column_join_expression = compose(my_or, juxt(
            column_a_equals_column_b,
            both_columns_null,
        ))
    else:
        column_join_expression = column_a_equals_column_b

    return sqlalchemy.and_(*[
        column_join_expression(jm)
        for jm in join_map
    ])


def get_column_table(
    source_tables: list[sqlalchemy.Table],
    target_column_config: dict,
    source_column_configs: list[list[dict]],
    table_numbering_start: int = 1,
    *,
    tables_by_alias: dict | None = None,
):
    """Find the source table associated with a column.

    Precedence:
        1. `source_alias` in target_column_config → look up in `tables_by_alias`.
           Requires `tables_by_alias` to be passed; raises if alias not found.
        2. Legacy `source_table: 'table1'|'table2'` AND len(source_tables) == 2 → positional.
           Rejected when len(source_tables) > 2 (use source_alias instead).
        3. `source_name` matches `tableN.col` → positional (existing behavior).
        4. Name-intersect fallback: search source_column_configs. For len(source_tables) > 2,
           rejects on ambiguity (column name in multiple sources). For len <= 2, returns
           the first match (existing behavior, preserves binary-join backward compat).

    Args:
        tables_by_alias: keyword-only. Required when `source_alias` is used. None by default
            so existing callers (which pass only positional `tables`) keep working unchanged.
    """

    if len(source_tables) == 1:  # Shortcut for most simple cases
        return source_tables[0]

    # Rule 1: explicit source_alias (new for frame_join_multi)
    source_alias = target_column_config.get('source_alias')
    if source_alias:
        if tables_by_alias is None:
            raise SQLExpressionError(
                f"target_column references source_alias={source_alias!r} but tables_by_alias was not provided"
            )
        if source_alias not in tables_by_alias:
            raise SQLExpressionError(
                f"target_column source_alias={source_alias!r} not found in sources"
            )
        return tables_by_alias[source_alias]

    # Rule 2: legacy source_table for binary joins
    if target_column_config.get('source_table'):
        if len(source_tables) > 2:
            raise SQLExpressionError(
                "source_table='tableN' is only valid for 2-table joins; use source_alias instead"
            )
        if target_column_config['source_table'].lower() in ('table a', 'table1'):
            return source_tables[0]
        if target_column_config['source_table'].lower() in ('table b', 'table2'):
            return source_tables[1]

    source_name = target_column_config.get('source')

    # Rule 3: positional tableN.col reference
    if source_name:
        match = table_dot_column_regex.match(source_name)
        if match:
            if source_name.startswith('table.'):
                return source_tables[0]
            table_number = int(match.groups()[0])
            return source_tables[table_number - table_numbering_start]

    # Rule 4: name-intersect fallback
    matches = []
    for table, columns in zip(source_tables, source_column_configs):
        columnset = {c['source'] for c in columns}
        if source_name in columnset:
            matches.append(table)
    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1 and len(source_tables) > 2:
        raise SQLExpressionError(
            f"Column {source_name!r} exists in multiple sources; set source_alias explicitly"
        )
    if matches:
        # 2 sources, column in both — preserve existing first-match behavior
        return matches[0]

    raise SQLExpressionError(f"Mapped source column {source_name} is not in any source tables.")


def process_fn(sort_type: bool|None, cast_type: type[sqlalchemy.types.TypeEngine]|None, agg_type: str|None, name: str, trim_type: bool|None = False, sort_options: dict|None = None):
    """Returns a function to apply to the source/constant/expression of a target column.
    sort_type, cast_type, and agg_type should be None if that kind of processing is not needed, or the appropriate type if it is.
    cast_type should be a sqlalchemy dtype,
    sort_type should be True (for ascending) or False (for descending),
    agg_type should be a string from the 'agg' param of the column.
    trim_type should be a boolean indicating if a trim should be applied
    sort_options carries the sort extras from _sort_options: 'nulls' ('first'/'last' to place NULLs explicitly) and 'natural' (digit runs compare as numbers)

    Processing will always include applying the label in the param 'name'
    """
    if cast_type:
        cast_fn = curry(sqlalchemy.cast, type_=cast_type)
    else:
        cast_fn = ident

    agg_fn = get_agg_fn(agg_type)  # get_agg_fn returns ident for falsy agg_types

    # python has a thousand ways to express ternary branching (True, False, None), and none of them are quite clear
    if sort_type is True:
        sort_fn = sqlalchemy.asc
    elif sort_type is False:
        sort_fn = sqlalchemy.desc
    else:
        sort_fn = ident
    if sort_type is not None and sort_options:
        if sort_options.get('natural'):
            sort_fn = compose(sort_fn, sqlalchemy.func.natural_sort_key)
        if sort_options.get('nulls'):
            sort_fn = compose(sqlalchemy.nulls_first if sort_options['nulls'] == 'first' else sqlalchemy.nulls_last, sort_fn)

    def label_fn(expr: sqlalchemy.ColumnElement):
        return expr.label(name)

    if trim_type:
        def trim_fn(expr: sqlalchemy.ColumnElement):
            return sqlalchemy.func.rtrim(sqlalchemy.func.rtrim(expr, '0'), '.')
    else:
        trim_fn = ident # type: ignore

    return compose(label_fn, sort_fn, trim_fn, cast_fn, agg_fn)


def has_constant(column_config: dict) -> bool:
    """Whether `get_from_clause` builds this target column from its constant. `0` and `False` are
    constants; `None` and `''` are none."""
    constant = column_config.get('constant')
    return constant is not None and constant != ''


_BOOLEAN_CONSTANTS = {'true': True, 'false': False}


def _constant_literal(
    constant: str | int | float | bool, column_type: sqlalchemy.types.TypeEngine | type[sqlalchemy.types.TypeEngine] | None,
    column_name: str, variables: dict | None, disable_variables: bool = False,
) -> sqlalchemy.BindParameter:
    """A target column's constant, bound so that it renders as a parameter and with `literal_binds`.

    Only a string has variables applied. It is bound as the column's type, except that a boolean column takes only
    `true` or `false`, bound as that boolean, and a date, timestamp or time stays text, which most dialects cannot render
    as a literal of those types. An interval keeps its type, because StarRocks and Snowflake store one as a datetime, which its text
    is not.
    """
    if not isinstance(constant, str):
        return sqlalchemy.literal(constant)
    text = constant if disable_variables else apply_variables(constant, variables)
    affinity = sqlalchemy.types.to_instance(column_type)._type_affinity
    if issubclass(affinity, (sqlalchemy.Date, sqlalchemy.DateTime, sqlalchemy.Time)):
        return sqlalchemy.literal(text)
    if not issubclass(affinity, sqlalchemy.Boolean):
        return sqlalchemy.literal(text, type_=column_type)
    boolean = _BOOLEAN_CONSTANTS.get(text.strip().lower())
    if boolean is None:
        raise SQLExpressionError(
            f'The constant for boolean column {column_name!r} must be true or false, but it is {text!r}.')
    return sqlalchemy.literal(boolean)


def constant_from_clause(
    constant: str | int | float | bool, sort_type: bool | None, cast_type: type[sqlalchemy.types.TypeEngine] | None,
    name: str, variables: dict | None = None, disable_variables: bool = False, trim_zeroes: bool = False,
    sort_options: dict | None = None,
) -> sqlalchemy.Label:
    """Get a representation of a target column based on a constant. See process_fn & get_from_clause for explanation of arguments"""
    const = _constant_literal(constant, cast_type, name, variables, disable_variables)

    # never aggregate
    return process_fn(sort_type, cast_type, None, name, trim_zeroes, sort_options)(const)

# TODO: write tests, though TestGetFromClause already covers this
def expression_from_clause(expression: str, tables: list[sqlalchemy.Table], sort_type: bool|None, cast_type: type[sqlalchemy.types.TypeEngine]|None, agg_type: str|None, name: str, variables: dict = None, disable_variables: bool = False, table_numbering_start: int = 1, trim_zeroes: bool = False, *, tables_by_alias: dict | None = None, sort_options: dict | None = None):
    """Get a representation of a target column based on an expression. See process_fn & get_from_clause for explanation of arguments"""
    expr = eval_expression(
        expression.strip(),
        variables,
        tables,
        disable_variables=disable_variables,
        table_numbering_start=table_numbering_start,
        tables_by_alias=tables_by_alias,
        value_type=cast_type,
    )
    # An expression that evaluates to Python None -- an Alteryx Null(), an empty
    # formula, or a bare null/NULL/Null, all of which get_safe_dict maps to None
    # -- means SQL NULL. Bare None is not a SQL clause though: left alone it
    # either gets implicitly wrapped into an unlabelled CAST(NULL) or reaches
    # SQLAlchemy as None and fails opaquely (an AttributeError in the INSERT
    # from_select column scan, or on .label when there is no cast_type), naming
    # neither the step nor the column. So substitute an explicit null() --
    # process_fn casts it to the column's dtype -- and log which column and
    # expression it came from. Genuinely unmappable converted formulas are caught
    # fail-closed at convert time; the executor cannot tell one from a deliberate
    # NULL, so it must not fail here.
    if expr is None:
        logger.warning(
            "Target column %r: expression %r evaluated to None; using SQL NULL. "
            "Expected for an intentional Null()/empty formula; otherwise check for an "
            "unmapped converted formula.",
            name, expression,
        )
        expr = sqlalchemy.null()
    return process_fn(sort_type, cast_type, agg_type, name, trim_zeroes, sort_options)(expr)

# TODO: write tests, though TestGetFromClause already covers this
def source_from_clause(source: str, tables: list[sqlalchemy.Table], target_column_config: dict, source_column_configs: list[list[dict]], cast: bool, sort_type: bool|None, cast_type: type[sqlalchemy.types.TypeEngine]|None, agg_type: str|None, name: str, table_numbering_start: int = 1, trim_zeroes: bool = False, *, tables_by_alias: dict | None = None, sort_options: dict | None = None):
    """Get a representation of a target column based on a source column."""
    table = get_column_table(
        tables, target_column_config, source_column_configs,
        table_numbering_start=table_numbering_start,
        tables_by_alias=tables_by_alias,
    )

    if '.' in source:
        source_without_table = source.split('.', 1)[1]
    else:
        source_without_table = source  # a couple extra checks, in an error scenario, but flatter code

    #ADT2021: I'm really not sure whether this should also check the "aggregate" param
    if target_column_config.get('agg') == 'count_null':
        col = None
    elif source in table.columns:
        col = table.columns[source]
    elif source_without_table in table.columns:
        col = table.columns[source_without_table]
    else:
        raise SQLExpressionError(f'Cannot find source column {source} in table {table.name}')

    # cast can be turned off
    resolved_dtype = _target_dtype(
        target_column_config, source_column_configs, tables, table_numbering_start,
        tables_by_alias=tables_by_alias,
    )
    if cast and resolved_dtype != 'largebinary':
        cancellable_cast_type = cast_type
    else:
        cancellable_cast_type = None

    return process_fn(sort_type, cancellable_cast_type, agg_type, name, trim_zeroes, sort_options)(col)


def _sort_ascending(sort_config) -> bool | None:
    """Normalize a column-mapping ``sort`` entry to an ascending flag.

    The UI persists a dict (``{'ascending': bool, 'order': int}``) or null, but
    REST/MCP step saves have written the string enum ``'asc'``/``'desc'``/``'none'``
    (sc-23317). Returns True/False if the column should be sorted, None otherwise.
    """
    if isinstance(sort_config, dict):
        return sort_config.get('ascending')
    return {'asc': True, 'desc': False}.get(sort_config)


def _sort_options(sort_config) -> dict | None:
    """The extras of a ``sort`` dict: ``nulls`` ('first'/'last'; absent is the engine's default) and ``natural`` (digit runs compare as numbers)."""
    if not isinstance(sort_config, dict):
        return None
    options = {}
    if sort_config.get('nulls') in ('first', 'last'):
        options['nulls'] = sort_config['nulls']
    if sort_config.get('natural'):
        options['natural'] = True
    return options or None


def _owning_source_columns(
    target_column_config: dict, source_column_configs: list[list[dict]],
    tables: list[sqlalchemy.Table] | None, table_numbering_start: int,
    *, tables_by_alias: dict | None = None,
) -> list[dict]:
    """The source-column list the emitted column will actually be read from.

    Reuses `get_column_table`'s precedence (`source_alias` → legacy
    `source_table` → positional `tableN.col` → name-intersect) rather than
    re-deriving a weaker one, so the dtype follows the same column the query
    selects. That matters for a name several sources carry: `source_from_clause`
    resolves it to one table regardless, so reading the dtype off a different
    one — or declining to read it at all — is what would produce a mistyped
    cast.

    Falls back to every source's columns when the table can't be resolved.
    `get_column_table` raises on the cases it considers unresolvable, and this
    must never turn a fallback into a raise: `source_from_clause` calls it again
    a moment later and owns that error.
    """
    everything = [sc for scs in source_column_configs or [] for sc in scs or []]
    if not tables or len(tables) < 2:
        return everything
    try:
        table = get_column_table(
            tables, target_column_config, source_column_configs,
            table_numbering_start=table_numbering_start,
            tables_by_alias=tables_by_alias,
        )
    except Exception:  # pylint: disable=broad-except
        return everything
    for candidate, columns in zip(tables, source_column_configs or []):
        if candidate is table:
            return list(columns or [])
    return everything


def _target_dtype(
    target_column_config: dict, source_column_configs: list[list[dict]],
    tables: list[sqlalchemy.Table] | None = None, table_numbering_start: int = 1,
    *, tables_by_alias: dict | None = None,
) -> str:
    """Resolve a target column's dtype, tolerating a missing or null one.

    The join/lookup step forms write ``dtype: null`` for a hand-added output
    column (sc-23460), and `sqlalchemy_from_dtype(None)` raises
    `RegexMapKeyError: 'none'` rather than returning a type — a 500 on save and
    a crashed step at run time. Fall back to the source column's dtype so a
    numeric column isn't silently stringified, then to text, which is what the
    forms' own column default has always been.

    The source is narrowed to the table the query will read from (see
    `_owning_source_columns`) before the name is matched — the configured name
    first, then the name with a table qualifier stripped, so a column genuinely
    named ``a.b`` wins over the ``b`` of a ``table.b`` reading. Only a name that
    survives that narrowing still carrying two different dtypes is treated as
    ambiguous, and falls through to text rather than picking a side: a wrong
    guess yields ``CAST(<text column> AS NUMERIC)``, which the warehouse can
    reject, where casting a numeric column to text cannot.
    """
    dtype = target_column_config.get('dtype')
    if dtype:
        return dtype
    source = target_column_config.get('source')
    if source:
        source_columns = _owning_source_columns(
            target_column_config, source_column_configs, tables,
            table_numbering_start, tables_by_alias=tables_by_alias,
        )
        for name in (source, source.split('.', 1)[-1]):
            candidates = {
                sc['dtype'] for sc in source_columns
                if sc.get('source') == name and sc.get('dtype')
            }
            if len(candidates) == 1:
                return candidates.pop()
            if candidates:
                break
    return 'text'


def resolve_target_dtypes(
    target_columns: list[dict], source_column_configs: list[list[dict]],
    tables: list[sqlalchemy.Table] | None = None, table_numbering_start: int = 1,
    *, tables_by_alias: dict | None = None,
) -> list[dict]:
    """`target_columns` with every missing or null `dtype` filled in.

    A transform declares its target table (`get_table_rep`, then
    `analyze.table.touch`) from the same config the query is built from, and
    the declaring path reads the raw dtype — so an unresolved null raises
    `RegexMapKeyError: 'none'` there, before the query compiles (sc-23870).
    Resolve once; hand the result to both.

    Pass `tables` if you have them. Resolving freezes the answer, so a name
    several sources carry under different dtypes lands on `text` and a later
    call holding the tables will not re-derive it. Returns shallow copies —
    the caller's own configs keep their null.
    """
    if target_columns is None:
        return []
    return [
        column if column.get('dtype') else {
            **column,
            'dtype': _target_dtype(
                column, source_column_configs, tables, table_numbering_start,
                tables_by_alias=tables_by_alias,
            ),
        }
        for column in target_columns
    ]


def get_from_clause(
    tables: list[sqlalchemy.Table], target_column_config: dict, source_column_configs: list[list[dict]], aggregate: bool = False,
    sort: bool = False, variables: dict = None, cast: bool = True, disable_variables: bool = False, table_numbering_start: int = 1,
    sort_columns: list = None, use_row_number_for_serial: bool = True, trim_zeroes: bool = False,
    *, tables_by_alias: dict | None = None,
) -> sqlalchemy.ColumnElement | None:
    """Given info from a config, returns a sqlalchemy expression representing a single target column."""

    expression = target_column_config.get('expression')
    constant = target_column_config.get('constant')
    source = target_column_config.get('source')

    name = target_column_config.get('target')
    dtype = _target_dtype(
        target_column_config, source_column_configs, tables, table_numbering_start,
        tables_by_alias=tables_by_alias,
    )
    cast_type = sqlalchemy_from_dtype(dtype)

    if aggregate:
        agg_type = target_column_config.get('agg')
        # The only per-dtype aggregation decision in the emitter. get_agg_fn dispatches through
        # getattr(sqlalchemy.func, ...) and asks nothing about the column, so a dtype the
        # registry refuses to aggregate otherwise reaches the warehouse as MIN(<array>) or
        # SUM(<array>) and fails there, in a different repo, naming neither the column nor the
        # dtype. See TYPE_AGNOSTIC_AGGS for which tokens are exempt and why.
        if _requires_dtype_semantics(agg_type):
            require_dtype_capability(dtype, 'default_agg', f'aggregating target column {name!r}')
    else:
        agg_type = None

    if sort:
        sort_type = _sort_ascending(target_column_config.get('sort'))
        sort_options = _sort_options(target_column_config.get('sort'))
    else:
        sort_type = None
        sort_options = None

    if has_constant(target_column_config):
        return constant_from_clause(constant, sort_type, cast_type, name, variables, disable_variables, trim_zeroes, sort_options)
    if expression:
        return expression_from_clause(expression, tables, sort_type, cast_type, agg_type, name, variables, disable_variables, table_numbering_start, trim_zeroes, tables_by_alias=tables_by_alias, sort_options=sort_options)
    if source:
        return source_from_clause(source, tables, target_column_config, source_column_configs, cast, sort_type, cast_type, agg_type, name, table_numbering_start, trim_zeroes, tables_by_alias=tables_by_alias, sort_options=sort_options)
    if target_column_config.get('dtype') in {'serial', 'bigserial'}:
        if use_row_number_for_serial:
            return process_fn(sort_type, cast_type, agg_type, name, trim_zeroes, sort_options)(sqlalchemy.func.row_number().over(order_by=sort_columns or []))
        return None

    if target_column_config.get('dtype') in set(MAGIC_COLUMN_MAPPING.keys()):
        if target_column_config.get('dtype') == 'source_table_name':
            # never aggregate
            return process_fn(sort_type, cast_type, None, name, trim_zeroes, sort_options)(sqlalchemy.literal(tables[0].name, type_=cast_type))
        return None

    # If we get here...
    raise SQLExpressionError('Target Column {} needs either a Constant, an Expression or a Source Column!'.format(
        target_column_config.get('target')
    ))


def _requires_dtype_semantics(agg_str) -> bool:
    """Whether this aggregation asks something of the column's type.

    `group` and `dont_group` resolve to identity, and GROUP BY is valid for every type;
    TYPE_AGNOSTIC_AGGS carries the rest of the exemptions and the reasoning. The dtype axis this
    feeds is `default_agg` (None meaning "refuses aggregation"), not `aggregatable`, which means
    only "is this a numeric you can SUM" -- gating MIN/MAX on that would refuse MIN(<text>) and
    MAX(<timestamp>), which are valid SQL and which frame_lookup emits for every non-key column
    of its dedupe subquery.
    """
    return get_agg_fn(agg_str) is not ident and agg_str not in TYPE_AGNOSTIC_AGGS


def get_agg_fn(agg_str):
    """Mapping of aggregation strings to aggregation functions.
       Aggregation strings ending in '_null' will include nulls, but will resolve to the same aggregation name.
    """
    if not agg_str or agg_str in ['group', 'dont_group']:
        return ident

    if agg_str.endswith('_null'):
        return get_agg_fn(agg_str[:-5])

    if agg_str == 'count_distinct':
        return compose(sqlalchemy.func.count, sqlalchemy.func.distinct)

    return getattr(sqlalchemy.func, agg_str)


class Result(object):
    """This lets a user refer to the columns of the result of the initial query from within a HAVING clause"""

    def __init__(
        self, tables, target_columns, source_column_configs,
        aggregate=False, sort=False, variables=None, table_numbering_start=1
    ):
        self.__dict__ = {
            tc['target']: get_from_clause(
                tables,
                tc,
                source_column_configs,
                aggregate,
                sort,
                variables=variables,
                table_numbering_start=table_numbering_start,
            )
            for tc in target_columns
            if tc['dtype'] not in ('serial', 'bigserial')
        }


def _float(precision=None, asdecimal=False, decimal_return_scale=None):
    """`Float` in an expression is 64-bit (sc-31931); only an explicit precision <= 24 asks for 32-bit.

    Not `sqlalchemy.Double` itself: the MySQL-derived StarRocks dialect rejects `Double(53)`
    at compile ("specify both precision and scale"), where `Float(53)` used to compile.
    """
    if precision is not None and precision <= 24:
        return sqlalchemy.Float(precision, asdecimal, decimal_return_scale)
    return sqlalchemy.Double(asdecimal=asdecimal, decimal_return_scale=decimal_return_scale)


def get_safe_dict(tables: list[sqlalchemy.Table], extra_keys: dict|None = None, table_numbering_start: int = 1, tables_by_alias: dict|None = None):
    """Returns a dict of 'builtins' and table accessor variables for user
    written expressions."""
    extra_keys = extra_keys or {}

    def get_column(table, col):
        if col in table:
            return table[col]

        # Obtaining the table here would be really ugly. table refers to a
        # table.columns object. We could maybe change it to some extension of whatever the table.columns object is
        raise SQLExpressionError(f'Could not run get_column: column {repr(col)} does not exist.')

    default_keys = {
        'sqlalchemy': _ALLOWED_SQLALCHEMY,
        'and_': sqlalchemy.and_,
        'or_': sqlalchemy.or_,
        'not_': sqlalchemy.not_,
        'cast': sqlalchemy.cast,
        'case': sqlalchemy.case,
        'Null': None,
        'null': None,
        'NULL': None,
        'true': True,
        'TRUE': True,
        'false': False,
        'FALSE': False,
        'get_column': get_column,
        'func': _FUNCTION_GENERATOR(),
        'value': sqlalchemy.literal,
        'v': sqlalchemy.literal,
        'bigint': sqlalchemy.BIGINT,
        'Bigint': sqlalchemy.BIGINT,
        'BIGINT': sqlalchemy.BIGINT,
        'float': _float,
        'Float': _float,
        'FLOAT': _float,
        'integer': sqlalchemy.INTEGER,
        'Integer': sqlalchemy.INTEGER,
        'INTEGER': sqlalchemy.INTEGER,
        'smallint': sqlalchemy.SMALLINT,
        'Smallint': sqlalchemy.SMALLINT,
        'SMALLINT': sqlalchemy.SMALLINT,
        'text': sqlalchemy.TEXT,
        'Text': sqlalchemy.TEXT,
        'TEXT': sqlalchemy.TEXT,
        'boolean': sqlalchemy.BOOLEAN,
        'Boolean': sqlalchemy.BOOLEAN,
        'BOOLEAN': sqlalchemy.BOOLEAN,
        'numeric': sqlalchemy.NUMERIC,
        'Numeric': sqlalchemy.NUMERIC,
        'NUMERIC': sqlalchemy.NUMERIC,
        'currency': PlaidCurrency,
        'Currency': PlaidCurrency,
        'CURRENCY': PlaidCurrency,
        'timestamp': sqlalchemy.TIMESTAMP,
        'Timestamp': sqlalchemy.TIMESTAMP,
        'TIMESTAMP': sqlalchemy.TIMESTAMP,
        'interval': sqlalchemy.Interval,
        'Interval': sqlalchemy.Interval,
        'INTERVAL': sqlalchemy.Interval,
        'date': sqlalchemy.Date,
        'Date': sqlalchemy.Date,
        'DATE': sqlalchemy.Date,
        'time': sqlalchemy.Time,
        'Time': sqlalchemy.Time,
        'TIME': sqlalchemy.Time,
        'binary': sqlalchemy.LargeBinary,
        'Binary': sqlalchemy.LargeBinary,
        'BINARY': sqlalchemy.LargeBinary,
        'largebinary': sqlalchemy.LargeBinary,
        'Largebinary': sqlalchemy.LargeBinary,
        'LargeBinary': sqlalchemy.LargeBinary,
        'LARGEBINARY': sqlalchemy.LargeBinary,
        # GUIDHyphens is what sqlalchemy_from_dtype('uuid') resolves to, so inline
        # casts bind/compile the same 36-char hyphenated form uuid columns store
        # (sqlalchemy.Uuid would bind unhyphenated 32-char hex on non-native dialects).
        'uuid': GUIDHyphens,
        'Uuid': GUIDHyphens,
        'UUID': GUIDHyphens,
        'json': sqlalchemy.JSON,
        'Json': sqlalchemy.JSON,
        'JSON': sqlalchemy.JSON,
    }

    # Only put in the table key if we have a table
    # this gives a better error for post-filtering where we use 'result' instead of 'table'
    if tables:
        default_keys['table'] = tables[0].columns
    # Generate table1, table2, ...
    table_keys = {f'table{n}': table.columns for n, table in enumerate(tables, start=table_numbering_start)}

    # Expose each join source by its alias for steps (frame_join_multi) whose expressions
    # reference aliases (`mdp.name`) rather than positions (`table1.name`). Merged first so the
    # builtins, dtype names, and positional table keys always win a name clash — a pathological
    # alias like `func` resolves to the builtin and never shadows it.
    alias_keys = {alias: rep.columns for alias, rep in (tables_by_alias or {}).items()}

    safe_dict = merge(alias_keys, default_keys, table_keys, extra_keys)
    # Pin builtins LAST so nothing merged in (a column/alias/extra_key literally
    # named __builtins__) can reopen the eval sandbox (sc-22664). eval() would
    # otherwise inject the full builtins module here.
    safe_dict['__builtins__'] = _SAFE_BUILTINS
    return safe_dict


def _refuse_repeated_output_names(names: list[str]) -> None:
    """Raises:
        SQLExpressionError: naming every column that appears more than once.
    """
    repeated = [name for name, count in Counter(names).items() if count > 1]
    if len(repeated) == 1:
        raise SQLExpressionError(
            f"Column '{repeated[0]}' appears more than once in the step's output; "
            'give each output column its own name.'
        )
    if repeated:
        quoted = ', '.join(f"'{name}'" for name in repeated)
        raise SQLExpressionError(
            f"Columns {quoted} each appear more than once in the step's output; "
            'give each output column its own name.'
        )


def get_table_rep(table_id: str, columns: list[dict], schema: str, metadata: sqlalchemy.MetaData|None = None, column_key: str = 'source', alias: str|None = None) -> sqlalchemy.Table|sqlalchemy.FromClause:
    """A list keyed by anything but `source` is refused when it names one column twice: the
    table would keep only one of them (`extend_existing`), and an INSERT naming both then
    fails to compile with an AttributeError. Reading a source column twice is harmless.

    Returns:
        sqlalchemy.Table: object representing an analyze table
    Args:
        table_id (str): the name of the table in the database
        columns: a list of dicts (in transform config style) columns in the analyze table
        schema (str): the schema of the table
        metadata (sqlalchemy.MetaData): a sqlalchemy metadata object, to keep this table representation connected to others
        column_key (str): the key in each column dict under which to look for the column name
        alias (str, optional): If supplied, the SQL query will use the alias to make more human readable
    """
    if not table_id:
        raise SQLExpressionError('Cannot create sqlalchemy representation of a table without a table name.')

    if column_key != 'source':
        _refuse_repeated_output_names([sc[column_key] for sc in columns])

    if not metadata:
        metadata = sqlalchemy.MetaData()

    table = sqlalchemy.Table(
        table_id,
        metadata,
        *[
            sqlalchemy.Column(
                sc[column_key],
                # Null dtype → text, so the declaration agrees with the CAST (sc-23870); an absent key still raises.
                sqlalchemy_from_dtype(sc['dtype'] or 'text'),
            )
            for sc in columns
        ],
        schema=schema,
        extend_existing=True,  # If this is the second object representing this
                               # table, update.
                               # If you made it with this function, it should
                               # be no different.
    )

    if alias:
        return table.alias(name=alias)

    return table


def simple_select_query(config: dict, project: str, metadata: sqlalchemy.MetaData|None, variables: dict|None):
    """Returns a select query from a single extract config, with a single
    source table, and standard key names."""

    # Make a sqlalchemy representation of the source table
    from_table = get_table_rep(
        config['source'], config['source_columns'],
        config['project_schema'], metadata, alias=config.get('source_alias'),
    )

    # Figure out select query
    return get_select_query(
        tables=[from_table],
        source_columns=[config['source_columns']],
        target_columns=config['target_columns'],
        wheres=[config.get('source_where')],
        config=config, variables=variables,
    )


def modified_select_query(config, project, metadata, fmt=None, mapping_fn=None, variables=None):
    """Similar to simple_select_query, but accepts a config with consistently
    modified keys. E.g., source_b, source_columns_b, aggregate_b, etc.

    Can be provided with either a fmt string, like '{}_b', or a mapping_fn,
    like lambda x: x.upper(). In either case, the fmt or mapping_fn should
    convert the standard key (e.g. 'source') to the unusual key (e.g. 'source_b').

    If a modified key is not found in the config, it will default to the value
    of the unmodified key. E.g., if there's no 'source_b', it will take
    'source'. After that it will use the normal default value if there is one.

    If both a mapping_fn and a fmt are provided, fmt will be ignored, and
    mapping_fn will be used.
    """

    # The args we'll be modifying and searching the config for.
    required_args = (
        'source', 'source_columns', 'target_columns', 'source_where',
        'aggregate', 'having', 'use_target_slicer', 'limit_target_start',
        'limit_target_end', 'distinct', 'source_alias', 'project_schema'
    )

    # If there's no mapping_fn, turn fmt into a mapping_fn.
    if mapping_fn is None:
        if fmt is None:
            raise SQLExpressionError("modified_select_query must be called with either a"
                                     " fmt or a mapping_fn!")

        # A function that formats a string with the provided fmt.
        def format_with_fmt(s): return fmt.format(s)
        mapping_fn = format_with_fmt

    # Generate a fake config, taking the value of the modified keys from the
    # original config, or if those don't exist the value of the regular keys
    # from the original config.
    cleaned_config = filter_nulls({
        arg: config.get(mapping_fn(arg), config.get(arg))
        for arg in required_args
    })

    return simple_select_query(cleaned_config, project, metadata, variables)


# Aggregation strings that leave the column's expression unwrapped (see get_agg_fn), while
# NOT putting it in the GROUP BY (see get_select_query). 'group'/'group_null' are also
# unwrapped, but they are grouped, so they are not in this set.
UNAGGREGATED_UNGROUPED_AGGS = frozenset({None, '', 'dont_group', 'dont_group_null'})
GROUPING_AGGS = frozenset({'group', 'group_null'})


def is_passthrough_agg(agg):
    """Whether `agg` leaves the column's value alone: no aggregate wrapped round it and no
    GROUP BY entry for it.

    The one definition of that vocabulary, so callers deciding "does this config aggregate?"
    do not each restate it. `plaid`'s `frame_join_multi` derives its `aggregate` flag from
    exactly this question and spells it `tc.get('agg') and tc.get('agg') != 'dont_group'`,
    which misreads `dont_group_null` — `get_agg_fn` strips the `_null` suffix and returns
    `ident` for it, and it is not a grouping token either, so it aggregates nothing and groups
    nothing. Import this instead of restating it.
    """
    return agg in UNAGGREGATED_UNGROUPED_AGGS


def column_contributes_an_aggregate(target_column: dict) -> bool:
    """Whether this target column puts a real aggregate in the query.

    Grouping tokens are excluded (they group, they do not aggregate) and so are constants:
    `constant_from_clause` hard-passes `None` as the agg, so a constant's `agg` never reaches
    the SQL, which is the same reason `get_select_query` keeps constants out of the GROUP BY.
    """
    agg = target_column.get('agg')
    return not is_passthrough_agg(agg) and agg not in GROUPING_AGGS and not has_constant(target_column)


def _source_column_key(tables, target_column_config, source_column_configs, table_numbering_start=1, tables_by_alias=None):
    """The (table name, column name) a source-backed target column resolves to, matching
    source_from_clause's own resolution, or None if it cannot be resolved here."""
    source = target_column_config.get('source')
    try:
        table = get_column_table(
            tables, target_column_config, source_column_configs,
            table_numbering_start=table_numbering_start,
            tables_by_alias=tables_by_alias,
        )
    except SQLExpressionError:
        # Let the real error surface from get_from_clause instead of from this check.
        return None

    source_without_table = source.split('.', 1)[1] if '.' in source else source
    if source in table.columns:
        return (table, source)
    if source_without_table in table.columns:
        return (table, source_without_table)
    return None


def _columns_in(expressions):
    """Every table column appearing anywhere inside `expressions`, as (Table object, column name).

    Keyed on the `Table` object rather than its name, so a self-join grouping `a.region` while
    projecting `b.region` is two different keys, as are same-named tables in different schemas.

    Reads the built GROUP BY expressions rather than the config, so a grouping column written
    as an `expression` counts the columns it actually references. Window functions and
    literals contribute nothing, which is what we want.
    """
    return {
        (element.table, element.name)
        for expression in expressions
        for element in visitors.iterate(expression)
        if isinstance(element, sqlalchemy.Column) and element.table is not None
    }


AGGREGATE_FUNCTION_NAMES = frozenset({
    'sum', 'count', 'min', 'max', 'avg', 'mean', 'median', 'stddev', 'stddev_pop', 'stddev_samp',
    'variance', 'var_pop', 'var_samp', 'bool_and', 'bool_or', 'array_agg', 'string_agg',
    'group_concat', 'any_value', 'approx_count_distinct', 'percentile_cont', 'percentile_disc',
})


def _has_top_level_aggregate(element):
    """Whether the built expression contains an aggregate function outside any window (`over`)
    or scalar subquery, which have their own scope."""
    if isinstance(element, (sqlalchemy.sql.elements.Over, sqlalchemy.sql.selectable.SelectBase)):
        return False
    if isinstance(element, sqlalchemy.sql.functions.FunctionElement) and element.name.lower() in AGGREGATE_FUNCTION_NAMES:
        return True
    return any(_has_top_level_aggregate(child) for child in element.get_children())


def _has_no_function_window_or_subquery(clause):
    """Whether a built clause holds no function, window or subquery, so it cannot supply its own
    aggregate."""
    return not any(
        isinstance(e, (sqlalchemy.sql.functions.FunctionElement, sqlalchemy.sql.elements.Over,
                       sqlalchemy.sql.selectable.SelectBase))
        for e in visitors.iterate(clause)
    )


def _dtype_can(dtype, capability):
    """Whether the registry lets `dtype` do `capability`. An unrecognised dtype answers True,
    so this only ever narrows the advice, never the refusal."""
    if not dtype:
        return True
    try:
        require_dtype_capability(dtype, capability, 'a target column')
    except UnsupportedDtype:
        return False
    except Exception:
        return True
    return True


def _remedy_for(dtype):
    """What the user can actually do about it, which depends on what the dtype can do.

    Naming a remedy the platform itself refuses sends the user round a loop: `vector` is the
    trigger to expect, because it is the dtype with no `default_agg` and so the one
    `table_explorer_common.agg_type` answers `dont_group` for — and it refuses `joinable_as_key`
    too, so neither grouping it nor aggregating it is available.
    """
    can_group = _dtype_can(dtype, 'joinable_as_key')
    can_aggregate = _dtype_can(dtype, 'default_agg')
    if can_group:
        return (
            "Set its aggregation to 'Group By' to keep one row per value, choose an aggregation "
            "such as Sum, Min, Max or Count, or remove the column from the step's output."
        )
    if can_aggregate:
        return (
            f'A {dtype} column cannot be a group-by key, so either give it an aggregation such '
            "as Min, Max or Count, or remove the column from the step's output."
        )
    return (
        f'A {dtype} column can be neither grouped nor aggregated, so either remove the column '
        "from the step's output or turn this step's aggregation off."
    )


def assert_aggregate_projection_is_groupable(
    tables: list[sqlalchemy.Table], target_columns: list[dict], source_columns: list[list[dict]],
    grouping_columns: list[sqlalchemy.ColumnElement], table_numbering_start: int = 1,
    tables_by_alias: dict | None = None, use_row_number_for_serial: bool = True,
    select_clauses: dict[int, sqlalchemy.ColumnElement] | None = None,
) -> None:
    """Refuse an aggregate config that projects a bare source column which is neither grouped
    nor aggregated.

    Such a column is emitted as a naked column reference in the SELECT list while the query
    carries a GROUP BY that does not contain it. Every warehouse this package targets —
    `dialects.REQUIRED_DIALECTS` is StarRocks, Databend, Databricks and Snowflake — enforces
    GROUP BY and rejects it, so there is no engine on which such a step runs today. The defect
    is dtype-agnostic: a text column and a vector column produce the identical invalid shape.

    `grouping_columns` is the built GROUP BY list, so an expression-backed grouping column is
    read for the columns it actually references rather than guessed at.

    Deliberately narrow, so that no config which is valid today is refused:

    * An `expression` is the user's own SQL and routinely supplies its own aggregate —
      `agg: 'dont_group'` plus an aggregating expression is the documented way to write one
      (the Alteryx Summarize/WeightedAvg conversions are built that way) — and deciding whether
      an arbitrary expression aggregates would mean guessing at function names, including UDAFs
      we do not know. So a passthrough-agg expression is refused only when its built clause holds
      no function, window or subquery at all and still reads a column the GROUP BY lacks
      (`cast(table1.note, text)`); `select_clauses` maps `id(target_column)` to that clause.
    * A source column the GROUP BY already references is fine, whether it got there as a
      grouping column of its own (`SELECT region, region AS region_copy ... GROUP BY region`
      is legal) or inside a grouping expression.
    * Constants are exempt, and their `agg` is ignored when deciding whether this query
      aggregates at all — `constant_from_clause` hard-passes `None`, so a constant's `agg`
      never reaches the SQL, which is why `grouping_columns` ignores it too.
    * `serial`/`bigserial` and the magic dtypes are not exempted by anything here: they reach
      the check and fall out of it for carrying no `source`, which is the only way
      `get_from_clause` renders them as `row_number()` or a magic literal in the first place.
      A column of one of those dtypes that *does* name a source column is emitted as that
      bare column, so it is the defect, not an exemption.
    * A config that turns aggregation on but names no grouping column and no real aggregate
      is not an aggregate query at all: get_select_query emits no GROUP BY, so `SELECT col
      FROM t` is plain, valid SQL. frame_join_anti's existence subquery is built that way.

    Known gap: a projected column the GROUP BY references only *inside* a larger expression
    (`GROUP BY lower(region)` while projecting bare `region`) still passes, because proving
    functional dependence through an arbitrary expression is not something this check can do.
    It stands down there rather than risk a false refusal.
    """
    really_aggregates = any(column_contributes_an_aggregate(tc) for tc in target_columns)
    if not grouping_columns and not really_aggregates:
        return

    grouped_keys = _columns_in(grouping_columns)

    for tc in target_columns:
        if has_constant(tc):
            continue
        if tc.get('expression'):
            clause = (select_clauses or {}).get(id(tc))
            if (
                clause is not None and is_passthrough_agg(tc.get('agg'))
                and _has_no_function_window_or_subquery(clause)
                and _columns_in([clause]) - grouped_keys
            ):
                raise SQLExpressionError(
                    f"Column '{tc.get('target')}' (an expression) is neither grouped nor aggregated, "
                    'but this step aggregates. Its aggregation is currently '
                    f"{tc.get('agg') or 'unset'}. {_remedy_for(tc.get('dtype'))}"
                )
            continue
        if not tc.get('source'):
            continue
        if not is_passthrough_agg(tc.get('agg')):
            continue
        if not use_row_number_for_serial and tc.get('dtype') in ('serial', 'bigserial'):
            continue  # dropped from the SELECT list entirely
        key = _source_column_key(
            tables, tc, source_columns,
            table_numbering_start=table_numbering_start, tables_by_alias=tables_by_alias,
        )
        if key is None or key in grouped_keys:
            continue
        raise SQLExpressionError(
            f"Column '{tc.get('target')}' (from source column '{tc.get('source')}') is neither "
            'grouped nor aggregated, but this step aggregates. Its aggregation is currently '
            f"{tc.get('agg') or 'unset'}. {_remedy_for(tc.get('dtype'))}"
        )


def get_select_query(
    tables: list[sqlalchemy.Table], source_columns: list[list[dict]], target_columns: list[dict], wheres: list[str],
    config: dict = None, variables: dict = None, aggregate: bool = None, having: str = None,
    use_target_slicer: bool = None, limit_target_start: int = None, limit_target_end: int = None,
    distinct: bool = None, count: bool = None, disable_variables: bool = None, table_numbering_start: int = 1,
    use_row_number_for_serial: bool = True, aggregation_type: str = 'group', cast: bool = True, trim_zeroes: bool = False,
    *, tables_by_alias: dict | None = None,
) -> sqlalchemy.Select:
    """Returns a sqlalchemy select query from table objects and an extract
    config (or from the individual parameters in that config). tables,
    source_columns, and wheres should be lists, so that multiple tables can be
    joined. If they have more than one element, tables[n] corresponds to
    source_columns[n] corresponds to wheres[n].

    Args:
        tables:
        source_columns:
        target_columns:
        wheres:
        config:
        variables:
        aggregate:
        having:
        use_target_slicer:
        limit_target_start:
        limit_target_end:
        distinct:
        count:
        disable_variables:
        table_numbering_start:
        use_row_number_for_serial:
        aggregation_type: One of 'group', 'rollup', 'sets', 'cube'. Defaults to 'group',
            so unlike the other config-backed parameters an omitted argument does not
            fall through to config['aggregation_type'] — callers that want the step
            config honoured must pass it explicitly.
        cast: if the query should attempt to cast source columns
        trim_zeroes (bool, optional): If True, removes trailing zeroes from numeric fields

    Returns:

    """

    def fill_in(var, var_name, default):
        # A config key that is present but null means "not supplied", the same as an
        # explicit None argument. `config.get(var_name, default)` would return the None,
        # because dict.get only applies its default when the key is absent.
        if var is None:
            var = config.get(var_name)
        return default if var is None else var

    config = config or {}
    aggregate = fill_in(aggregate, 'aggregate', False)
    having = fill_in(having, 'having', None)
    use_target_slicer = fill_in(use_target_slicer, 'use_target_slicer', False)
    limit_target_start = fill_in(limit_target_start, 'limit_target_start', 0)
    limit_target_end = fill_in(limit_target_end, 'limit_target_end', 0)
    distinct = fill_in(distinct, 'distinct', False)
    count = fill_in(count, 'count', False)
    disable_variables = fill_in(disable_variables, 'disable_variables', False)
    aggregation_type = fill_in(aggregation_type, 'aggregation_type', 'group')

    # Find any columns for sorting, find these up front such that they may be used if a serial column is present
    columns_to_sort_on = [
        stc
        for stc in target_columns
        if (
            stc.get('dtype') not in ('serial', 'bigserial')
            and _sort_ascending(stc.get('sort')) is not None
        )
    ]
    sort_columns = None
    if columns_to_sort_on:
        columns_with_order = [tc for tc in columns_to_sort_on if isinstance(tc['sort'], dict) and 'order' in tc['sort']]
        columns_without_order = [tc for tc in columns_to_sort_on if not isinstance(tc['sort'], dict) or 'order' not in tc['sort']]
        sort_order = sorted(columns_with_order, key=lambda tc: tc['sort']['order']) + columns_without_order
        sort_columns = [
            get_from_clause(
                tables,
                tc,
                source_columns,
                aggregate,
                sort=True,
                variables=variables,
                disable_variables=disable_variables,
                table_numbering_start=table_numbering_start,
                cast=cast,
                tables_by_alias=tables_by_alias,
            )
            for tc in sort_order
        ]

    # Build SELECT x FROM y section of our select query
    if count:
        # Much simpler for one table.
        # TODO: figure out how to do this for more than one table
        select_query = sqlalchemy.select(sqlalchemy.func.count()).select_from(tables[0])
    else:
        selected_columns = [
            tc for tc in target_columns
            if (use_row_number_for_serial or tc['dtype'] not in ('serial', 'bigserial'))
        ]
        column_select = [
            get_from_clause(
                tables,
                tc,
                source_columns,
                aggregate,
                variables=variables,
                disable_variables=disable_variables,
                table_numbering_start=table_numbering_start,
                sort_columns=sort_columns,
                use_row_number_for_serial=use_row_number_for_serial,
                cast=cast,
                trim_zeroes=trim_zeroes,
                tables_by_alias=tables_by_alias,
            )
            for tc in selected_columns
        ]

        select_query = sqlalchemy.select(*column_select)

    # Build WHERE section of our select query
    wheres = wheres or []
    combined_wheres = get_combined_wheres(
        wheres, tables, variables, disable_variables, table_numbering_start=table_numbering_start
    )
    if combined_wheres:
        select_query = select_query.where(*combined_wheres)

    # If there are any, build ORDER BY section of our select query
    if sort_columns:
        select_query = select_query.order_by(*sort_columns)

    # Build GROUP BY section of our select query.
    if aggregate:
        grouping_columns = [
            get_from_clause(
                tables,
                tc,
                source_columns,
                False,
                variables=variables,
                cast=False,
                disable_variables=disable_variables,
                table_numbering_start=table_numbering_start,
                use_row_number_for_serial=use_row_number_for_serial,
                trim_zeroes=trim_zeroes,
                tables_by_alias=tables_by_alias,
            )
            for tc in target_columns
            if (
                tc.get('agg') in ('group', 'group_null')
                and not has_constant(tc)
                and (use_row_number_for_serial or tc.get('dtype') not in ('serial', 'bigserial'))
            )
        ]
        # `count` projects only count(*), so nothing in target_columns reaches the SELECT list
        # and an ungrouped column there is harmless.
        if not count:
            assert_aggregate_projection_is_groupable(
                tables, target_columns, source_columns, grouping_columns,
                table_numbering_start=table_numbering_start,
                tables_by_alias=tables_by_alias,
                use_row_number_for_serial=use_row_number_for_serial,
                select_clauses={id(tc): clause for tc, clause in zip(selected_columns, column_select)},
            )
        # ROLLUP()/CUBE()/GROUPING SETS() with an empty argument list is a SQL syntax
        # error ('syntax error at or near ")"' — the empty grouping set is spelled
        # 'GROUP BY ()'), whereas group_by() with no columns is a no-op that emits no
        # GROUP BY at all. Aggregating with nothing to group on is legitimate: a caller
        # can turn aggregation on and give every output column a real aggregate (sum,
        # count, …) with none marked agg 'group'/'group_null', which leaves
        # grouping_columns empty. That is not hypothetical — 22 workflow-runner call
        # sites forward the step's aggregation_type (the join, union, upsert, lookup,
        # loader, allocation and export steps among them), so any of them configured
        # that way emits invalid SQL. Fall through to plain grouping instead.
        if not grouping_columns:
            select_query = select_query.group_by(*grouping_columns)
        elif aggregation_type == 'rollup':
            select_query = select_query.group_by(sqlalchemy.func.rollup(*grouping_columns))
        elif aggregation_type == 'sets':
            select_query = select_query.group_by(sqlalchemy.func.grouping_sets(*grouping_columns))
        elif aggregation_type == 'cube':
            select_query = select_query.group_by(sqlalchemy.func.cube(*grouping_columns))
        else:
            select_query = select_query.group_by(*grouping_columns)

    # Build DISTINCT section of our select query
    # With no GROUP BY, a projection holding an aggregate is exactly one row, so DISTINCT is a
    # no-op; StarRocks rejects `SELECT DISTINCT <aggregate>` without GROUP BY (1064).
    if distinct and not (
        not select_query._group_by_clauses
        and any(_has_top_level_aggregate(column) for column in select_query.selected_columns)
    ):
        # if any([tc for tc in target_columns if not tc.get('distinct')]):
        #     raise Exception('Distinct cannot be used if all columns are not distinct')
        # every other database way
        select_query = select_query.distinct()
        # postgres way of doing distinct (*args) will become CompileError in future
        # select_query = select_query.distinct(
        #     *[
        #         get_from_clause(
        #             tables,
        #             tc,
        #             source_columns,
        #             aggregate,
        #             variables=variables,
        #             disable_variables=disable_variables,
        #             table_numbering_start=table_numbering_start,
        #             use_row_number_for_serial=use_row_number_for_serial,
        #         )
        #         for tc in target_columns
        #         if not tc.get('constant')
        #         and tc.get('distinct')
        #         and (use_row_number_for_serial or not tc.get('dtype') in ('serial', 'bigserial'))
        #     ]
        # )

    # HAVING
    if having:
        # CRL 2020 - HAVING clause is now a second select query to apply post-query filters on.
        select_query = apply_output_filter(select_query, having, variables)

    # Build LIMIT and OFFSET sections of our select query
    if use_target_slicer:
        off = limit_target_start
        lim = limit_target_end - off

        select_query = select_query.limit(lim).offset(off)

    return select_query


def get_insert_query(target_table: sqlalchemy.Table, target_columns: list[dict],
                     select_query: sqlalchemy.Select | sqlalchemy.CompoundSelect,
                     use_row_number_for_serial: bool = True) -> sqlalchemy.Insert:
    """Returns a sqlalchemy insert query, given a table object, target_columns
    config, and a sqlalchemy select query.

    A repeated target is refused here as well as in `get_table_rep`, because a caller can
    build the table from a different list, or from its sources' key. SQLAlchemy accepts the
    repeat when the statement is built and fails only when it is compiled.
    """
    names = [
        tc['target'] for tc in target_columns
        if tc.get('dtype') not in ('serial', 'bigserial') or use_row_number_for_serial
    ]
    _refuse_repeated_output_names(names)
    return target_table.insert().from_select(names, select_query)


def get_update_value(tc: dict, table: sqlalchemy.Table, dtype_map: dict[str, str], variables: dict | None) -> tuple[bool, object]:
    """returns (include, val) where val should be used in the query if include is True, but filtered out if not

    A constant is read as in `constant_from_clause`, but text is not cast to its column's type: that would drop the
    offset of a timestamp, and where it is a try-cast an invalid date would become NULL.
    """
    dtype = dtype_map.get(tc['source'], 'text')
    if dtype == 'text':
        def conditional_empty_string_fn(val: object) -> object:
            # Transforms None into '', but only if dtype is 'text'
            if val is None:
                return ''
            return val
    else:
        conditional_empty_string_fn = ident

    if tc.get('nullify'):
        return (True, None)
    if has_constant(tc):
        column_type = sqlalchemy_from_dtype(dtype)
        constant = _constant_literal(tc['constant'], column_type, tc['source'], variables)
        if isinstance(constant.value, str):
            if reason := _date_reason(constant.value, column_type):
                raise SQLExpressionError(f"The constant for column {tc['source']!r} cannot be used: {reason}")
            return True, sqlalchemy.literal(constant.value, type_=column_type)
        return True, sqlalchemy.cast(constant, column_type)
    if tc.get('expression'):
        return (True, conditional_empty_string_fn(
            eval_expression(tc['expression'].strip(), variables, [table], value_type=sqlalchemy_from_dtype(dtype))))
    if dtype == 'text':
        # Special condition for empty string
        # It works this way because it's impossible to type 'constant': '' in the UI
        return True, ''

    # If none of our conditions are true, then this column shouldn't be included in the values dict
    return False, None


def get_update_query(table, target_columns, wheres, dtype_map, variables=None):
    update_query = sqlalchemy.update(table)

    combined_wheres = get_combined_wheres(wheres, [table], variables)
    if combined_wheres:
        update_query = update_query.where(*combined_wheres)

    values = {}
    for tc in target_columns:
        include, value = get_update_value(tc, table, dtype_map, variables)
        if include:
            values[tc['source']] = value

    if not values:
        # values({}) compiles to `UPDATE ... SET  WHERE ...`, a syntax error at the
        # warehouse that names neither the step nor the column.
        raise SQLExpressionError(
            'No columns to update: every update column is missing a constant, an '
            f'expression and Set Null. Columns: {[tc["source"] for tc in target_columns]}'
        )

    return update_query.values(values)


def get_update_rewrite_query(table, source_columns, target_columns, wheres, dtype_map, variables=None):
    """Projection form of get_update_query, for update steps that write to a target table.

    The wheres select which rows get *updated*, not which rows are returned, so they become
    a CASE condition instead of a WHERE and every source row is emitted. CASE falls through
    to ELSE for both FALSE and NULL, which is exactly what UPDATE ... WHERE does — filtering
    the rows out instead would drop every row whose condition evaluates to NULL.
    """
    combined_wheres = get_combined_wheres(wheres, [table], variables)
    condition = sqlalchemy.and_(*combined_wheres) if combined_wheres else None

    new_values = {}
    for tc in target_columns:
        include, value = get_update_value(tc, table, dtype_map, variables)
        if include:
            new_values[tc['source']] = value

    unknown = sorted(name for name in new_values if name not in table.columns)
    if unknown:
        # update().values() rejects these outright; a projection would silently ignore them
        # and report success having updated nothing.
        raise SQLExpressionError(f'Update columns not present in the source table: {unknown}')

    if not new_values:
        # An UPDATE with nothing to set is invalid SQL, so this config always failed
        # loudly before. A projection of it is a valid query -- an exact copy of the
        # source -- so without this it would report success having changed nothing.
        raise SQLExpressionError(
            'No columns to update: every update column is missing a constant, an '
            'expression and Set Null.'
        )

    projection = []
    for sc in source_columns:
        name = sc['source']
        column = table.columns[name]
        if name not in new_values:
            projection.append(column.label(name))
            continue
        value = new_values[name]
        if not isinstance(value, sqlalchemy.sql.expression.ClauseElement):
            value = sqlalchemy.literal(value, type_=sqlalchemy_from_dtype(dtype_map.get(name, 'text')))
        if condition is not None:
            value = sqlalchemy.case((condition, value), else_=column)
        projection.append(value.label(name))

    return sqlalchemy.select(*projection).select_from(table)


def get_delete_query(table, wheres, variables=None):
    delete_query = sqlalchemy.delete(table)

    combined_wheres = get_combined_wheres(wheres, [table], variables)
    if combined_wheres:
        delete_query = delete_query.where(*combined_wheres)

    return delete_query


def clean_where(w):
    return w.strip().replace('\n', '').replace('\r', '')


def get_combined_wheres(wheres, tables, variables, disable_variables=False, table_numbering_start=1):
    return [
        eval_expression(
            clean_where(where),
            variables,
            tables,
            disable_variables=disable_variables,
            table_numbering_start=table_numbering_start,
        )
        for where in wheres
        if where
    ]


def apply_output_filter(original_query, filter_where: str, variables: dict = None):
    variables = variables or {}
    original_query = original_query.subquery('result')
    where_clause = eval_expression(clean_where(filter_where), variables, [], extra_keys={'result': original_query.columns})
    return sqlalchemy.select(*original_query.columns).where(where_clause)


def import_data_query(
    project_id: str, target_table_id: str, source_columns: list[dict], target_columns: list[dict], date_format: str = '',
    trailing_negatives: bool = False, config: dict | None = None, variables: dict | None = None, temp_table_id: str | None = None,
) -> sqlalchemy.Insert:
    """Provides a SQLAlchemy insert query to transfer data from a text import temporary table into the target table.

    Notes:
    Firstly csv is imported into a temporary text table, then it is extracted into the final table via some
    default conversion/string trimming expression. If an expression is provided, it will override the default expression
    The default expression is:
        func.import_col(col, dtype, date_format, trailing_negs)
    which will provide the necessary transformation for each column based on data type

    Args:
        project_id (str): The unique Project Identifier
        target_table_id (str): The target table for the import
        source_columns (list): The list of source columns
        target_columns (list): The list of target columns
        date_format (str, optional): The default date format
        trailing_negatives (bool, optional): Whether to handle trailing negatives in numbers
        config (dict, optional): The step configuration from which filtering/grouping settings can be used
        variables (dict, optional): Variables to use in the query

    Returns:
        sqlalchemy.sql.expression.Insert: The query to import data from the temporary text table to the target table
    """
    metadata = sqlalchemy.MetaData()
    target_columns = deepcopy(target_columns)  # bandaid to avoid destructiveness

    temp_table_id = temp_table_id or f'temp_{str(uuid.uuid4())}'
    temp_table_columns = [
        {
            'source': s.get('source', s.get('name', s.get('id'))),
            'dtype': 'text',
        }
        for s in source_columns
    ] + [
        {'source': MAGIC_COLUMN_MAPPING[k], 'dtype': k}
        for k in MAGIC_COLUMN_MAPPING
    ]

    target_meta = [{'id': t['target'], 'dtype': t['dtype']} for t in target_columns]

    def processed_target_column(tc):
        def add_expression(tc):
            return assoc(
                tc,
                'expression',
                tc.get('expression')
                or f"""func.import_col(get_column(table, {repr(tc['source'])}), {repr(tc['dtype'])}, {(date_format or '')!r}, {str(trailing_negatives).lower() in ('true', '1')})""",
            )

        def add_magic_column_source(tc):
            return assoc(
                tc, 'source', MAGIC_COLUMN_MAPPING.get(tc['dtype'], tc.get('source'))
            )
        return compose(
            add_expression,
            add_magic_column_source,
        )(tc)

    processed_target_columns = [processed_target_column(tc) for tc in target_columns]

    from_table = get_table_rep(
        temp_table_id,
        temp_table_columns,
        config['project_schema'],
        metadata,
        alias='text_import'
    )

    config = config or {}
    select_query = get_select_query(
        tables=[from_table],
        source_columns=[temp_table_columns],
        target_columns=processed_target_columns,
        wheres=[config.get('source_where')],
        config=config,
        variables=variables,
    )

    # Get the target table rep
    new_table = get_table_rep(
        target_table_id,
        target_meta,
        config['project_schema'],
        metadata,
        column_key='id',
    )

    # Figure out the insert query, based on the select query
    return get_insert_query(new_table, processed_target_columns, select_query)


def allocate(
    source_query, driver_query, allocate_columns, numerator_columns, denominator_columns, driver_value_column,
    overwrite_cols_for_allocated=True, include_source_columns=None, unique_cte_index=1,
    parent_context_queries: dict = None
):
    """Performs an allocation based on the provided sqlalchemy source and driver data queries

    Args:
        source_query (sqlalchemy.Select): Sqlalchemy query for source data
        driver_query (sqlalchemy.Select): Sqlalchemy query for driver data
        allocate_columns (list): List of columns to apply a shred to
        numerator_columns (list): List of columns to use as numerator
        denominator_columns (list): List of columns to use as denominator
        driver_value_column (str): Column name for the driver value
        overwrite_cols_for_allocated (bool): Whether to overwrite the source columns with the allocated value, if False, cols suffixed with _allocated are created
        include_source_columns (list, optional): Columns for which we should include a *_source column (for reassignments with multiple allocation steps)
        unique_cte_index (int, optional): Unique index to use in the common table expressions if more than one
            allocation will be done within the same query
        parent_context_queries (dict, optional): Dict of queries for use with 'Parent' driver data {col: {'PARENT_CHILD': Selectable, 'LEAVES': Selectable}}

    Returns:
        sqlalchemy.Selectable: A Sqlalchemy query representing the allocation
    """
    all_target_columns = [col.name for col in source_query.selected_columns]
    reassignment_columns = [col.name for col in source_query.selected_columns if col.name in numerator_columns]

    all_driver_columns = [col.name for col in driver_query.selected_columns if col.name in numerator_columns + denominator_columns + [driver_value_column]]

    driver_value_columns = [driver_value_column]  # set up for the *possibility* of multiple driver value columns, not sure it makes sense though
    driver_count = len(driver_value_columns)

    include_source_columns = include_source_columns or []
    parent_context_queries = parent_context_queries or {}

    # Denominator table is SUM of split values with GROUP BY denominator columns
    # Join the Denominator values to the numerator values to get a % split (add an alloc indicator of 1 in a fake column)
    # Outer join the source table to the split % info with a alloc column that is coalesce(driver alloc column, 0).  This produces a 1 if it allocated.
    allocable_col = 'allocable'
    if allocable_col not in all_target_columns:
        source_query = source_query.add_columns(sqlalchemy.literal(1).label(allocable_col))

    def _get_shred_col_name(col):
        return f'shred_{col}' if driver_count > 1 else 'shred'

    def _get_allocated_col_name(col):
        return col if overwrite_cols_for_allocated else f'{col}_allocated'

    def _get_parent_col(col: str = ''):
        return f'Parent{col}'

    def _get_child_col(col: str = ''):
        return f'Child{col}'

    # def _join_parent_dim(sel, left_table, col):
    #     return sel.join_from(
    #         left_table,
    #         parent_cte_dict[col],
    #         parent_cte_dict[col].columns['Child'] == left_table.columns[col]
    #     )

    def _join_parent_leaves(sel, left_table, col):
        return sel.join_from(
            left_table,
            leaves_cte_dict[col],
            leaves_cte_dict[col].columns['Leaf'] == left_table.columns[col]
        )

    def _join_parent_child(sel, col):
        return sel.join_from(
            leaves_cte_dict[col],
            parent_cte_dict[col],
            parent_cte_dict[col].columns['Parent'] == leaves_cte_dict[col].columns['Node']
        )

    cte_source = source_query.cte(f'alloc_source_{unique_cte_index}')
    cte_driver = driver_query.cte(f'alloc_driver_{unique_cte_index}')

    parent_context_columns = parent_context_queries.keys()
    parent_cte_dict = {}
    leaves_cte_dict = {}
    # This assumes that the PARENT_CHILD contains 'Parent' & 'Child' columns
    # and LEAVES contains 'Node', 'Leaf' columns
    if parent_context_queries:
        for col, queries in parent_context_queries.items():
            parent_cte_dict[col] = queries['PARENT_CHILD'].cte(f'parent_{col}_{unique_cte_index}')
            leaves_cte_dict[col] = queries['LEAVES'].cte(f'leaves_{col}_{unique_cte_index}')

        parent_driver_select = sqlalchemy.select(
            * [col for col in cte_driver.columns if col.name not in parent_context_columns]
            + [
                  parent_cte_dict[col].columns[_get_child_col()].label(col)
                  for col in parent_context_columns
              ]
        )
        for col in parent_context_columns:
            parent_driver_select = _join_parent_leaves(parent_driver_select, cte_driver, col)
            parent_driver_select = _join_parent_child(parent_driver_select, col)

        cte_parent_driver = parent_driver_select.cte(f'parent_driver_{unique_cte_index}')

        cte_consol_driver = (
            sqlalchemy.select(
                * [cte_parent_driver.columns[d] for d in numerator_columns + denominator_columns]
                + [sqlalchemy.func.sum(cte_parent_driver.columns[d]).label(d) for d in driver_value_columns]
            )
            .where(cte_parent_driver.columns[driver_value_column] != 0)
            .group_by(* [cte_parent_driver.columns[d] for d in numerator_columns + denominator_columns])
            .cte(f'consol_driver_{unique_cte_index}')
        )
    else:
        cte_consol_driver = (
            sqlalchemy.select(
                * [cte_driver.columns[d] for d in numerator_columns + denominator_columns]
                + [sqlalchemy.func.sum(cte_driver.columns[d]).label(d) for d in driver_value_columns]
            )
            .where(cte_driver.columns[driver_value_column] != 0)
            .group_by(*[cte_driver.columns[d] for d in numerator_columns + denominator_columns])
            .cte(f'consol_driver_{unique_cte_index}')
        )

    cte_denominator = (
        sqlalchemy.select(
            * [cte_consol_driver.columns[d] for d in denominator_columns]
            + [sqlalchemy.func.sum(cte_consol_driver.columns[d]).label(d) for d in driver_value_columns]
        )
        .group_by(*[cte_consol_driver.columns[d] for d in denominator_columns])
        .cte(f'denominator_{unique_cte_index}')
    )

    cte_ratios = (
        sqlalchemy.select(
            * [cte_consol_driver.columns[d] for d in denominator_columns + numerator_columns + driver_value_columns]
            + [
                # set ratio to null if the denominator or numerator is zero, this allows pass-through of value to be allocated
                sqlalchemy.func.cast(
                    (
                        sqlalchemy.func.nullif(sqlalchemy.func.cast(cte_consol_driver.columns[d], sqlalchemy.NUMERIC(40, 20)), 0) /
                        sqlalchemy.func.nullif(sqlalchemy.func.cast(cte_denominator.columns[d], sqlalchemy.NUMERIC(40, 20)), 0)
                    ),
                    sqlalchemy.NUMERIC(40, 20),  # We need a large scale here to calc allocation correctly
                ).label(_get_shred_col_name(d))
                for d in driver_value_columns
            ]
        )
        .select_from(
            sqlalchemy.join(
                cte_consol_driver,
                cte_denominator,
                sqlalchemy.and_(sqlalchemy.true()) if not denominator_columns else
                sqlalchemy.and_(
                    *[cte_consol_driver.columns[dn] == cte_denominator.columns[dn] for dn in denominator_columns]
                ),
            )
        )
        .cte(f'ratios_{unique_cte_index}')
    )

    def _is_source_col(col):
        return col not in set(reassignment_columns + (allocate_columns if overwrite_cols_for_allocated else []))

    ratio_cols = [
        dt
        for dt in numerator_columns + denominator_columns + [driver_value_column]
        if dt in all_driver_columns
        and dt not in set(all_target_columns + reassignment_columns)
    ]

    allocation_select = sqlalchemy.select(
        * [cte_source.columns[tc] for tc in all_target_columns if _is_source_col(tc)]
        + [cte_source.columns[tc].label(f'{tc}_source') for tc in all_target_columns if tc in include_source_columns]
        + [
            sqlalchemy.case(
                (
                    cte_ratios.columns[_get_shred_col_name(driver_value_columns[0])].isnot(sqlalchemy.null()),
                    sqlalchemy.func.coalesce(cte_ratios.columns[rc], cte_source.columns[rc]),
                ),
                else_=cte_source.columns[rc],
            ).label(rc)
            for rc in reassignment_columns
        ]
        + [
            cte_ratios.columns[dt]
            for dt in ratio_cols
        ]
        + [
            sqlalchemy.case(
                (cte_ratios.columns[_get_shred_col_name(driver_value_columns[0])].isnot(sqlalchemy.null()), 1), else_=0
            ).label('alloc_status')
        ]
        + [cte_ratios.columns[_get_shred_col_name(d)] for d in driver_value_columns]
        + [
            sqlalchemy.case(
                # pass through source value if driver value is null (not found, not allocable, divide by zero)
                (cte_ratios.columns[_get_shred_col_name(d)].is_(sqlalchemy.null()), cte_source.columns[ac]),
                else_=cte_ratios.columns[_get_shred_col_name(d)] * cte_source.columns[ac],
            ).label(_get_allocated_col_name(ac))
            for ac in allocate_columns
            for d in driver_value_columns
        ]
    ).where(
        cte_source.columns[allocable_col] == 1
    )

    allocation_select = allocation_select.join_from(
        cte_source,
        cte_ratios,
        sqlalchemy.and_(sqlalchemy.true()) if not denominator_columns else
        sqlalchemy.and_(
            * [
                 cte_source.columns[dn] == cte_ratios.columns[dn]
                 for dn in denominator_columns
             ]
        ),
        isouter=True
    )

    allocation_select = allocation_select.union_all(
        sqlalchemy.select(
            * [cte_source.columns[tc] for tc in all_target_columns if _is_source_col(tc)]
            + [cte_source.columns[tc].label(f'{tc}_source') for tc in all_target_columns if tc in include_source_columns]
            + [cte_source.columns[rc] for rc in reassignment_columns]
            + [
                cte_ratios.columns[dt]
                for dt in ratio_cols
            ]
            + [sqlalchemy.literal(0, type_=sqlalchemy.Integer).label('alloc_status')]
            + [
                sqlalchemy.func.cast(sqlalchemy.literal(None), sqlalchemy.Numeric).label(_get_shred_col_name(d))
                for d in driver_value_columns
            ]
            + [cte_source.columns[ac].label(_get_allocated_col_name(ac)) for ac in allocate_columns]
        )
        .where(cte_source.columns[allocable_col] == 0)
        .join_from(
            cte_source,
            cte_ratios,
            sqlalchemy.false(),
            isouter=True
        )
    )
    return allocation_select


def eval_rule(rule: str, variables: dict | None, tables: list[sqlalchemy.Table], extra_keys: dict | None = None, disable_variables: bool = False, table_numbering_start: int = 1) -> Any:
    safe_dict = get_safe_dict(tables, extra_keys, table_numbering_start=table_numbering_start)

    try:
        expression_with_variables = apply_variables(rule, variables)
    except Exception:
        if disable_variables:
            expression_with_variables = rule
        else:
            raise

    _assert_safe_expression(expression_with_variables, safe_dict)
    compiled_expression = compile(expression_with_variables, '<string>', 'eval')

    try:
        result = eval(compiled_expression, safe_dict)
    except Exception as e:
        raise SQLExpressionError(
            f'Error in rule evaluation:\n{rule}\n' + str(e)
        )
    if reason := _raw_sql_reason(result, safe_dict) or several_values_reason(result):
        raise SQLExpressionError(f'Error in rule evaluation:\n{rule}\n{reason}')
    return result


BLANK_RULE_VALUES = ('', 'None', 'nan')
ITERATION_SEPARATOR = ', '


def _joined_by_iteration(values: list[sqlalchemy.ColumnElement]) -> sqlalchemy.ColumnElement:
    """The values of the iterations a row matched, in order, joined with `', '`; NULL if it matched none.

    This is how the pandas engine records a row's rule numbers and ids across
    iterations (`'1, 2'`). Each value is prefixed with the separator and the first
    separator is cut off afterwards, which keeps the expression linear in the number
    of iterations. An unmatched iteration's value is NULL, and so is its prefixed
    form on every supported warehouse (`||`, or `concat()` on the MySQL family,
    yields NULL for a NULL operand), so `coalesce` drops it.
    """
    prefixed = [
        sqlalchemy.func.coalesce(
            sqlalchemy.literal(ITERATION_SEPARATOR, sqlalchemy.Text) + sqlalchemy.cast(value, sqlalchemy.Text),
            sqlalchemy.literal('', sqlalchemy.Text),
        )
        for value in values
    ]
    joined = prefixed[0]
    for value in prefixed[1:]:
        joined = joined + value
    return sqlalchemy.func.nullif(
        sqlalchemy.func.substring(joined, len(ITERATION_SEPARATOR) + 1, type_=sqlalchemy.Text),
        sqlalchemy.literal('', sqlalchemy.Text),
        type_=sqlalchemy.Text,
    )


def _latest_set_by_iteration(values: list[sqlalchemy.ColumnElement]) -> sqlalchemy.ColumnElement:
    """A target column's value from the latest iteration whose matched rule sets it.

    A rule holding one of `BLANK_RULE_VALUES` sets nothing, so a later iteration
    overrides an earlier one only where it has a value to give, and a text column
    every matched rule leaves blank reads `''` rather than whichever marker a rule
    happened to hold. A rule holding null sets nothing either, but leaves the column
    NULL, as it does with a single iteration; pandas has `''` there.

    A row no rule matched stays NULL.
    """
    latest_first = list(reversed(values))
    if not isinstance(values[0].type, sqlalchemy.String):
        # A non-text target column has no blank markers to read, only null, so the
        # latest iteration that carries a value wins and nothing needs unblanking.
        return sqlalchemy.func.coalesce(*latest_first)

    set_values = [
        sqlalchemy.case((value.in_(BLANK_RULE_VALUES), sqlalchemy.null()), else_=value)
        for value in latest_first
    ]
    blank_values = [
        sqlalchemy.case((value.in_(BLANK_RULE_VALUES), sqlalchemy.literal('', sqlalchemy.Text)))
        for value in latest_first
    ]
    return sqlalchemy.func.coalesce(*set_values, *blank_values)


def _apply_rules_by_iteration(cte_source: sqlalchemy.CTE, cte_rules: sqlalchemy.CTE,
                              iteration_whens: list[list[tuple]], rule_id_column: str,
                              target_columns: list[str]) -> sqlalchemy.Select:
    """Apply rules in several iterations under include_once, one row out per source row.

    Every iteration is evaluated against every source row, and its `CASE` picks the
    first of its rules that matches, as a single iteration does. Each iteration's
    matched rule is joined to the rules separately, and the row's rule number, rule
    id and target values are then combined across iterations, later ones overriding
    earlier ones, as the pandas engine does.

    One row per source row relies on the caller's rule ids being unique: each
    iteration joins on its matched id, so an id two rules share multiplies the row
    once per iteration that matched it.

    Args:
        cte_source: The source rows
        cte_rules: The rules, as `apply_rules` builds them
        iteration_whens: For each iteration in order, its `(predicate, rule id)` pairs in priority order
        rule_id_column: Column name containing the rule id
        target_columns: The target columns to apply rules on
    """
    iteration_whens = [whens for whens in iteration_whens if whens]
    if not iteration_whens:
        raise SQLExpressionError('There are no rules to apply in any iteration')

    rule_id_labels = [f'_iteration_{position}_rule_id' for position in range(len(iteration_whens))]
    cte_applied_rules = sqlalchemy.select(
        *cte_source.columns,
        *[
            sqlalchemy.case(*whens, else_=None).label(label)
            for whens, label in zip(iteration_whens, rule_id_labels)
        ],
    ).cte('applied_rules')

    matched_rules = [cte_rules.alias(f'rules_{position}') for position in range(len(iteration_whens))]
    joined = cte_applied_rules
    for label, rules in zip(rule_id_labels, matched_rules):
        joined = joined.outerjoin(rules, cte_applied_rules.columns[label] == rules.columns[rule_id_column])

    return sqlalchemy.select(
        *[col for col in cte_applied_rules.columns if col.name not in rule_id_labels],
        sqlalchemy.cast(sqlalchemy.null(), sqlalchemy.TEXT).label('log'),
        _joined_by_iteration([rules.columns['rule_number'] for rules in matched_rules]).label('rule_number'),
        sqlalchemy.cast(sqlalchemy.null(), sqlalchemy.TEXT).label('rule'),
        _joined_by_iteration([cte_applied_rules.columns[label] for label in rule_id_labels]).label('rule_id'),
        *[
            _latest_set_by_iteration([rules.columns[target] for rules in matched_rules]).label(target)
            for target in target_columns
        ],
    ).select_from(joined)


def apply_rules(source_query: sqlalchemy.Select, df_rules: 'pandas.DataFrame', rule_id_column: str,
                target_columns: list[str] | None = None, include_once: bool = True, show_rules: bool = False,
                verbose: bool = True, unmatched_rule: str = 'UNMATCHED', condition_column: str = 'condition',
                iteration_column: str = 'iteration',
                logger: logging.Logger | None = None) -> tuple[sqlalchemy.CTE, sqlalchemy.Select]:
    """
    If include_once is True, then condition n+1 only applied to records left after condition n.
    Adding target column(s), plural, because we'd want to only run this operation once, even
    if we needed to set multiple columns.

    With include_once and more than one iteration, each source row comes out once:
    later iterations override the target values earlier ones set, and the row's
    rule numbers and ids are joined across iterations as text (`'1, 2'`), as the
    pandas engine writes them. A single iteration keeps `rule_number` an integer.
    This needs the caller's rule ids to be unique; see `_apply_rules_by_iteration`.

    Args:
        source_query (sqlalchemy.Select): The Query to apply rules on
        df_rules (pandas.DataFrame): A list of rules to apply
        rule_id_column (str): Column name containing the rule id
        target_columns (list of str, optional): The target columns to apply rules on.
        include_once (bool, optional): Should records that match multiple rules
            be included ONLY once? Defaults to `True`
        show_rules (bool, optional): Display the rules in the result data? Defaults to `False`
        verbose (bool, optional): Display the rules in the log messages? Defaults
            to `True`.  This is not overly heavier than leaving it off, so we probably should
            always leave it on unless logging is off altogether.
        unmatched_rule (str, optional): Default rule to write in cases of records not matching any rule
        condition_column (str, optional): Column name containing the rule condition, defaults to 'condition'
        logger (object, optional): Logger to record any output

    Returns:
        tuple:
            sqlalchemy.Selectable: cte of the rules
            sqlalchemy.Selectable: SQLAlchemy query to apply the rules
    """
    # imports pandas, which the rest of this module does without
    from plaidcloud.utilities.data_helpers import text_as_object

    target_columns = target_columns or ['value']
    df_rules = text_as_object(df_rules.reset_index(drop=True))
    df_rules['rule_number'] = df_rules.index
    if iteration_column not in df_rules.columns:
        df_rules[iteration_column] = 1

    cte_source = source_query.cte('source')
    # make the rules a values clause CTE => WITH cte_rules as select * from values( (rule1,), (rule2,)
    cte_rules = sqlalchemy.select(
        sqlalchemy.values(
            *[sqlalchemy.column(col, sqlalchemy_from_dtype(df_rules[col].dtype)) for col in df_rules.columns],
            name="rule_values",
        ).data(
            df_rules.values
        )
    ).cte('rules')

    iterations = list(set(df_rules[iteration_column]))
    iterations.sort()
    iteration_selects = []

    def rule_predicate(rule: 'pandas.Series') -> sqlalchemy.ColumnElement:
        """Compile a rule's condition, rejecting one that renders to no SQL at all.

        The filter on `valid_rules` only checks the condition *text*. A condition
        that is non-empty text but compiles to nothing (`and_()`) does not fail
        here: under `include_once` it makes `case()` emit `WHEN  THEN <id>`,
        which the warehouse cannot parse, and without it SQLAlchemy drops the
        `WHERE` entirely so the rule matches every row and the allocation
        silently completes with wrong numbers (sc-23440).
        """
        predicate = eval_rule(rule[condition_column], variables={}, tables=[cte_source])
        try:
            renders = predicate is not None and bool(str(predicate).strip())
        except Exception:
            # `str()` compiles under the *default* dialect, and a construct whose
            # compiler is dialect-specific raises there — with anything it likes
            # (CompileError, but also NotImplementedError, e.g. slice_string).
            # The only question here is whether the predicate rendered to nothing,
            # and a failed render is never an empty one, so let it through: if the
            # expression really is broken it fails again at execution against the
            # dialect that has to run it, with a message about that dialect.
            renders = True
        if not renders:
            raise SQLExpressionError(
                f'Rule {rule[rule_id_column]!r} has a condition that compiles to no SQL, so it '
                f'would either produce an unparseable statement or match every row: '
                f'{rule[condition_column]!r}'
            )
        return predicate

    def valid_rules_in(iteration: int) -> 'pandas.DataFrame':
        """The rules of one iteration that are included and have a condition to compile."""
        return df_rules[
            (df_rules[iteration_column] == iteration)
            & (df_rules['include'].eq(True))
            & (df_rules[condition_column].notnull())
            & (df_rules[condition_column] != '')
        ]

    if include_once and len(iterations) > 1:
        iteration_whens = [
            [(rule_predicate(rule), rule[rule_id_column]) for index, rule in valid_rules_in(iteration).iterrows()]
            for iteration in iterations
        ]
        return cte_rules, _apply_rules_by_iteration(
            cte_source, cte_rules, iteration_whens, rule_id_column, target_columns,
        )

    for iteration in iterations:
        valid_rules = valid_rules_in(iteration)
        if include_once:
            iteration_selects.append(
                sqlalchemy.select(
                    *[col for col in cte_source.columns],
                    sqlalchemy.case(
                        *[
                            (rule_predicate(rule), rule[rule_id_column])
                            for index, rule in valid_rules.iterrows()
                        ],
                        else_=None,
                    ).label('rule_id')
                )#.label(f'iteration_{iteration}')
            )
        else:
            rule_selects = []
            for index, rule in valid_rules.iterrows():
                rule_selects.append(
                    sqlalchemy.select(
                        *[col for col in cte_source.columns],
                        sqlalchemy.literal(rule[rule_id_column]).label('rule_id')
                    ).where(
                        rule_predicate(rule),
                    )
                )
            iteration_selects.append(
                sqlalchemy.union_all(*rule_selects)#.label(f'iteration_{iteration}')
            )

    applied_rules_select = sqlalchemy.union_all(*iteration_selects)
    cte_applied_rules = applied_rules_select.cte('applied_rules')

    final_select = sqlalchemy.select(
        *[col for col in cte_applied_rules.columns if col.name != 'rule_id'],
        sqlalchemy.func.cast(sqlalchemy.null(), sqlalchemy.TEXT).label('log'),
        cte_rules.columns['rule_number'],
        cte_rules.columns['rule'] if False else sqlalchemy.func.cast(sqlalchemy.null(), sqlalchemy.TEXT).label('rule'),
        sqlalchemy.func.cast(cte_applied_rules.columns['rule_id'], sqlalchemy.TEXT).label('rule_id'),
        *[cte_rules.columns[t] for t in target_columns]
    ).select_from(
        sqlalchemy.join(
            cte_applied_rules,
            cte_rules,
            cte_applied_rules.columns['rule_id'] == cte_rules.columns[rule_id_column],
            isouter=True,
        )
    )

    return cte_rules, final_select


# ---------------------------------------------------------------------------
# frame_join_multi helpers
#
# These are imported by the workflow-runner executor for the `frame_join_multi`
# transform. They are also imported by plaid's save-time validator hook for
# config validation. See PLAN_multi_table_join_step.md for full design.
# ---------------------------------------------------------------------------

_FJM_COLUMN_REF_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*')


def _fjm_resolve_column(expr: str, tables_by_alias: dict) -> sqlalchemy.ColumnElement:
    """Resolve an `alias.column` string to a sqlalchemy column.

    Caller is responsible for having validated `expr` matches the column-ref regex.
    Raises SQLExpressionError if alias or column is missing (or expr is malformed).
    """
    # Defense in depth — the validator's regex enforces the dot, but bypass paths
    # (flashback restore of pre-validator configs, hand-edited configs) could reach here
    # with a no-dot string; tuple unpacking on `split` would raise ValueError otherwise.
    if '.' not in expr:
        raise SQLExpressionError(f"edge predicate column reference missing alias prefix: {expr!r}")
    alias, col = expr.split('.', 1)
    if alias not in tables_by_alias:
        raise SQLExpressionError(f"edge predicate references unknown alias {alias!r}")
    table = tables_by_alias[alias]
    if col not in table.columns:
        raise SQLExpressionError(f"edge predicate references unknown column {alias}.{col}")
    return table.columns[col]


def _fjm_resolve_bound(value, tables_by_alias: dict):
    """A BETWEEN bound is either a column reference (alias.col) or a primitive literal. Mirrors
    the validator's `_is_column_ref`: a `<known alias>.` prefix makes it a column."""
    if isinstance(value, str) and (
        _FJM_COLUMN_REF_RE.fullmatch(value)
        or ('.' in value and value.partition('.')[0] in tables_by_alias)
    ):
        return _fjm_resolve_column(value, tables_by_alias)
    return sqlalchemy.literal(value)


def edge_predicate(edge: dict, tables_by_alias: dict, dialect: str | None = None) -> sqlalchemy.ColumnElement:
    """Build a sqlalchemy predicate from a frame_join_multi edge's conditions.

    Returns an AND of the per-condition predicates. Caller (the executor) is responsible
    for using this as the ON clause of a JOIN / OUTERJOIN. Callers must NOT pass `expr`-mode
    or any operator outside the closed 13-op set — the validator rejects those at save time
    and the executor re-runs the validator, so this function may assume well-formed input.

    All user-supplied literals (`pattern`, `in_values`, `between_low`, scalar `right_expr`) are
    bound via `sqlalchemy.literal(...)` so they become parameterized binds. Nothing in this
    function calls `text()`, `eval`, or string-formats user input into SQL.

    Args:
        edge: dict with `conditions` (list of {operator, left_expr, ...}).
        tables_by_alias: maps `alias` to a sqlalchemy `Table` or `Subquery` whose `.columns`
            attribute exposes named columns.
        dialect: reserved for future dialect-specific dispatch; unused today (all 13 operators
            compile the same way on StarRocks and Databend).
    """
    if dialect is not None:
        # Currently no operator in the 13-op set needs dialect dispatch. Keep the arg for the
        # future (e.g., if <=> NULL-safe equality is added back, Databend may need emulation).
        pass

    predicates = []
    for c in edge.get('conditions', []):
        op = c['operator']
        left = _fjm_resolve_column(c['left_expr'], tables_by_alias)

        if op == '=':
            predicates.append(left == _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == '<>':
            predicates.append(left != _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == '<':
            predicates.append(left < _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == '<=':
            predicates.append(left <= _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == '>':
            predicates.append(left > _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == '>=':
            predicates.append(left >= _fjm_resolve_column(c['right_expr'], tables_by_alias))
        elif op == 'IS NULL':
            predicates.append(left.is_(None))
        elif op == 'IS NOT NULL':
            predicates.append(left.isnot(None))
        elif op == 'IN':
            predicates.append(left.in_([sqlalchemy.literal(v) for v in c['in_values']]))
        elif op == 'NOT IN':
            predicates.append(~left.in_([sqlalchemy.literal(v) for v in c['in_values']]))
        elif op == 'LIKE':
            predicates.append(left.like(sqlalchemy.literal(c['pattern'])))
        elif op == 'NOT LIKE':
            predicates.append(~left.like(sqlalchemy.literal(c['pattern'])))
        elif op == 'BETWEEN':
            low = _fjm_resolve_bound(c['between_low'], tables_by_alias)
            high = _fjm_resolve_bound(c['right_expr'], tables_by_alias)
            predicates.append(left.between(low, high))
        else:
            raise SQLExpressionError(f"edge predicate: unsupported operator {op!r}")

    return sqlalchemy.and_(*predicates)


def topo_sort_edges(edges: list[dict], root: str) -> list[dict]:
    """Return edges in BFS-discovery order from `root`.

    The validator guarantees a valid tree (no cycles, no diamonds, every alias reachable),
    so this is a straightforward BFS. The executor's tree-fold loop requires `from_alias` of
    each edge to already be in the joined accumulator — topo order from root guarantees this.

    Defense in depth: the validator already asserts tree validity. This function tolerates
    out-of-order YAML / hand-edited configs by re-deriving the order; it would raise only
    if the validator was bypassed and the tree is malformed.
    """
    edges_by_from: dict[str, list[dict]] = {}
    for e in edges:
        edges_by_from.setdefault(e['from_alias'], []).append(e)

    visited = {root}
    queue = [root]
    ordered: list[dict] = []
    while queue:
        node = queue.pop(0)
        for e in edges_by_from.get(node, ()):
            if e['to_alias'] in visited:
                raise SQLExpressionError(
                    f"topo_sort_edges: cycle or diamond detected at edge to {e['to_alias']!r}"
                )
            visited.add(e['to_alias'])
            queue.append(e['to_alias'])
            ordered.append(e)

    if len(ordered) != len(edges):
        raise SQLExpressionError(
            f"topo_sort_edges: {len(edges) - len(ordered)} edges unreachable from root {root!r}"
        )
    return ordered


def check_cartesian_explosion(
    sources: list[dict],
    edges: list[dict],
    row_count_fn,
    row_limit: int,
    hard_limit: int = 500_000_000_000,
) -> None:
    """Walk the join tree and reject if cross-joins or zero-condition edges produce too many rows.

    Mirrors `workflow-runner/frame_join_inner.py:65-98` for binary inner joins, extended to N tables.
    For any edge where the cumulative cartesian product would exceed the limit, raises
    SQLExpressionError with a clear message. Validator-side rules (zero conditions only allowed
    for `cross`) already ensure most cartesian risks are explicit.

    Args:
        sources: list of {alias, source} dicts from config.
        edges: list of edges (any order; topo-sorted internally).
        row_count_fn: callable(table_id) -> int. Caller (executor) wraps
            `self.rpc.analyze.table.table(...).get('row_count', 0)`. Tests pass a mock.
        row_limit: per-step soft limit; raises if cumulative exceeds this.
        hard_limit: absolute ceiling; raises regardless of caller-specified row_limit.

    Raises:
        SQLExpressionError with message naming the offending edge.
    """
    limit = min(row_limit, hard_limit)
    row_counts_by_alias = {s['alias']: row_count_fn(s['source']) or 0 for s in sources}
    ordered = topo_sort_edges(edges, sources[0]['alias'])

    cumulative = row_counts_by_alias[sources[0]['alias']]
    for e in ordered:
        child_rows = row_counts_by_alias[e['to_alias']]
        # For non-cross joins with conditions, the executor's predicate filters down; we can't
        # statically estimate the post-predicate cardinality. We only flag cross / zero-condition
        # edges where the product is the actual upper bound the engine will see.
        is_unbounded = (e['join_type'] == 'cross') or not e.get('conditions')
        if is_unbounded:
            cumulative *= max(child_rows, 1)
            if cumulative > limit:
                raise SQLExpressionError(
                    f"cartesian explosion: cross/unfiltered join at edge "
                    f"{e['from_alias']!r} -> {e['to_alias']!r} would produce "
                    f"{cumulative} rows, exceeding limit {limit}"
                )
        # For filtered joins, we don't update cumulative (predicates make the estimate meaningless).
