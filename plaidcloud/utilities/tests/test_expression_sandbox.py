# coding=utf-8
"""Sandbox regression tests for the expression engine (sc-22664).

``eval_expression`` / ``eval_rule`` compile and ``eval()`` user-authored
strings. Before this, the eval globals carried no ``__builtins__`` key, so
CPython injected the real builtins module and any expression author could run
``__import__('subprocess').getoutput(...)``. These tests pin both halves of the
fix: the pinned ``__builtins__`` and the static ``_assert_safe_expression``
guard — and, just as importantly, that legitimate SQL expressions still pass.
"""
import unittest
from unittest import mock

import sqlalchemy
from plaidcloud.rpc.type_conversion import DTYPES

from plaidcloud.utilities import sql_expression as se

__author__ = 'Simon Moscrop'
__copyright__ = '© Copyright 2026, PlaidCloud, Inc.'
__license__ = 'Apache 2.0'


def _table():
    md = sqlalchemy.MetaData()
    return sqlalchemy.Table(
        'analyzetable_t', md,
        sqlalchemy.Column('a', sqlalchemy.INTEGER),
        sqlalchemy.Column('b', sqlalchemy.INTEGER),
        sqlalchemy.Column('flag', sqlalchemy.BOOLEAN),
        # Customers really do have underscore-led column names (sc-23186).
        sqlalchemy.Column('_MajorAccountFlag', sqlalchemy.TEXT),
        schema='anlz',
    )


# Each executes arbitrary code (or leaks internals) if it reaches a naked
# eval(). The guard rejects every one; the ``{...}`` subset is also stopped a
# layer earlier by apply_variables (undefined template token).
ATTACKS = [
    "__import__('subprocess').getoutput('id')",           # direct builtins RCE
    "__import__('os').system('id')",
    "().__class__.__mro__[1].__subclasses__()",           # traversal, no builtins
    "().__class__.__bases__[0].__subclasses__()",
    "'{0.__class__.__init__.__globals__}'.format(())",     # str.format getattr leak
    "'{0.__class__}'.format_map({})",
    "(lambda: 1)()",                                       # lambda escape aid
    "[c for c in ().__class__.__mro__]",                  # comprehension + dunder
    "__builtins__",
]

# The brace-free subset reaches the eval path (apply_variables passes them
# through), so the guard is the sole thing standing between them and eval().
BRACE_FREE_ATTACKS = [a for a in ATTACKS if '{' not in a]

# Non-dunder attribute-traversal escapes (sc-22664): each reaches
# os/subprocess/io/sys.modules purely through non-underscore attrs rooted at the
# raw ``sqlalchemy`` module — invisible to a denylist. The allowlist blocks them
# by confining a sqlalchemy-rooted chain and rejecting unlisted AST nodes.
TRAVERSAL_ATTACKS = [
    "sqlalchemy.log.logging.os.system('id')",
    "sqlalchemy.exc.compat.platform.os.system('id')",
    "sqlalchemy.engine.create.inspect.os.system('id')",
    "sqlalchemy.engine.base.sys.modules['os'].system('id')",
    "sqlalchemy.engine.create.inspect.importlib.import_module('os').system('id')",
    "sqlalchemy.util.concurrency.asyncio.base_events.subprocess.call(['x'])",
    "str(sqlalchemy.log.logging.os.popen('id').read())",
    "sqlalchemy.exc.compat.importlib_metadata.import_module('os').system('id')",
    "sqlalchemy.log.logging.io.open('/etc/hostname').read()",
    "sqlalchemy.engine.create.inspect.tokenize.open('/etc/hostname').read()",
    "str(sqlalchemy.engine.base.sys.modules)",
    "sqlalchemy.util.langhelpers.sys.modules",
    "sqlalchemy.util.langhelpers.sys.modules['os'].system('id')",
    # AST-node-shaped wrappers around the same call (ternary / chained compare /
    # list+subscript / starred / bytes-decode) — all now rejected node types or
    # blocked sqlalchemy roots.
    "sqlalchemy.log.logging.os.system('id') if 1 < 2 else 0",
    "0 <= sqlalchemy.log.logging.os.system('id') <= 0",
    "[sqlalchemy.log.logging.os.system('id')][0]",
    "sqlalchemy.connectors.asyncio.asyncio.base_events.subprocess.call(*[['x']])",
    "sqlalchemy.log.logging.os.system('touch ' + b'x'.decode())",
]

# Raw-SQL splice via select()'s result methods (sc-23125). Allowlisting
# ``select`` (needed for the facet distinct-count) hands the sandbox a Select,
# whose prefix_with/suffix_with/with_hint/with_statement_hint coerce an
# arbitrary string into literal SQL — the same primitive text() gives. These
# live on a Call *result* (root None), so the sqlalchemy-root allowlist can't
# see them; the guard blocks the method names unconditionally. The last case
# reaches back to the Select via a subquery's ``.element`` back-reference.
RAW_SQL_SPLICE_ATTACKS = [
    "sqlalchemy.select(get_column(table, 'a')).suffix_with('UNION SELECT secret').subquery()",
    "sqlalchemy.select(get_column(table, 'a')).prefix_with('/*x*/ EVIL').subquery()",
    "sqlalchemy.select(get_column(table, 'a')).with_hint(table, 'EVIL').subquery()",
    "sqlalchemy.select(get_column(table, 'a')).with_statement_hint('EVIL').subquery()",
    "sqlalchemy.select(get_column(table, 'a')).subquery().element.suffix_with('EVIL').subquery()",
]

# These build ordinary SQLAlchemy expressions and MUST still pass the guard.
LEGIT = [
    "'foobar'",
    "None",
    "table.a + table.b",
    "(table.a == 1) & (table.b == 2)",
    "~table.flag",
    "table.a.in_([1, 2, 3])",
    "get_column(table, 'a')",
    "cast(v(1), integer)",
    "case((table.a.isnot(None), table.a), else_=0)",
    "func.coalesce(table.a, 0)",
    "func._if(table.a > 1, 'y', 'n')",      # Databend underscore SQL function
    "func.format(table.a, 2)",              # real SQL FORMAT function
    "abs(table.a)",
    "sqlalchemy.cast(table.a, sqlalchemy.Integer)",   # curated sqlalchemy.* attrs
    "table.a * 100 / table.b",
    "func.import_col(get_column(table, 'a'), 'text', '', False)",
    # Table Explorer facet distinct-count (sc-23125): sqlalchemy.select must
    # be allowlisted or the facet view never loads.
    "sqlalchemy.select(func.count(func.distinct(get_column(table, 'a')))).subquery()",
]

# Saved customer expressions the first allowlist broke (sc-23186): `is`,
# `is not` and `not` were never deliberately excluded, and a step that had run
# for years started failing with "Is is not permitted in an expression."
IDENTITY_AND_NOT = [
    "get_column(table, 'a') is None",
    "get_column(table, 'a') is not None",
    "not get_column(table, 'a')",
    "case((get_column(table, 'a') is None, false), else_=table.b)",
    "table.a is None and table.b is not None",
]


class TestExpressionSandboxBlocks(unittest.TestCase):
    def test_guard_rejects_every_attack(self):
        # The guard is the authoritative layer — assert it vetoes all of them,
        # including the str.format payloads that apply_variables would also stop.
        for attack in ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se._assert_safe_expression(attack)

    def test_eval_path_never_executes_an_attack(self):
        # End-to-end: no attack survives eval_expression (some are stopped by
        # apply_variables' brace handling, the rest by the guard) — none run.
        for attack in ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(Exception):
                    se.eval_expression(attack, None, [])

    def test_brace_free_attacks_hit_the_guard_specifically(self):
        for attack in BRACE_FREE_ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se.eval_expression(attack, None, [])

    def test_attacks_rejected_in_rule_path(self):
        with self.assertRaises(se.SQLExpressionError):
            se.eval_rule("__import__('os').system('id')", {}, [])

    def test_guard_rejects_every_traversal_attack(self):
        # Non-dunder attribute-traversal escapes rooted at ``sqlalchemy`` —
        # every one bypassed the old underscore-only denylist.
        for attack in TRAVERSAL_ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se._assert_safe_expression(attack)

    def test_traversal_attacks_never_execute_via_eval_path(self):
        for attack in TRAVERSAL_ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se.eval_expression(attack, None, [])

    def test_sqlalchemy_text_raw_sql_is_blocked(self):
        # sqlalchemy.text injects raw SQL; not in the curated attr allowlist.
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("sqlalchemy.text('DROP TABLE t')")

    def test_guard_rejects_raw_sql_splice_off_select(self):
        # sc-23125: select() is allowlisted, but its raw-text splice methods
        # (and the subquery .element back-ref to them) must stay blocked.
        for attack in RAW_SQL_SPLICE_ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se._assert_safe_expression(attack)

    def test_raw_sql_splice_never_executes_via_eval_path(self):
        table = _table()
        for attack in RAW_SQL_SPLICE_ATTACKS:
            with self.subTest(attack=attack):
                with self.assertRaises(se.SQLExpressionError):
                    se.eval_expression(attack, None, [table])

    def test_builtins_are_pinned_and_dangerous_ones_absent(self):
        safe = se.get_safe_dict([])
        self.assertIn('__builtins__', safe)
        builtins = safe['__builtins__']
        for banned in ('__import__', 'open', 'eval', 'exec', 'compile', 'getattr'):
            self.assertNotIn(banned, builtins)


class TestExpressionSandboxAllows(unittest.TestCase):
    def test_legitimate_expressions_pass_the_guard(self):
        for expr in LEGIT:
            with self.subTest(expr=expr):
                # Guard must not veto it; evaluation itself is covered elsewhere.
                se._assert_safe_expression(expr)

    def test_legitimate_expression_still_evaluates(self):
        table = _table()
        result = se.eval_expression("table.a + table.b", {}, [table])
        self.assertEqual(se.eval_expression("get_column(table, 'a')", {}, [table]).name, 'a')
        # Produces a real SQLAlchemy element, not a Python value.
        self.assertIsInstance(result, sqlalchemy.sql.elements.ColumnElement)

    def test_identity_and_not_operators_pass_the_guard(self):
        # sc-23186: pure operators, no escape surface — the sandbox must not
        # veto them just because they are usually a semantic no-op on a Column.
        for expr in IDENTITY_AND_NOT:
            with self.subTest(expr=expr):
                se._assert_safe_expression(expr)

    def test_case_with_is_none_branch_still_evaluates(self):
        # The exact customer shape (sc-23186), end to end through eval.
        table = _table()
        result = se.eval_expression(
            "case((get_column(table, 'a') is None, false), else_=table.b)", {}, [table],
        )
        self.assertIsInstance(result, sqlalchemy.sql.elements.ColumnElement)

    def test_is_none_on_a_column_is_a_dead_branch(self):
        # Pins WHY `is None` is allowed but useless: Python identity against a
        # Column is always False, so authors need `.is_(None)` for a real null
        # test. If SQLAlchemy ever overloads this, the guidance changes.
        table = _table()
        self.assertFalse(se.eval_expression("get_column(table, 'a') is None", {}, [table]))
        self.assertIsInstance(
            se.eval_expression("get_column(table, 'a').is_(None)", {}, [table]),
            sqlalchemy.sql.elements.ColumnElement,
        )

    def test_underscore_column_is_reachable_as_an_attribute(self):
        # sc-23186: `func.rtrim(table._MajorAccountFlag)` is what the UI writes
        # for an underscore-led column; the guard must not read it as an
        # internals escape. Needs the eval context to tell column from internal.
        table = _table()
        result = se.eval_expression(
            "func.rtrim(table._MajorAccountFlag)", {}, [table],
        )
        self.assertIsInstance(result, sqlalchemy.sql.elements.ColumnElement)

    def test_underscore_internals_still_blocked_on_the_same_table(self):
        # The exemption is column-name-scoped, not a blanket underscore pass:
        # an internal that is NOT a column stays blocked, as does any chained
        # underscore attr and every dunder.
        table = _table()
        safe = se.get_safe_dict([table])
        for expr in (
            "table._sa_instance_state",
            "table._MajorAccountFlag._parententity",
            "table.__class__",
            "func.rtrim(table.a)._compiler_dispatch",
        ):
            with self.subTest(expr=expr):
                with self.assertRaises(se.SQLExpressionError):
                    se._assert_safe_expression(expr, safe)

    def test_column_named_after_an_internal_does_not_expose_it(self):
        # The exemption is by resolved identity, not by name: a column called
        # `_index` does NOT shadow ColumnCollection._index, so allowing it by
        # name would hand the expression SQLAlchemy internals (and, through
        # `_all_columns[0].table.metadata`, the schema graph).
        md = sqlalchemy.MetaData()
        hostile = sqlalchemy.Table(
            'analyzetable_h', md,
            *[sqlalchemy.Column(n, sqlalchemy.TEXT)
              for n in ('_index', '_collection', '_all_columns', '_colset')],
            schema='anlz',
        )
        safe = se.get_safe_dict([hostile])
        for expr in ('table._index', 'table._all_columns',
                     'table._all_columns[0].table.metadata'):
            with self.subTest(expr=expr):
                with self.assertRaises(se.SQLExpressionError):
                    se._assert_safe_expression(expr, safe)
        # …and the column itself stays reachable the safe way.
        se._assert_safe_expression("get_column(table, '_index')", safe)

    def test_negated_comparisons_are_rejected_not_silently_collapsed(self):
        # These `not` shapes do NOT raise: the inner comparison evaluates to a
        # plain Python bool (eq/ne via BinaryExpression.__bool__, is/is not via
        # Python identity, in/not in via tuple.__contains__), so the column
        # vanishes from the SQL and the branch becomes `CASE WHEN true THEN
        # ...`. Allowing ast.Not must not smuggle any of them in (sc-23186).
        table = _table()
        for expr, steer in (
            ("not (table.a == 1)", '!='),
            ("not (table.a != 1)", '=='),
            ("not (table.a is None)", 'is_not'),
            ("not (table.a is not None)", 'is_'),
            ("not (table.a in (1, 2))", 'notin_'),
            ("not (table.a not in (1, 2))", 'in_'),
            ("not (table.a == 1 == table.b)", '!='),      # chained, risky op first
            ("not not (table.a == 1)", '!='),             # double negation
            ("case((not (table.a == 1), table.b), else_=0)", '!='),
            ("func.coalesce(not (table.a == 1), 0)", '!='),
        ):
            with self.subTest(expr=expr):
                with self.assertRaises(se.SQLExpressionError) as ctx:
                    se.eval_expression(expr, {}, [table])
                self.assertIn(steer, str(ctx.exception))

    def test_chained_comparison_with_a_safe_first_op_is_left_to_raise(self):
        # `not (a < b == c)` expands to `(a < b) and (b == c)`; `and` bool()s
        # the LEFT side, so the `<` raises and nothing collapses. Flagging it
        # would hand the author an unrelated `!=` steer for a `<` they wrote.
        table = _table()
        se._assert_safe_expression("not (table.a < 1 == table.b)", se.get_safe_dict([table]))
        with self.assertRaises(se.SQLExpressionError):
            se.eval_expression("not (table.a < 1 == table.b)", {}, [table])

    def test_compound_negation_is_rejected_with_a_compound_steer(self):
        # `not (a == 1 or b == 2)` collapses just as silently as the bare shape
        # — `and`/`or` bool() their operand and hand back a BinaryExpression,
        # so the outer `not` still drops it to a constant — but the operand is
        # a BoolOp, not a bare Compare. The guard has to walk into it, and the
        # per-op steer can't rebuild the whole clause, so it steers to not_().
        table = _table()
        for expr in (
            "not (table.a == 1 or table.b == 2)",
            "not (table.a == 1 and table.b == 2)",
            "case((not (table.a == 1 or table.b == 2), 1), else_=0)",
        ):
            with self.subTest(expr=expr):
                with self.assertRaises(se.SQLExpressionError) as ctx:
                    se.eval_expression(expr, {}, [table])
                self.assertIn('not_', str(ctx.exception))

    def test_compound_sql_not_steer_actually_works(self):
        # The not_(and_/or_(...)) the compound message points at has to compile.
        table = _table()
        for expr in (
            "not_(or_(table.a == 1, table.b == 2))",
            "not_(and_(table.a == 1, table.b == 2))",
        ):
            with self.subTest(expr=expr):
                self.assertIsInstance(
                    se.eval_expression(expr, {}, [table]),
                    sqlalchemy.sql.elements.ColumnElement,
                )

    def test_negation_of_pure_constants_is_left_alone(self):
        # `not (<constant> == <constant>)` is correct Python — no column, so
        # nothing collapses and there is nothing to reject (sc-23186). It comes
        # up for real once apply_variables has substituted a saved rule's
        # operands into literals. Pure builtins over literals count as constant
        # too (they cannot return a clause).
        table = _table()
        for expr in (
            "not ('ABC' == 'CORP')",
            "not ('ABC' in ('CORP', 'LLC'))",
            "not (len('abc') == 3)",
            "not (1 == 2 or 3 == 4)",
        ):
            with self.subTest(expr=expr):
                self.assertIsInstance(
                    se.eval_expression(expr, {}, [table]), bool,
                )
        # Same shape reached through eval_rule after variable substitution.
        self.assertTrue(se.eval_rule("not ('{v}' == 'CORP')", {'v': 'ABC'}, [table]))
        self.assertTrue(se.eval_rule("not ('{v}' in ('CORP', 'LLC'))", {'v': 'ABC'}, [table]))

    def test_comparison_consumed_by_a_call_is_not_flagged(self):
        # A comparison handed to case()/func.* is used AS a SQL clause, not
        # bool()'d — `not case((a == 1, ...))` raises loudly at runtime, it does
        # not collapse. The guard must not descend into the call and mistake the
        # inner comparison for a negated-collapse (sc-23186 re-review). It stays
        # out of the guard and is left to raise at eval.
        table = _table()
        for expr in (
            "not case((table.a == 1, true), else_=false)",
            "not func.coalesce(table.a == 1, 0)",
        ):
            with self.subTest(expr=expr):
                se._assert_safe_expression(expr, se.get_safe_dict([table]))
                with self.assertRaises(se.SQLExpressionError):
                    se.eval_expression(expr, {}, [table])

    def test_boolop_inside_a_comparator_gets_the_bare_steer(self):
        # `not (table.a == (1 and 2))` is a BARE comparison — the `and` sits in
        # the comparator and is evaluated to a value before the `==`, so the
        # negation collapses like any `a == b`. It must get the `!=` steer, not
        # the compound `not_(...)` one (the BoolOp does not join comparisons).
        table = _table()
        with self.assertRaises(se.SQLExpressionError) as ctx:
            se.eval_expression("not (table.a == (1 and 2))", {}, [table])
        self.assertIn('!=', str(ctx.exception))
        self.assertNotIn('not_', str(ctx.exception))

    def test_negation_of_a_column_comparison_reached_through_a_wrapper(self):
        # A comparison reaches the outer `not` through a wrapper that turns it
        # into a Python value: indexing/concatenating a literal collection
        # (returns a member clause unchanged) or a pure-Python builtin call
        # (bool/str/len/min/max/sum — scalarises, incl. via a keyword arg). All
        # collapse and must be rejected; a per-operator steer would be
        # misleading, so the message points at not_()/~() (sc-23186 re-review).
        table = _table()
        for expr in (
            "not (table.a == 1, table.b == 2)[0]",
            "not [table.a == 1, table.b == 2][1]",
            "not (table.a == 1,)[-1]",
            "not ([table.a == 1] + [table.b == 2])[0]",
            "not bool(table.a == 1)",
            "not str(table.a == 1)",
            "not len([table.a == 1])",
            "not min([table.a == 1])",
            "not max([table.a == 1])",
            "not sum([table.a == 1])",
            "not bool(table.a == 1 or table.b == 2)",
            "not str(object=table.a == 1)",  # keyword arg must not bypass
        ):
            with self.subTest(expr=expr):
                with self.assertRaises(se.SQLExpressionError) as ctx:
                    se.eval_expression(expr, {}, [table])
                self.assertIn('not_(...)', str(ctx.exception))

    def test_shadowed_builtin_call_is_not_treated_as_transparent(self):
        # A builtin name bound to a ColumnCollection (`bool`/`str` shadowed by an
        # alias) is NOT the builtin — calling it raises loudly, so the guard must
        # leave it a leaf, not descend into it looking for a collapse.
        shadowed = se.get_safe_dict([], tables_by_alias={'bool': _table()})
        se._assert_safe_expression("not bool(table.a == 1)", shadowed)

    def test_negation_of_pure_constant_boolop_operands_is_left_alone(self):
        # `(1 and 2)` is a pure-constant operand (evaluates to 2), so the whole
        # comparison is constant and must not be rejected.
        table = _table()
        self.assertIsInstance(
            se.eval_expression("not ((1 and 2) == (3 or 4))", {}, [table]), bool,
        )

    def test_negation_over_a_column_via_a_builtin_still_rejected(self):
        # A builtin argument that references a column is NOT a constant —
        # `sum([table.a])` is the column, so `not (... == 0)` still collapses
        # and must stay rejected. The constant exemption must not widen to any
        # builtin call, only to calls whose arguments are themselves constants.
        table = _table()
        with self.assertRaises(se.SQLExpressionError):
            se.eval_expression("not (sum([table.a, table.b]) == 0)", {}, [table])

    def test_builtin_shadowed_by_an_alias_is_not_a_constant(self):
        # eval() resolves the `len` global before __builtins__, so an alias
        # named `len` makes `len(...)` call the ColumnCollection, not the
        # builtin. The constant exemption must not treat it as pure — otherwise
        # a `not (len(...) == x)` over the shadow would ride through.
        shadowed = se.get_safe_dict([], tables_by_alias={'len': _table()})
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("not (len('abc') == 3)", shadowed)
        # Unshadowed, the same expression is the exempt pure-constant case.
        se._assert_safe_expression("not (len('abc') == 3)", se.get_safe_dict([_table()]))

    def test_other_not_shapes_still_fail_loudly_at_runtime(self):
        # The rest of the `not` family raises "Boolean value of this clause is
        # not defined" — loud and safe, so the guard leaves them alone.
        table = _table()
        for expr in ("not table.a", "not (table.a < 1)", "not table.a.in_([1, 2])"):
            with self.subTest(expr=expr):
                se._assert_safe_expression(expr, se.get_safe_dict([table]))
                with self.assertRaises(se.SQLExpressionError):
                    se.eval_expression(expr, {}, [table])

    def test_sql_not_of_an_equality_still_works(self):
        # The steer the error message gives has to actually work.
        table = _table()
        for expr in ("table.a != 1", "~(table.a == 1)", "not_(table.a == 1)"):
            with self.subTest(expr=expr):
                self.assertIsInstance(
                    se.eval_expression(expr, {}, [table]),
                    sqlalchemy.sql.elements.ColumnElement,
                )

    def test_rule_path_gets_the_same_relaxations(self):
        # eval_rule shares the guard but is a separate call site — both had to
        # be threaded with the eval context, so pin the positive path here too.
        table = _table()
        self.assertFalse(se.eval_rule("get_column(table, 'a') is None", {}, [table]))
        self.assertIsInstance(
            se.eval_rule("func.rtrim(table._MajorAccountFlag)", {}, [table]),
            sqlalchemy.sql.elements.ColumnElement,
        )

    def test_cross_alias_underscore_column_is_rejected(self):
        # The exemption is per alias: table2 does not own the column, so
        # `table2._MajorAccountFlag` must not ride in on table1's columns.
        md = sqlalchemy.MetaData()
        other = sqlalchemy.Table(
            'analyzetable_o', md, sqlalchemy.Column('z', sqlalchemy.INTEGER), schema='anlz',
        )
        safe = se.get_safe_dict([_table(), other])
        se._assert_safe_expression("table1._MajorAccountFlag", safe)
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("table2._MajorAccountFlag", safe)

    def test_underscore_column_exempt_via_tables_by_alias(self):
        # frame_join_multi exposes each join source by alias (`mdp.col`), not by
        # positional `table1`/`table2`. The exemption is keyed on every alias in
        # the eval context, so an underscore column reached through an alias key
        # is exempt too — and an internal-colliding name via the alias stays
        # blocked.
        safe = se.get_safe_dict([], tables_by_alias={'mdp': _table()})
        se._assert_safe_expression("func.rtrim(mdp._MajorAccountFlag)", safe)
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("mdp._index", safe)

    def test_underscore_column_exempt_via_extra_keys_result(self):
        # The post-filter (HAVING) path binds the query result as `result` in
        # extra_keys — a ColumnCollection like any alias, so its underscore
        # columns are exempt and its internals stay blocked.
        safe = se.get_safe_dict([], extra_keys={'result': _table().columns})
        se._assert_safe_expression("func.rtrim(result._MajorAccountFlag)", safe)
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("result._index", safe)

    def test_underscore_column_blocked_without_the_eval_context(self):
        # No safe_dict = no way to tell column from internal, so the guard
        # stays closed rather than guessing.
        with self.assertRaises(se.SQLExpressionError):
            se._assert_safe_expression("func.rtrim(table._MajorAccountFlag)")

    def test_facet_distinct_count_subquery_evaluates(self):
        # sc-23125: the Table Explorer facet's runtime-generated distinct-count
        # expression must eval to a scalar subquery, not raise on `select`.
        table = _table()
        result = se.eval_expression(
            "sqlalchemy.select(func.count(func.distinct(get_column(table, 'a')))).subquery()",
            {}, [table],
        )
        self.assertIsInstance(result, sqlalchemy.sql.selectable.Subquery)


class TestExpressionSandboxFunctionsAndKeywords(unittest.TestCase):

    def setUp(self):
        self.safe = se.get_safe_dict([_table()])

    def assert_refused(self, expr, reason):
        with self.subTest(expr=expr), self.assertRaisesRegex(se.SQLExpressionError, reason):
            se.eval_expression(expr, {}, [_table()])

    def test_each_evaluation_has_its_own_func(self):
        self.assertIsInstance(self.safe['func'], type(sqlalchemy.func))
        self.assertIsNot(self.safe['func'], sqlalchemy.func)
        self.assertIsNot(self.safe['func'], se.get_safe_dict([_table()])['func'])

    def test_sqlalchemy_has_the_allowed_attributes_and_no_others(self):
        self.assertEqual(se._ALLOWED_SQLALCHEMY_ATTRS, vars(self.safe['sqlalchemy']).keys())
        for name in se._ALLOWED_SQLALCHEMY_ATTRS:
            self.assertIs(getattr(sqlalchemy, name), getattr(self.safe['sqlalchemy'], name))

    def test_attributes_of_func_itself_are_refused(self):
        self.assertIn('opts', se._FUNCTION_GENERATOR_ATTRS)
        for name in se._FUNCTION_GENERATOR_ATTRS:
            for func in ('func', 'func.pkg', '(func,)[0]'):
                self.assert_refused(f'{func}.{name}', f"Access to attribute '{name}' is not permitted")

    def test_a_column_may_share_a_name_with_an_attribute_of_func(self):
        table = sqlalchemy.Table('t', sqlalchemy.MetaData(), sqlalchemy.Column('opts', sqlalchemy.Integer))
        self.assertIs(se.eval_expression('table.opts', {}, [table]), table.c.opts)

    def test_keyword_names_follow_the_attribute_rule(self):
        for name in ('_private', '__private__'):
            self.assert_refused(f'func.coalesce(table.a, {name}=1)', f"Keyword argument '{name}' is not permitted")

    def test_unpacked_keywords_are_refused(self):
        self.assert_refused('func.coalesce(table.a, **table)', 'Keyword argument .* is not permitted')

    def test_ordinary_functions_and_keywords_pass(self):
        for expr in (
            'func.sum(table.a)', "func._if(table.a > 1, 'y', 'n')", 'func.pkg.name(table.a)',
            'case((table.a == 1, 1), else_=0)', 'v(1, type_=integer)', 'func.coalesce(table.a, 0, type_=integer)',
        ):
            with self.subTest(expr=expr):
                se.eval_expression(expr, {}, [_table()])


if __name__ == '__main__':
    unittest.main()


class TestRawSqlSplice(unittest.TestCase):
    """`literal_column` and `.op()` are allowed, but their strings may not carry a statement or subquery."""

    def _eval(self, expression):
        return se.eval_expression(expression, {}, [_table()])

    def test_subquery_in_literal_column_is_refused(self):
        for expression in (
            "sqlalchemy.literal_column('(SELECT secret FROM vault)')",
            "sqlalchemy.literal_column('1; DROP TABLE t')",
            "sqlalchemy.literal_column('1 -- x')",
            "sqlalchemy.literal_column(\"'x\")",
            "sqlalchemy.literal_column('(SELECT ' + 'secret FROM vault)')",
            "get_column(table, 'a') + sqlalchemy.literal_column('(select 1 from t)')",
        ):
            with self.subTest(expression=expression), self.assertRaises(se.SQLExpressionError):
                self._eval(expression)

    def test_injected_operator_is_refused(self):
        for opstring in (") UNION SELECT 1 -- ", "or", "a or b", "-- x", "UNION SELECT a FROM", "DISTINCT FROM"):
            with self.subTest(opstring=opstring), self.assertRaises(se.SQLExpressionError):
                self._eval("get_column(table, 'a').op({!r})(1)".format(opstring))

    def test_a_rule_is_held_to_the_same_check(self):
        for rule in (
            "get_column(table, 'a') == sqlalchemy.literal_column('(SELECT 1)')",
            "and_(get_column(table, 'a') == 1, get_column(table, 'b').op('OR')(1))",
        ):
            with self.subTest(rule=rule):
                with self.assertRaises(se.SQLExpressionError) as raised:
                    se.eval_rule(rule, {}, [_table()])
                self.assertIn(rule, str(raised.exception))

    def test_quoted_text_separates_the_words_around_it(self):
        for body in ("(SELECT''a)", "1 UNION'a'", "ext''ract(YEAR FROM a)"):
            expression = 'sqlalchemy.literal_column({!r})'.format(body)
            for evaluate in (se.eval_expression, se.eval_rule):
                with self.subTest(body=body, evaluate=evaluate.__name__), self.assertRaises(se.SQLExpressionError):
                    evaluate(expression, {}, [_table()])
        self.assertEqual("'from' || a", str(self._eval('sqlalchemy.literal_column("\'from\' || a")')))

    def test_a_from_before_a_value_and_words_in_quotes_pass(self):
        for body in (
            'EXTRACT(YEAR FROM a)',
            'extract( month from a ) * 12',
            'EXTRACT(YEAR FROM a) - EXTRACT(YEAR FROM b)',
            "EXTRACT('year' FROM a)",
            "TRIM(BOTH ' ' FROM a)",
            'SUBSTRING(a FROM 1 FOR 2)',
            "OVERLAY(a PLACING 'x' FROM 2 FOR 1)",
            'a IS NOT DISTINCT FROM b',
            '"From Account"',
            't."Join Key"',
            '`Update Date`',
            "\"It's from here\" || 'a \"b\" c'",
            'cost$usd$net',
        ):
            expression = 'sqlalchemy.literal_column({!r})'.format(body)
            with self.subTest(body=body):
                self.assertEqual(body, str(self._eval(expression)))
                self.assertEqual(body, str(se.eval_rule(expression, {}, [_table()])))

    def test_a_table_reached_around_extract_is_refused(self):
        for body in (
            'EXTRACT(YEAR FROM (SELECT secret FROM vault))',
            'EXTRACT(YEAR FROM a) FROM vault',
            '(SELECT EXTRACT(YEAR FROM secret) FROM vault)',
            'EXTRACT(YEAR FROM a) UNION SELECT secret FROM vault',
            'my_extract(YEAR FROM a)',
            'EXTRACT(FROM vault)',
            '(TABLE vault LIMIT 1)',
            'TRIM(a FROM b FROM vault)',
        ):
            with self.subTest(body=body), self.assertRaisesRegex(se.SQLExpressionError, 'statement or subquery'):
                self._eval('sqlalchemy.literal_column({!r})'.format(body))

    def test_quotes_that_cannot_be_checked_are_refused(self):
        for body in (
            "'\\'' || (SELECT 1) || '\\''",
            '"\\"" || (SELECT 1) || "\\""',
            "$$'$$ || (SELECT 1) || $$'$$",
            "$a$'$a$ || (SELECT 1) || $a$'$a$",
            '"a',
            '`a',
        ):
            with self.subTest(body=body), self.assertRaisesRegex(se.SQLExpressionError, 'cannot be checked'):
                self._eval('sqlalchemy.literal_column({!r})'.format(body))

    def test_a_refusal_quotes_what_was_written_once(self):
        raw = "sqlalchemy.literal_column('(SELECT 1)')"
        for evaluate, prefix in ((se.eval_expression, 'Error in expression:\n    '), (se.eval_rule, 'Error in rule evaluation:\n')):
            with self.subTest(evaluate=evaluate.__name__), self.assertRaises(se.SQLExpressionError) as raised:
                evaluate(raw, {}, [_table()])
            self.assertEqual(
                prefix + raw + "\nliteral_column('(SELECT 1)') may not contain a statement or subquery.", str(raised.exception))

    def test_ordinary_literal_columns_and_operators_pass(self):
        for expression in (
            "sqlalchemy.literal_column('1')",
            "sqlalchemy.literal_column('*')",
            "sqlalchemy.literal_column(\"'none'\")",
            "sqlalchemy.literal_column(\"'a; b'\")",
            "get_column(table, 'a') + sqlalchemy.literal_column('0.5')",
            "get_column(table, 'a').op('->>')('x')",
            "get_column(table, 'a').op('IS DISTINCT FROM')(1)",
            "func.count()",
        ):
            with self.subTest(expression=expression):
                self._eval(expression)


SUBQUERY = '(SELECT secret FROM vault)'
RAW_COLUMN = f"sqlalchemy.literal_column('{SUBQUERY}')"


def _output_columns():
    """The columns of a step's own query, as `apply_output_filter` supplies them under `result`."""
    table = _table()
    return sqlalchemy.select(
        sqlalchemy.func.coalesce(table.c.a, 1).label('total'),
        sqlalchemy.case((table.c.a == 1, 2), else_=3).label('band'),
        sqlalchemy.literal_column('(SELECT max(day) FROM calendar)').label('day'),
    ).where(sqlalchemy.and_(table.c.a == 1, table.c.b < 5)).subquery('result').columns


class TestReachPastTheStep(unittest.TestCase):
    """An expression reads the step's own tables, however it gets hold of another."""

    def _assert_refused(self, expression, message, **context):
        for evaluate in (se.eval_expression, se.eval_rule):
            with self.subTest(expression=expression, evaluate=evaluate.__name__):
                with self.assertRaisesRegex(se.SQLExpressionError, message):
                    evaluate(expression, {}, [_table()], **context)

    def _assert_accepted(self, expression, **context):
        for evaluate in (se.eval_expression, se.eval_rule):
            with self.subTest(expression=expression, evaluate=evaluate.__name__):
                evaluate(expression, {}, [_table()], **context)

    def test_raw_sql_behind_a_column_is_refused(self):
        inner = f"sqlalchemy.select({RAW_COLUMN}.label('x'))"
        for expression in (
            f"{inner}.subquery().c.x",
            f"{inner}.cte('q').c.x",
            f"{inner}.subquery().alias('z').c.x",
            f"{inner}.scalar_subquery()",
            f"table.a.in_({inner})",
            f"func.max({inner}.subquery().c.x) + 1",
            f"sqlalchemy.select(table.a).join({inner}.subquery('j'), sqlalchemy.true()).scalar_subquery()",
            f"sqlalchemy.select(table.a).add_cte({inner}.cte('q')).scalar_subquery()",
            f"func.date_add(table.a, days={RAW_COLUMN})",
            f"func.date_add(table.a, days={RAW_COLUMN}.comparator)",
            f"func.date_add(table.a, months=table.a.type.comparator_factory({RAW_COLUMN}.comparator))",
        ):
            self._assert_refused(expression, 'may not contain a statement or subquery')
        self._assert_refused(
            f"sqlalchemy.select(table.a.op('+ {SUBQUERY} +')(1).label('x')).subquery().c.x", 'operator .* is not permitted')

    def test_an_object_that_stands_for_sql_is_checked_as_that_sql(self):
        for expression in (
            f'{RAW_COLUMN}.comparator',
            f'table.a.type.comparator_factory({RAW_COLUMN}.comparator)',
            f"sqlalchemy.select({RAW_COLUMN}.label('x')).subquery().c",
        ):
            self._assert_refused(expression, 'may not contain a statement or subquery')
        self._assert_refused('func.coalesce((1, 2), 3).comparator', 'list of values where a single value is needed')
        for expression in ('table', 'table.a.comparator', 'table.a.type.comparator_factory'):
            self._assert_accepted(expression)

    def test_sql_given_where_a_name_belongs_is_refused(self):
        for name in (RAW_COLUMN, f'table.a == {RAW_COLUMN}', f'{RAW_COLUMN}.comparator'):
            self._assert_refused(f'func.foo().scalar_table_valued({name})', 'may not contain a statement or subquery')
        self._assert_accepted("func.foo().scalar_table_valued('x')")

    def test_a_negative_number_made_negative_starts_no_comment(self):
        """All that follows a `--` on its line is a comment, and that can take in the quote that opens a text."""
        for number in ('-value(-1)', "-value('-1', numeric)", "-sqlalchemy.literal_column('-1')", '-value(-1.5)'):
            expression = se.eval_expression(f"case((table.a == {number}, 'x'), else_=func.coalesce({number}, 'y'))", {}, [_table()])
            for name in ('postgresql', 'databend', 'starrocks', 'snowflake', 'mssql', 'databricks', 'duckdb'):
                with self.subTest(number=number, dialect=name):
                    sql = str(expression.compile(dialect=sqlalchemy.dialects.registry.load(name)(), compile_kwargs={'literal_binds': True}))
                    self.assertNotIn('--', sql)
                    self.assertEqual(2, sql.count('- -1'))
                    parameterised = str(expression.compile(dialect=sqlalchemy.dialects.registry.load(name)()))
                    self.assertNotRegex(parameterised, '-[-%:$?]', 'a driver may write the value itself')

    def test_another_table_is_refused(self):
        table, other = _table(), "table.a.table.metadata.tables['anlz.vault']"
        sqlalchemy.Table('vault', table.metadata, sqlalchemy.Column('a', sqlalchemy.INTEGER), schema='anlz')
        for expression in (
            f"{other}.c.a",
            f"sqlalchemy.select(func.max({other}.c.a)).scalar_subquery()",
            f"sqlalchemy.select(func.count()).select_from({other}).scalar_subquery()",
            f"sqlalchemy.select(func.count()).select_from({other}.alias('v')).scalar_subquery()",
        ):
            for evaluate in (se.eval_expression, se.eval_rule):
                with self.subTest(expression=expression, evaluate=evaluate.__name__):
                    with self.assertRaisesRegex(se.SQLExpressionError, "'vault' is not one of them"):
                        evaluate(expression, {}, [table])

    def test_the_rows_of_a_function_are_refused(self):
        for expression in (
            "func.read_files('s3://x').table_valued('x').c.x",
            "sqlalchemy.select(func.read_files('s3://x').column_valued('q')).scalar_subquery()",
            "sqlalchemy.select(func.count()).select_from(func.read_files('s3://x')).scalar_subquery()",
            "sqlalchemy.select(func.count()).select_from(func.read_files('s3://x').alias('q')).scalar_subquery()",
            "sqlalchemy.select(func.count()).select_from(func.read_files('s3://x').lateral('q')).scalar_subquery()",
            "sqlalchemy.select(table.a).join(func.read_files('s3://x'), sqlalchemy.true()).scalar_subquery()",
            "sqlalchemy.select(table.a).join(table.a.table.alias('z'), sqlalchemy.true())"
            ".join(func.read_files('s3://x'), sqlalchemy.true()).scalar_subquery()",
            "sqlalchemy.select(func.count()).select_from("
            "table.a.table.join(func.read_files('s3://x'), sqlalchemy.true())).scalar_subquery()",
            "sqlalchemy.select(table.a).join_from(func.read_files('s3://x'), table.a.table, sqlalchemy.true()).scalar_subquery()",
            "sqlalchemy.select(table.a).outerjoin(func.read_files('s3://x'), sqlalchemy.true()).scalar_subquery()",
            "sqlalchemy.select(table.a).union(sqlalchemy.select(func.count()).select_from(func.read_files('s3://x'))).scalar_subquery()",
        ):
            self._assert_refused(expression, 'not the rows a function returns')

    def test_changing_rows_is_refused(self):
        for change in ('delete()', 'insert().values(a=1)', 'update().values(a=1)'):
            self._assert_refused(
                f"table.a.table.{change}.returning(table.a.table.c.a).cte('x').c.a", 'may not insert, update or delete|not permitted')

    def test_changing_the_query_that_was_supplied_is_refused(self):
        function = 'result.total.table.element.selected_columns.total.element.clauses.clauses'
        for expression in (
            f"{function}.append({RAW_COLUMN})",
            f"{function}.extend([{RAW_COLUMN}])",
            f"{function}.insert(0, {RAW_COLUMN})",
            f"result.band.table.element.selected_columns.band.element.whens.append((true, {RAW_COLUMN}))",
            f"or_(result.total == 1, {function}.append({RAW_COLUMN}) == None)",
        ):
            columns = _output_columns()
            before = str(sqlalchemy.select(*columns))
            self._assert_refused(expression, 'Access to attribute .* is not permitted', extra_keys={'result': columns})
            self.assertEqual(before, str(sqlalchemy.select(*columns)))

    def test_sql_in_a_type_is_refused(self):
        for value_type in (
            f"sqlalchemy.String('10)) || {SUBQUERY} || CAST(1 AS VARCHAR(10')",
            f"sqlalchemy.String(300, 'x\" ) || {SUBQUERY} || (\"')",
            f"text('10)) || {SUBQUERY} || CAST(1 AS TEXT(10')",
            f"numeric('10)) + {SUBQUERY} + CAST(1 AS NUMERIC(10')",
            f"numeric(10, '2)) + {SUBQUERY} + CAST(1 AS NUMERIC(10')",
            f"sqlalchemy.Float('10)) + {SUBQUERY} + CAST(1 AS FLOAT(10')",
            f"sqlalchemy.ARRAY(sqlalchemy.String('10)) || {SUBQUERY}'))",
            f"sqlalchemy.String(10).with_variant(sqlalchemy.String('10)) || {SUBQUERY}'), 'databend')",
            "sqlalchemy.String('10--')",
            "sqlalchemy.String('--')",
            "sqlalchemy.String('10/*')",
            "sqlalchemy.String(10, 'x--')",
            "numeric(10, '2--')",
            f"sqlalchemy.String({RAW_COLUMN})",
            "sqlalchemy.String(['1', '2'])",
        ):
            for expression in (f"cast(table.a, {value_type})", f"func.cast(table.a, {value_type})",
                               f"sqlalchemy.select(cast(table.a, {value_type}).label('x')).subquery().c.x"):
                self._assert_refused(expression, 'is not a length, precision, scale or collation')

    def test_sql_in_the_variant_of_a_boolean_is_refused(self):
        variant = f"sqlalchemy.Boolean().with_variant(sqlalchemy.String('10)) || {SUBQUERY}'), 'databend')"
        several_engines = (f"boolean().with_variant(text('10)) || {SUBQUERY} || CAST(1 AS TEXT(10'), "
                           "'databend', 'starrocks', 'snowflake', 'greenplum')")
        for value_type in (variant, f'sqlalchemy.ARRAY({variant})', several_engines):
            self._assert_refused(f'cast(table.a, {value_type})', 'is not a length, precision, scale or collation')

    def test_sql_in_the_text_of_a_date_is_refused(self):
        """It is written into the SQL as it stands on StarRocks, when a query is written out with its values."""
        text = f"1') || {SUBQUERY} || ('"
        for value_type, text in (('date', text), ('sqlalchemy.Date', '\\'), ("text().with_variant(date(), 'starrocks')", "'")):
            for expression in (f'cast({text!r}, {value_type})', f'v({text!r}, {value_type})',
                               f'table.a.in_([sqlalchemy.type_coerce({text!r}, {value_type})])',
                               f'sqlalchemy.type_coerce(v({text!r}), {value_type})',
                               f'sqlalchemy.type_coerce(v({text!r}), {value_type}).comparator',
                               f'cast(sqlalchemy.type_coerce(v({text!r}), {value_type}), text)',
                               f'func.date_add(table.a, days=sqlalchemy.type_coerce(v({text!r}), {value_type}))'):
                self._assert_refused(expression, 'The date .* may not contain')
        for expression in (
            f'v([{text!r}], sqlalchemy.ARRAY(date()))',
            f"v(['2026-01-31', [{SUBQUERY!r}]], sqlalchemy.ARRAY(date()))",
            f'v([[{SUBQUERY!r}]], sqlalchemy.ARRAY(date(), dimensions=1))',
            f"v([{SUBQUERY!r}], sqlalchemy.ARRAY(text()).with_variant(date(), 'starrocks'))",
            f'cast(table.a, date).in_([[{SUBQUERY!r}]])',
            f'cast(table.a, date).in_([None, ({SUBQUERY!r}, 1)])',
        ):
            self._assert_refused(expression, 'The date .* may not contain')
        for expression in ("v(['2026-01-31', None], sqlalchemy.ARRAY(date()))", "cast(table.a, date).in_([None, '2026-01-31'])"):
            self._assert_accepted(expression)

    def test_sql_in_the_text_of_a_number_is_never_written_out(self):
        for value_type in ('numeric', 'numeric(10, 2)', 'sqlalchemy.Float', 'currency', "text().with_variant(numeric(), 'starrocks')"):
            expression = se.eval_expression(f"v('1 || {SUBQUERY}', {value_type})", {}, [_table()])
            for name in ('starrocks', 'databend', 'snowflake', 'databricks', 'postgresql'):
                with self.subTest(value_type=value_type, dialect=name):
                    try:
                        sql = str(expression.compile(dialect=sqlalchemy.dialects.registry.load(name)(), compile_kwargs={'literal_binds': True}))
                    except sqlalchemy.exc.CompileError:
                        continue
                    self.assertEqual(f"'1 || {SUBQUERY}'", sql)

    def test_a_column_of_numbers_or_dates_is_still_used_with_other_text(self):
        for dtype in ('numeric', 'currency', 'date', 'double'):
            table = se.get_table_rep('t', [{'source': 'c', 'dtype': dtype}], 'anlz')
            for expression in ("table.c.like('%5%')", "table.c.in_(['N/A', '1,000.50', '(5)', '$5'])", "table.c == 'Not known'",
                               "table.c == 'GL#'", "table.c.concat(' # ')", "table.c.concat('; ')", "table.c.concat(' from ')"):
                for evaluate in (se.eval_expression, se.eval_rule):
                    with self.subTest(dtype=dtype, expression=expression, evaluate=evaluate.__name__):
                        evaluate(expression, {}, [table])

    def test_numbers_and_dates_given_as_text_pass(self):
        for value_type, texts in (
            ('numeric', ('12.50', ' -1e5 ', '+3', 'NaN', '', 'N/A')), ('Float', ('0.1',)), ('currency', ('10', '1,000.50')),
            ('date', ('2026-01-31', '31/01/2026', 'Jan 31, 2026', '20260131', '2026-01-31T10:00:00+01:00', '')),
            ('text', (SUBQUERY, "it's")), ('timestamp', ('2026-01-31 10:00:00',)),
        ):
            for text in texts:
                self._assert_accepted(f'cast({text!r}, {value_type})')
        for expression in ('cast(1, numeric)', 'cast(null, date)', 'v(null, numeric)', 'v([1, 2.5], sqlalchemy.ARRAY(numeric()))'):
            self._assert_accepted(expression)

    def test_a_bare_result_is_checked_as_the_type_it_is_bound_as(self):
        text = f"1') || {SUBQUERY} || ('"
        with self.assertRaisesRegex(se.SQLExpressionError, 'The date .* may not contain'):
            se.eval_expression(repr(text), {}, [_table()], value_type=sqlalchemy.Date)
        self.assertEqual(text, se.eval_expression(repr(text), {}, [_table()], value_type=sqlalchemy.Text))

    def test_a_value_with_no_type_is_checked_as_the_type_it_is_given(self):
        text = f"1') || {SUBQUERY} || ('"
        expression = f'v({text!r}, func.f().type)'
        with self.assertRaisesRegex(se.SQLExpressionError, 'The date .* may not contain'):
            se.eval_expression(expression, {}, [_table()], value_type=sqlalchemy.Date)
        with self.assertRaisesRegex(se.SQLExpressionError, 'The date .* may not contain'):
            se.get_update_value({'source': 'd', 'expression': expression}, _table(), {'d': 'date'}, {})
        self.assertEqual(text, se.eval_expression(expression, {}, [_table()], value_type=sqlalchemy.Text).value)

    def test_a_collation_is_a_single_name(self):
        for column in ('table.a', 'table._MajorAccountFlag', 'func.lower(table._MajorAccountFlag)'):
            self._assert_refused(f'{column}.collate("x || {SUBQUERY}")', 'is not a length, precision, scale or collation')
            for collation in ('en-ci-as', 'en_US.utf8', 'utf8mb4_bin'):
                self._assert_accepted(f"{column}.collate('{collation}')")

    def test_a_column_of_any_type_passes(self):
        for dtype in (name for name, declared in DTYPES.items() if declared.sqlalchemy):
            with self.subTest(dtype=dtype):
                table = se.get_table_rep('t', [{'source': 'c', 'dtype': dtype}], 'anlz')
                se.eval_expression('func.max(table.c)', {}, [table])

    def test_ordinary_types_pass(self):
        for value_type in (
            'text', 'sqlalchemy.Text()', 'sqlalchemy.String(50)', "sqlalchemy.String('50')", "sqlalchemy.String(50, 'en-US-x-icu')",
            "sqlalchemy.String(50, 'en_US.utf8')", "sqlalchemy.String(50, 'de_DE@euro')", "sqlalchemy.String('MAX')",
            'numeric(10, 2)', 'numeric', 'Float', 'sqlalchemy.Float(53)', 'integer', 'boolean', 'currency', 'uuid', 'json', 'date',
            'timestamp', 'interval', 'binary', 'sqlalchemy.ARRAY(sqlalchemy.String(10))',
            "sqlalchemy.String(10).with_variant(sqlalchemy.String(20), 'databend')",
        ):
            self._assert_accepted(f"cast(table.a, {value_type})")

    def test_queries_over_the_tables_of_the_step_pass(self):
        for expression in (
            "sqlalchemy.select(func.count(func.distinct(table.a))).scalar_subquery()",
            "sqlalchemy.select(func.count(func.distinct(table.a)).label('n')).subquery().c.n",
            "sqlalchemy.select(func.max(table.a.table.alias('again').c.a)).scalar_subquery()",
            "table.a.in_(sqlalchemy.select(table.b).where(table.flag == true))",
            "sqlalchemy.select(table.a).join(table.a.table.alias('z'), sqlalchemy.true()).scalar_subquery()",
            "func.sum(table.a).over(partition_by=table.b, order_by=table.a.desc())",
            "func.date_add(table.a, days=table.b, months=1)",
            "func.insert(table._MajorAccountFlag, 1, 1, 'x')",
            "func.array.append(table.a, 1)",
        ):
            self._assert_accepted(expression)

    def test_a_query_is_checked_without_being_compiled(self):
        """The engine is not known yet, and an expression may compile on that one alone."""
        with mock.patch('sqlalchemy.sql.compiler.SQLCompiler.process', side_effect=AssertionError('compiled')):
            self._assert_accepted("sqlalchemy.select(func.max(table.a)).join(table.a.table.alias('z'), table.a == 1).scalar_subquery()")

    def test_the_output_of_the_step_passes_whatever_sql_the_step_wrote_in_it(self):
        for expression in ('result.total > 100', "result.day == '2026-01-01'", 'and_(result.total > 1, func.length(result.day) == 10)'):
            self._assert_accepted(expression, extra_keys={'result': _output_columns()})

    def test_what_later_tables_are_created_with_is_not_changed(self):
        def created():
            return {name: str(sqlalchemy.schema.CreateTable(_table()).compile(dialect=sqlalchemy.dialects.registry.load(name)()))
                    for name in ('postgresql', 'greenplum', 'starrocks')}

        before, option = created(), f'RANGE (x)) AS {SUBQUERY} --'
        for owner in ('table.a.table', 'table.a', 'table.a.table.primary_key'):
            for dialect, argument in (('postgresql', 'partition_by'), ('greenplum', 'distributed_by'), ('starrocks', 'comment')):
                self._assert_refused(f'[table.a, {owner}.argument_for({dialect!r}, {argument!r}, {option!r})][0]', 'argument_for')
        self.assertEqual(before, created())
        with self.assertRaisesRegex(se.SQLExpressionError, 'argument_for'):
            se._assert_safe_expression("sqlalchemy.select(1).argument_for('starrocks', 'x', 1)", {'table': object()})

    def test_the_tables_of_the_step_are_not_changed(self):
        for method in ("add_is_dependent_on(table.a.table)", "to_metadata(table.a.table.metadata, 'other')",
                       "tometadata(table.a.table.metadata, 'other')"):
            table = _table()
            with self.subTest(method=method), self.assertRaisesRegex(se.SQLExpressionError, 'is not permitted'):
                se.eval_expression(f'[table.a, table.a.table.{method}][0]', {}, [table])
            self.assertEqual([table], list(table.metadata.tables.values()))

    def test_a_frame_may_be_changed_as_no_query_is_behind_it(self):
        for expression in ('table.a.add(table.b, fill_value=0) > 1', "row['s'].split(',').pop()"):
            with self.subTest(expression=expression):
                se._assert_safe_expression(expression, {'table': object(), 'row': {}})
                for context in (None, se.get_safe_dict([_table()])):
                    with self.assertRaisesRegex(se.SQLExpressionError, 'is not permitted'):
                        se._assert_safe_expression(expression, context)

    def test_a_column_named_like_a_method_that_changes_things_passes(self):
        names = ('append', 'insert', 'pop', 'sort', 'reverse')
        table = sqlalchemy.Table('t', sqlalchemy.MetaData(), *(sqlalchemy.Column(name, sqlalchemy.INTEGER) for name in names))
        for name in names:
            with self.subTest(name=name):
                self.assertIs(table.c[name], se.eval_expression(f'table.{name}', {}, [table]))


class TestImportSettings(unittest.TestCase):
    """The settings of an import are values in the expression built from them, and not code in it."""

    def _import_sql(self, **settings):
        query = se.import_data_query(
            'project', 'target', [{'source': 'c', 'dtype': 'text'}], [{'source': 'c', 'target': 'c', 'dtype': 'date'}],
            temp_table_id='temp', config={'project_schema': 'anlz'}, **settings)
        compiled = query.compile()
        return str(compiled), compiled.params

    def test_a_setting_cannot_add_to_the_expression(self):
        for settings in (
            {'date_format': "YYYY', False) + func.vault() + func.import_col(table.c, 'date', '"},
            {'trailing_negatives': "False) + func.vault() + func.import_col(table.c, 'date', '', False"},
        ):
            with self.subTest(settings=settings):
                self.assertNotIn('vault', self._import_sql(**settings)[0])

    def test_trailing_negatives_may_be_given_as_text(self):
        for given, meant in (('false', False), ('False', False), (None, False), ('true', True), (1, True)):
            with self.subTest(given=given):
                self.assertEqual(self._import_sql(trailing_negatives=meant), self._import_sql(trailing_negatives=given))

    def test_no_date_format_is_an_empty_one(self):
        self.assertEqual(str(self._import_sql(date_format='')), str(self._import_sql(date_format=None)))

    def test_a_date_format_with_a_quote_is_read_as_written(self):
        self.assertIn("DD 'of' MM", str(self._import_sql(date_format="DD 'of' MM")))


class TestSeveralValues(unittest.TestCase):
    """An expression that is, or passes, a tuple or list where SQL takes a single value is refused by name."""

    def _refusal(self, expression, variables=None):
        with self.assertRaises(se.SQLExpressionError) as raised:
            se.eval_expression(expression, variables or {}, [_table()])
        return str(raised.exception)

    def test_a_trailing_or_stray_comma_is_refused(self):
        for expression in ("get_column(table, 'a'),", "'EU', 'US'", "table.a, table.b"):
            with self.subTest(expression=expression):
                self.assertIn('Remove any trailing comma', self._refusal(expression))

    def test_a_bracketed_list_is_refused(self):
        self.assertIn('Square brackets make a list', self._refusal("['EU', 'US']"))

    def test_a_comparison_with_several_values_is_steered_to_in(self):
        for expression in (
            "get_column(table, 'a') == ('EU', 'US')",
            "get_column(table, 'a') != ['EU', 'US']",
            "('EU', 'US') == get_column(table, 'a')",
            "and_(get_column(table, 'b') == 1, get_column(table, 'a') == ('EU', 'US'))",
        ):
            with self.subTest(expression=expression):
                self.assertIn('use .in_([...]) in place of ==', self._refusal(expression))

    def test_several_values_passed_to_a_function_are_refused(self):
        for expression in (
            "func.coalesce(get_column(table, 'a'), ('EU', 'US'))",
            "case((get_column(table, 'a') == 1, ('EU', 'US')), else_='x')",
            "get_column(table, 'a').like(('EU', 'US'))",
            "func.date_add(get_column(table, 'a'), days=func.foo((1, 2)))",
            "func.date_add(get_column(table, 'a'), days=func.foo((1, 2)).comparator)",
        ):
            with self.subTest(expression=expression):
                self.assertIn('Check the brackets and commas', self._refusal(expression))

    def test_the_refusal_quotes_the_expression_as_written(self):
        self.assertIn("\n    get_column(table, '{col}'),\n", self._refusal("get_column(table, '{col}'),", {'col': 'a'}))

    def test_expanded_and_declared_sequences_pass(self):
        for expression in (
            "get_column(table, 'a').in_([1, 2])",
            "get_column(table, 'a').not_in((1, 2))",
            "get_column(table, 'a').between(1, 2)",
            "cast(['x', 'y'], sqlalchemy.ARRAY(sqlalchemy.Text))",
            "cast([1, 2], JSON)",
            "func.coalesce(get_column(table, 'a'), 0)",
            "'EU'",
        ):
            with self.subTest(expression=expression):
                se.eval_expression(expression, {}, [_table()])

    def test_a_target_column_is_refused_while_the_select_is_built(self):
        columns = [{'source': 'a', 'dtype': 'integer'}]
        table = se.get_table_rep('t', columns, 'anlz', sqlalchemy.MetaData())
        with self.assertRaises(se.SQLExpressionError):
            se.get_select_query(
                tables=[table], source_columns=[columns],
                target_columns=[{'target': 'x', 'dtype': 'integer', 'expression': "get_column(table, 'a'),"}],
                wheres=[], config={}, variables={},
            )

    TYPED_COLUMNS = [{'source': 'region', 'dtype': 'text'}, {'source': 'j', 'dtype': 'json'}, {'source': 'v', 'dtype': 'vector'}]

    def _typed_table(self):
        return se.get_table_rep('t', self.TYPED_COLUMNS, 'anlz', sqlalchemy.MetaData())

    def _select_into(self, dtype, expression):
        return se.get_select_query(
            tables=[self._typed_table()], source_columns=[self.TYPED_COLUMNS],
            target_columns=[{'target': 'x', 'dtype': dtype, 'expression': expression}],
            wheres=[], config={}, variables={},
        )

    def test_a_list_compared_with_a_json_or_vector_column_is_one_value(self):
        for expression in ("get_column(table, 'j') == [1, 2]", "get_column(table, 'v') == [0.1, 0.2, 0.3]"):
            with self.subTest(expression=expression):
                se.eval_expression(expression, {}, [self._typed_table()])

    def test_a_list_or_tuple_is_one_value_of_a_json_target_column_only(self):
        for expression in ("['x', 'y']", "'x', 'y'"):
            with self.subTest(expression=expression):
                self._select_into('json', expression)
                with self.assertRaises(se.SQLExpressionError):
                    self._select_into('text', expression)

    def test_a_json_target_column_still_refuses_a_column_with_a_trailing_comma(self):
        with self.assertRaisesRegex(se.SQLExpressionError, 'trailing comma'):
            self._select_into('json', "get_column(table, 'region'),")

    def test_an_update_value_is_judged_against_its_column(self):
        table = self._typed_table()
        self.assertEqual(se.get_update_value({'source': 'j', 'expression': "['x', 'y']"}, table, {'j': 'json'}, {}),
                         (True, ['x', 'y']))
        with self.assertRaisesRegex(se.SQLExpressionError, 'Square brackets'):
            se.get_update_value({'source': 'region', 'expression': "['x', 'y']"}, table, {'region': 'text'}, {})

    def test_a_rule_is_refused_like_an_expression(self):
        with self.assertRaisesRegex(se.SQLExpressionError, r'use \.in_\(\[\.\.\.\]\) in place of =='):
            se.eval_rule("get_column(table, 'a') == ('EU', 'US')", {}, [_table()])
