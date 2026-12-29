# coding=utf-8
import datetime
import functools
import importlib.util
import unittest

import pandas
import sqlalchemy
from plaidcloud.rpc.database import PlaidCurrency, PlaidNumeric, PlaidUnicode
from plaidcloud.rpc.type_conversion import DTYPES, UnsupportedDtype, sqlalchemy_from_dtype
from sqlalchemy.dialects import mssql, postgresql
from toolz.functoolz import curry
from toolz.functoolz import identity as ident

from plaidcloud.utilities import sql_expression as se
from plaidcloud.utilities.analyze_table import compiled as _compiled
from plaidcloud.utilities.frame_join_multi_validator import TYPE_AGNOSTIC_AGGS

__author__ = "Adams Tower"
__copyright__ = "© Copyright 2009-2023, Tartan Solutions, Inc"
__credits__ = ["Adams Tower"]
__license__ = "Apache 2.0"
__maintainer__ = "Adams Tower"
__email__ = "adams.tower@tartansolutions.com"


# These assertions are all written against postgres-family SQL; `compiled` no
# longer has a default dialect. Postgres, not Greenplum — the rendered SQL is
# byte-identical here and Greenplum is being removed as an engine.
compiled = functools.partial(_compiled, dialect='postgresql')


#TODO: test allocate
class TestSQLExpression(unittest.TestCase):
    def assertEquivalent(self, left, right):
        """Asserts that two sqlalchemy expressions resolve to the same SQL code"""
        return self.assertEqual(compiled(left), compiled(right))
    def assertNotEquivalent(self, left, right):
        return self.assertNotEqual(compiled(left), compiled(right))



class TestGetAggFn(TestSQLExpression):
    def test_agg_none(self):
        self.assertEqual(se.get_agg_fn(None), ident)

    def test_agg_group(self):
        self.assertEqual(se.get_agg_fn('group'), ident)

    def test_agg_dont_group(self):
        self.assertEqual(se.get_agg_fn('dont_group'), ident)

    def test_agg_func(self):
        self.assertEquivalent(se.get_agg_fn('sum')(), sqlalchemy.func.sum())

    def test_agg_func_null(self):
        self.assertEquivalent(se.get_agg_fn('count_null')(), sqlalchemy.func.count())

    def test_agg_count_distinct(self):
        self.assertEquivalent(se.get_agg_fn('count_distinct')(), sqlalchemy.func.count(sqlalchemy.func.distinct()))


class TestGetTableRep(TestSQLExpression):
    def setUp(self):
        self.metadata = sqlalchemy.MetaData()
        self.table = se.get_table_rep(
            'table_12345',
            [
                {'source': 'Column1', 'dtype': 'text'},
                {'source': 'Column2', 'dtype': 'numeric'},
            ],
            'anlz_schema',
            metadata=self.metadata
        )

    def test_basic_use_case(self):
        self.assertEqual(
            self.table,
            sqlalchemy.Table(
                'table_12345',
                self.metadata,
                sqlalchemy.Column('Column1', PlaidUnicode(length=5000)),
                sqlalchemy.Column('Column2', sqlalchemy.NUMERIC()),
                schema='anlz_schema',
                extend_existing=True,
            )
        )

    def test_works_without_metadata(self):
        # This is actually just testing that it doesn't error
        self.assertIsInstance(
            se.get_table_rep(
                'table_12345',
                [
                    {'source': 'Column1', 'dtype': 'text'},
                    {'source': 'Column2', 'dtype': 'numeric'},
                ],
                'anlz_schema',
            ),
            sqlalchemy.Table
        )

    def test_metadata(self):
        same_table = se.get_table_rep(
            'table_12345',
            [
                {'source': 'Column1', 'dtype': 'text'},
                {'source': 'Column2', 'dtype': 'numeric'},
            ],
            'anlz_schema',
            metadata=self.metadata,
        )
        self.assertEqual(self.table, same_table)

    def test_column_key(self):
        table_using_column_key = se.get_table_rep(
            'table_12345',
            [
                {'foobar': 'Column1', 'dtype': 'text'},
                {'foobar': 'Column2', 'dtype': 'numeric'},
            ],
            'anlz_schema',
            metadata=self.metadata,
            column_key='foobar',
        )
        self.assertEqual(self.table, table_using_column_key)

    def test_repeated_target_is_refused_by_name(self):
        with self.assertRaises(se.SQLExpressionError) as refused:
            se.get_table_rep(
                'table_12345',
                [{'target': 'id', 'dtype': 'text'}, {'target': 'id', 'dtype': 'numeric'}],
                'anlz_schema',
                column_key='target',
            )
        self.assertEqual(
            str(refused.exception),
            "Column 'id' appears more than once in the step's output; give each output column its own name.",
        )

    def test_every_repeated_target_is_named(self):
        with self.assertRaises(se.SQLExpressionError) as refused:
            se.get_table_rep(
                'table_12345',
                [{'id': name, 'dtype': 'text'} for name in ('id', 'code', 'id', 'name', 'code')],
                'anlz_schema',
                column_key='id',
            )
        self.assertEqual(
            str(refused.exception),
            "Columns 'id', 'code' each appear more than once in the step's output; "
            'give each output column its own name.',
        )

    def test_repeated_source_is_read_once(self):
        table = se.get_table_rep(
            'table_12345',
            [{'source': 'Column1', 'dtype': 'text'}, {'source': 'Column1', 'dtype': 'text'}],
            'anlz_schema',
        )
        self.assertEqual([column.name for column in table.columns], ['Column1'])

    def test_alias(self):
        self.assertEquivalent(
            se.get_table_rep(
                'table_12345',
                [
                    {'source': 'Column1', 'dtype': 'text'},
                    {'source': 'Column2', 'dtype': 'numeric'},
                ],
                'anlz_schema',
                metadata=self.metadata,
                alias='table_alias',
            ),
            sqlalchemy.orm.aliased(self.table, name='table_alias')
        )

    def test_no_table_id_errors(self):
        with self.assertRaises(se.SQLExpressionError):
            se.get_table_rep(None, [], None)

    def test_a_null_dtype_does_not_raise(self):
        # sc-23870: this raised RegexMapKeyError: 'none'.
        for dtype in (None, ''):
            with self.subTest(dtype=dtype):
                table = se.get_table_rep(
                    'table_12345', [{'source': 'Column1', 'dtype': dtype}], 'anlz_schema',
                    metadata=sqlalchemy.MetaData(),
                )
                self.assertIsInstance(table.c['Column1'].type, PlaidUnicode)

    def test_an_absent_dtype_key_still_raises(self):
        # An absent key is a malformed config, not the untyped-column shape a step form writes.
        with self.assertRaises(KeyError):
            se.get_table_rep(
                'table_12345', [{'source': 'Column1'}], 'anlz_schema',
                metadata=sqlalchemy.MetaData(),
            )

    def test_a_resolved_dtype_makes_the_backstop_inert(self):
        columns = se.resolve_target_dtypes(
            [{'source': 'Column2', 'dtype': None}],
            [[{'source': 'Column2', 'dtype': 'numeric'}]],
        )
        table = se.get_table_rep(
            'table_12345', columns, 'anlz_schema', metadata=sqlalchemy.MetaData(),
        )
        # The concrete type: "not text" would pass for any wrong resolution.
        self.assertIsInstance(table.c['Column2'].type, PlaidNumeric)


class TestGetColumnTable(TestSQLExpression):
    def setUp(self):
        self.source_column_configs = [
            [
                {'source': 'foobar', 'dtype': 'text'},
                {'source': 'barbar', 'dtype': 'text'},
            ],
            [
                {'source': 'barfoo', 'dtype': 'text'},
                {'source': 'barbar', 'dtype': 'text'},
            ],
        ]

    def test_default_is_table1(self):
        self.assertEqual(se.get_column_table(['table1'], None, None), 'table1')

    def test_source_table1(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {
                    'source': 'foobar',
                    'target': 'foobar',
                    'dtype': 'text',
                    'source_table': 'table1',
                },
                None,
            ),
            'table1',
        )

    def test_source_table_a(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {
                    'source': 'foobar',
                    'target': 'foobar',
                    'dtype': 'text',
                    'source_table': 'table a',
                },
                None,
            ),
            'table1',
        )

    def test_source_table2(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {
                    'source': 'foobar',
                    'target': 'foobar',
                    'dtype': 'text',
                    'source_table': 'table2',
                },
                None,
            ),
            'table2',
        )

    def test_source_table_b(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {
                    'source': 'foobar',
                    'target': 'foobar',
                    'dtype': 'text',
                    'source_table': 'table b',
                },
                None,
            ),
            'table2',
        )

    def test_tableN_dot_column(self):
        tables = ['table1', 'table2', 'table3']
        for n, t in enumerate(tables, start=1):
            with self.subTest(expected_table=tables[n-1], source=f'table{n}.foobar'):
                self.assertEqual(
                    se.get_column_table(
                        tables,
                        {'source': f'table{n}.foobar', 'target': 'foobar', 'dtype': 'text'},
                        None,
                    ),
                    tables[n-1],
                )

    def test_table_numbering_start(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2', 'table3'],
                {'source': 'table0.foobar', 'target': 'foobar', 'dtype': 'text'},
                None,
                table_numbering_start=0,
            ),
            'table1',
        )

    # This one errors in v1.0.0 because the check for table.column comes after the check for tableN.column. table.column matches the tableN.column regex, but then there's no N, so it errors. This has been fixed by checking for table.column first.
    def test_table_dot_column(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2', 'table3'],
                {'source': 'table.foobar', 'target': 'foobar', 'dtype': 'text'},
                None,
            ),
            'table1',
        )

    def test_search_for_column_name_in_table_1(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {'source': 'foobar', 'target': 'foobar', 'dtype': 'text'},
                self.source_column_configs,
            ),
            'table1',
        )

    def test_search_for_column_name_in_table_2(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {'source': 'barfoo', 'target': 'barfoo', 'dtype': 'text'},
                self.source_column_configs,
            ),
            'table2',
        )

    def test_search_for_column_name_in_both(self):
        self.assertEqual(
            se.get_column_table(
                ['table1', 'table2'],
                {'source': 'barbar', 'target': 'barbar', 'dtype': 'text'},
                self.source_column_configs,
            ),
            'table1',
        )

    def test_search_for_column_name_in_neither(self):
        with self.assertRaises(se.SQLExpressionError):
            se.get_column_table(
                ['table1', 'table2'],
                {'source': 'foofoo', 'target': 'foofoo', 'dtype': 'text'},
                self.source_column_configs,
            )

class TestCleanWhere(TestSQLExpression):
    def test_doesnt_overclean(self):
        self.assertEqual(se.clean_where('where_clause'), 'where_clause')

    def test_cleans_newlines(self):
        self.assertEqual(se.clean_where('where\n\r_clause'), 'where_clause')

    def test_trims(self):
        self.assertEqual(se.clean_where(' where_clause '), 'where_clause')

class TestEvalExpression(TestSQLExpression):
    def setUp(self):
        self.table = se.get_table_rep(
            'table_12345',
            [
                {'source': 'Column1', 'dtype': 'text'},
                {'source': 'Column2', 'dtype': 'numeric'},
            ],
            'anlz_schema',
        )

    def test_basic_use_case(self):
        self.assertEqual(se.eval_expression("'foobar'", {}, []), 'foobar')

    def test_variables(self):
        self.assertEqual(se.eval_expression("'{var}'", {'var': 'foobar'}, []), 'foobar')

    def test_disable_variables_var_exists(self):
        self.assertEqual(
            se.eval_expression(
                "'{var}'", {'var': 'foobar'}, [], disable_variables=True
            ),
            'foobar',
        )

    def test_disable_variables_var_not_exists(self):
        self.assertEqual(
            se.eval_expression(
                "'{var}'", {'var2': 'foobar'}, [], disable_variables=True
            ),
            '{var}',
        )

    def test_table(self):
        self.assertEqual(se.eval_expression("table", {}, [self.table]), self.table.columns)

    def test_tableN(self):
        self.assertEqual(se.eval_expression("table1", {}, [self.table]), self.table.columns)

    def test_table_numbering_start(self):
        self.assertEqual(
            se.eval_expression("table0", {}, [self.table], table_numbering_start=0), self.table.columns
        )

    def test_get_column(self):
        self.assertEqual(
            se.eval_expression("get_column(table, 'Column1')", {}, [self.table]),
            self.table.c.Column1,
        )

    def test_get_column_errors_if_not_found(self):
        with self.assertRaises(se.SQLExpressionError):
            se.eval_expression("get_column(table, 'foobar')", {}, [self.table])

    def test_extra_keys(self):
        self.assertEqual(
            se.eval_expression("foobar", {}, [], extra_keys={'foobar': 123}), 123
        )

    def test_error(self):
        with self.assertRaises(se.SQLExpressionError):
            se.eval_expression("1/0", {}, [])

    def test_currency_cast_type(self):
        self.assertIs(se.eval_expression("currency", {}, []), PlaidCurrency)

    def test_cast_currency_renders_explicit_precision(self):
        self.assertEqual(
            ('CAST(%(param_1)s AS NUMERIC(18, 4))', {'param_1': 1}),
            compiled(se.eval_expression("cast(v(1), currency)", {}, [])),
        )

class TestOnClause(TestSQLExpression):
    def setUp(self):
        self.table_a = se.get_table_rep(
            'table_a',
            [
                {'source': 'KeyA', 'dtype': 'text'},
                {'source': 'ValueA', 'dtype': 'numeric'},
            ],
            'anlz_schema',
        )
        self.table_b = se.get_table_rep(
            'table_b',
            [
                {'source': 'KeyB', 'dtype': 'text'},
                {'source': 'ValueB', 'dtype': 'numeric'},
            ],
            'anlz_schema',
        )

    def test_basic_use_case(self):
        self.assertEquivalent(
            se.on_clause(self.table_a, self.table_b, [{'a_column': 'KeyA', 'b_column': 'KeyB'}]),
            self.table_a.columns.KeyA == self.table_b.columns.KeyB,
        )

    def test_two_keys(self):
        self.assertEquivalent(
            se.on_clause(
                self.table_a,
                self.table_b,
                [
                    {'a_column': 'KeyA', 'b_column': 'KeyB'},
                    {'a_column': 'ValueA', 'b_column': 'ValueB'},
                ],
            ),
            sqlalchemy.and_(
                self.table_a.columns.KeyA == self.table_b.columns.KeyB,
                self.table_a.columns.ValueA == self.table_b.columns.ValueB,
            ),
        )

    def test_special_null_handling(self):
        self.assertEquivalent(
            se.on_clause(
                self.table_a,
                self.table_b,
                [{'a_column': 'KeyA', 'b_column': 'KeyB'}],
                special_null_handling=True,
            ),
            sqlalchemy.or_(
                self.table_a.columns.KeyA == self.table_b.columns.KeyB,
                sqlalchemy.and_(
                    self.table_a.c.KeyA.is_(None),
                    self.table_b.c.KeyB.is_(None),
                ),
            ),
        )

class TestProcessFn(TestSQLExpression):
    def test_cast(self):
        self.assertEquivalent(
            se.process_fn(None, sqlalchemy.NUMERIC, None, 'test')(321),
            sqlalchemy.cast(321, sqlalchemy.NUMERIC).label('test'),
        )

    def test_agg(self):
        for agg_type in [None, 'group', 'dont_group', 'sum', 'count_null']:
            with self.subTest(agg_type=agg_type):
                self.assertEquivalent(
                    se.process_fn(None, sqlalchemy.NUMERIC, agg_type, 'test')(321),
                    sqlalchemy.cast(se.get_agg_fn(agg_type)(321), sqlalchemy.Numeric).label('test'),
                )

    def test_sort(self):
        for sort_type, expected_fn in [(True, sqlalchemy.asc), (False, sqlalchemy.desc), (None, ident)]:
            with self.subTest(sort_type=sort_type, expected_fn=expected_fn):
                self.assertEquivalent(
                    se.process_fn(sort_type, sqlalchemy.NUMERIC, None, 'test')(321),
                    expected_fn(sqlalchemy.cast(321, sqlalchemy.NUMERIC)).label('test'),
                )


class TestGetFromClause(TestSQLExpression):
    def setUp(self):
        self.source_column_configs = [[
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
        ]]
        self.table = se.get_table_rep('table_12345', self.source_column_configs[0], 'anlz_schema')

    def test_returns_label_object(self):
        # Should always return a Label object
        self.assertIsInstance(
            se.get_from_clause(
                [self.table],
                {'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.sql.elements.Label,
        )

    def test_source_dtype_text(self):
        # source
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label(
                'TargetColumn'
            ),
        )

    def test_source_dtype_numeric(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'numeric'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column1, sqlalchemy.NUMERIC).label(
                'TargetColumn'
            ),
        )

    def test_source_table_dot_column(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'table.Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label(
                'TargetColumn'
            ),
        )

    def test_source_count_null(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'text', 'agg': 'count_null'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(None, PlaidUnicode(length=5000)).label(
                'TargetColumn'
            ),
        )

    def test_nonexistent_source_errors(self):
        with self.assertRaises(se.SQLExpressionError):
            se.get_from_clause(
                [self.table],
                {'source': 'NonexistentColumn', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            )

    def test_source_cast_false(self):
        # For source, cast=False means don't cast
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                cast=False,
            ),
            self.table.c.Column1.label('TargetColumn'),
        )

    def test_source_dtype_largebinary_does_not_cast(self):
        source_columns = [[{'source': 'RowVersionId', 'dtype': 'largebinary'}]]
        table = se.get_table_rep('table_12345', source_columns[0], 'anlz_schema')
        target = {'source': 'RowVersionId', 'target': 'RowVersionId', 'dtype': 'largebinary'}
        self.assertEquivalent(
            se.get_from_clause(
                [table],
                target,
                source_columns,
            ),
            table.c.RowVersionId.label('RowVersionId'),
        )
        sql = str(sqlalchemy.select(
            se.get_from_clause(
                [table],
                target,
                source_columns,
            )
        ).compile(dialect=mssql.dialect()))
        self.assertNotIn('CAST', sql)

    def test_null_dtype_falls_back_to_the_source_column(self):
        # sc-23460: the join/lookup forms write dtype: null for a hand-added
        # output column. Casting it to text would silently stringify a sum.
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'Column2', 'target': 'TargetColumn', 'dtype': None},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column2, sqlalchemy.NUMERIC).label(
                'TargetColumn'
            ),
        )

    def test_null_dtype_resolves_a_table_qualified_source(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': 'table.Column2', 'target': 'TargetColumn', 'dtype': None},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column2, sqlalchemy.NUMERIC).label(
                'TargetColumn'
            ),
        )

    def _shared_name_sources(self):
        """Two sources carrying `Amount` under different dtypes."""
        configs = [
            [{'source': 'Amount', 'dtype': 'text'}],
            [{'source': 'Amount', 'dtype': 'numeric'}],
        ]
        tables = [
            se.get_table_rep('table_1', configs[0], 'anlz_schema'),
            se.get_table_rep('table_2', configs[1], 'anlz_schema'),
        ]
        return configs, tables

    def test_null_dtype_follows_a_positional_table_reference(self):
        # `table2.Amount` names one side outright, so there is nothing to guess:
        # the dtype must be the one belonging to the column the query selects.
        configs, tables = self._shared_name_sources()
        self.assertEqual(
            se._target_dtype({'source': 'table2.Amount', 'dtype': None}, configs, tables),
            'numeric',
        )

    def test_null_dtype_follows_the_source_alias(self):
        # frame_join_multi names its side with source_alias.
        configs, tables = self._shared_name_sources()
        self.assertEqual(
            se._target_dtype(
                {'source': 'Amount', 'source_alias': 'b', 'dtype': None},
                configs, tables,
                tables_by_alias={'a': tables[0], 'b': tables[1]},
            ),
            'numeric',
        )

    def test_null_dtype_follows_the_table_the_query_reads(self):
        # A bare shared name: `get_column_table` resolves it to the first
        # source for a 2-table join, and the emitted column comes from there —
        # so the dtype has to come from there too, or the cast is mistyped.
        configs, tables = self._shared_name_sources()
        self.assertEqual(
            se._target_dtype({'source': 'Amount', 'dtype': None}, configs, tables),
            'text',
        )

    def test_null_dtype_on_an_unresolvable_source_name_falls_back_to_text(self):
        # No tables to resolve against, and the name carries two dtypes.
        # Picking a side would risk CAST(<text> AS NUMERIC), which the
        # warehouse can reject; text always casts.
        configs, _ = self._shared_name_sources()
        self.assertEqual(
            se._target_dtype({'source': 'Amount', 'dtype': None}, configs),
            'text',
        )

    def test_null_dtype_on_an_agreeing_source_name_still_resolves(self):
        agreeing = [
            [{'source': 'Amount', 'dtype': 'numeric'}],
            [{'source': 'Amount', 'dtype': 'numeric'}],
        ]
        self.assertEqual(
            se._target_dtype({'source': 'Amount', 'dtype': None}, agreeing),
            'numeric',
        )

    def test_null_dtype_without_a_source_falls_back_to_text(self):
        for dtype in (None, ''):
            with self.subTest(dtype=dtype):
                self.assertEquivalent(
                    se.get_from_clause(
                        [self.table],
                        {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': dtype},
                        self.source_column_configs,
                    ),
                    sqlalchemy.cast(
                        sqlalchemy.literal('foobar'), PlaidUnicode(length=5000)
                    ).label('TargetColumn'),
                )

    def test_null_dtype_on_a_largebinary_source_still_does_not_cast(self):
        source_columns = [[{'source': 'RowVersionId', 'dtype': 'largebinary'}]]
        table = se.get_table_rep('table_12345', source_columns[0], 'anlz_schema')
        sql = str(sqlalchemy.select(
            se.get_from_clause(
                [table],
                {'source': 'RowVersionId', 'target': 'RowVersionId', 'dtype': None},
                source_columns,
            )
        ).compile(dialect=mssql.dialect()))
        self.assertNotIn('CAST', sql)

    def test_source_column_with_dot(self):
        # weird edge case - column with dot in the name that doesn't represent a relationship to a self.table
        edge_source_column_configs = [[
            {'source': 'column.with.dot', 'dtype': 'text'},
        ]]
        edge_table = se.get_table_rep('table_12345', edge_source_column_configs[0], 'anlz_schema')

        self.assertEquivalent(
            se.get_from_clause(
                [edge_table],
                {'source': 'column.with.dot', 'target': 'TargetColumn', 'dtype': 'text'},
                edge_source_column_configs,
            ),
            sqlalchemy.cast(edge_table.c['column.with.dot'], PlaidUnicode(length=5000)).label(
                'TargetColumn'
            ),
        )

    def test_constant(self):
        # constant
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('foobar').label('TargetColumn'),
                type_ = PlaidUnicode(length=5000)
            ),
        )

    def test_constant_variables(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': '{var}', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                variables={'var': 'foobar'},
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('foobar').label('TargetColumn'),
                type_=PlaidUnicode(length=5000)
            ),
        )

    def test_constant_disable_variables(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': '{var}', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                variables={'var2': 'foobar'},
                disable_variables=True,
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('{var}').label('TargetColumn'),
                type_=PlaidUnicode(length=5000)
            ),
        )

    def test_number_constant(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': 5, 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                variables={'var': 'foobar'},
            ),
            sqlalchemy.cast(sqlalchemy.literal(5), PlaidUnicode(length=5000)).label('TargetColumn'),
        )

    def test_number_constant_renders_as_a_literal(self):
        clause = se.get_from_clause(
            [self.table],
            {'constant': 5, 'target': 'TargetColumn', 'dtype': 'text'},
            self.source_column_configs,
        )
        self.assertEqual(
            str(sqlalchemy.select(clause).compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True})),
            'SELECT CAST(5 AS TEXT) AS "TargetColumn"',
        )

    def test_sql_in_a_constant_is_text_or_is_refused(self):
        def written_out(value):
            dialect = sqlalchemy.dialects.registry.load('starrocks')()
            return str(sqlalchemy.select(value).compile(dialect=dialect, compile_kwargs={'literal_binds': True}))

        def column(dtype, constant):
            return {'constant': constant, 'target': 'TargetColumn', 'source': 'TargetColumn', 'dtype': dtype}

        date = column('date', "1') || (SELECT 1) || ('")
        self.assertIn("'1'') || (SELECT 1) || ('", written_out(se.get_from_clause([self.table], date, self.source_column_configs)))
        with self.assertRaisesRegex(se.SQLExpressionError, "constant for column 'TargetColumn' .* may not contain a quote"):
            se.get_update_value(date, self.table, {'TargetColumn': 'date'}, {})
        for constant in ('1 || (SELECT 1)', '{amount}'):
            number, variables = column('numeric', constant), {'amount': '(SELECT 1)'}
            for value in (se.get_from_clause([self.table], number, self.source_column_configs, variables=variables),
                          se.get_update_value(number, self.table, {'TargetColumn': 'numeric'}, variables)[1]):
                with self.subTest(constant=constant, value=str(value)), self.assertRaises(sqlalchemy.exc.CompileError):
                    written_out(value)

    def test_boolean_constant(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': True, 'target': 'TargetColumn', 'dtype': 'boolean'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(sqlalchemy.literal(True), sqlalchemy_from_dtype('boolean')).label('TargetColumn'),
        )

    def test_zero_constant_takes_priority_over_source(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': 0, 'source': 'Column2', 'target': 'TargetColumn', 'dtype': 'numeric'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(sqlalchemy.literal(0), sqlalchemy_from_dtype('numeric')).label('TargetColumn'),
        )

    def test_false_constant_takes_priority_over_source(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': False, 'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'boolean'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(sqlalchemy.literal(False), sqlalchemy_from_dtype('boolean')).label('TargetColumn'),
        )

    def test_empty_constant_falls_through_to_source(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': '', 'source': 'Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn'),
        )

    def test_constant_irrelevant_cast(self):
        # For constant columns, cast param is irrelevant
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            se.get_from_clause(
                [self.table],
                {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                cast=False,
            ),
        )

    def test_constant_irrelevant_aggregate(self):
        # For constant columns, aggregate is irrelevant
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            se.get_from_clause(
                [self.table],
                {'constant': 'foobar', 'target': 'TargetColumn', 'dtype': 'text', 'agg': 'count'},
                self.source_column_configs,
                aggregate=True,
            ),
        )

    def test_expression(self):
        # expression - more complex tests would just go in test_eval_expression
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'expression': "'foobar'", 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast('foobar', PlaidUnicode(length=5000)).label('TargetColumn'),
        )

    def test_expression_irrelevant_cast(self):
        # For expression columns, cast is irrelevant
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'expression': "'foobar'", 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            se.get_from_clause(
                [self.table],
                {'expression': "'foobar'", 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                cast=False,
            ),
        )

    def test_expression_none_coerces_to_sql_null(self):
        # An expression that evaluates to Python None -- an Alteryx Null(), an
        # empty formula, or a bare null/NULL/Null -- means SQL NULL, so it must
        # compile to a NULL clause labelled with the target column rather than
        # raising or letting bare None reach SQLAlchemy.
        for expression in ('None', 'Null', 'null', 'NULL'):
            for dtype in ('text', 'numeric', 'serial', 'bigserial'):
                with self.subTest(expression=expression, dtype=dtype):
                    with self.assertLogs(se.logger, level='WARNING') as logs:
                        clause = se.get_from_clause(
                            [self.table],
                            {'expression': expression, 'target': 'TargetColumn', 'dtype': dtype},
                            self.source_column_configs,
                        )
                    self.assertIsInstance(clause, sqlalchemy.sql.elements.Label)
                    sql, _params = compiled(sqlalchemy.select(clause))
                    self.assertIn('NULL', sql)
                    self.assertIn('"TargetColumn"', sql)
                    # The warning names the column and the source expression.
                    # Match the reprs, so the boilerplate wording can't satisfy this.
                    self.assertIn("'TargetColumn'", logs.output[0])
                    self.assertIn(f'expression {expression!r}', logs.output[0])

    def test_expression_none_casts_to_column_dtype(self):
        # When the dtype resolves to a sqlalchemy type, the coerced NULL is cast
        # to it -- byte-for-byte the clause a hand-written cast(null, <type>)
        # produces, which is what these columns compiled to before v1.20.0.
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'expression': 'None', 'target': 'TargetColumn', 'dtype': 'numeric'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(sqlalchemy.null(), sqlalchemy.NUMERIC).label('TargetColumn'),
        )

    def test_expression_explicit_null_still_compiles(self):
        # A genuine NULL column expressed as a real clause (cast(null, <type>) or
        # sqlalchemy.null()) already evaluates to a ColumnElement, so it takes
        # the normal path with no coercion and no warning.
        for expression in ('cast(null, integer)', 'sqlalchemy.null()'):
            with self.subTest(expression=expression):
                with self.assertNoLogs(se.logger, level='WARNING'):
                    clause = se.get_from_clause(
                        [self.table],
                        {'expression': expression, 'target': 'TargetColumn', 'dtype': 'integer'},
                        self.source_column_configs,
                    )
                self.assertIsInstance(clause, sqlalchemy.sql.elements.Label)

    def test_expression_valid_is_unchanged(self):
        # Regression: the coercion must not touch expressions that evaluate to a
        # real clause, including window functions like the RecordID row_number.
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'expression': 'table1.Column1', 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn'),
        )
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'expression': 'func.row_number().over()', 'target': 'RowNum', 'dtype': 'bigint'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(sqlalchemy.func.row_number().over(), sqlalchemy.BIGINT).label('RowNum'),
        )

    def test_expression_aggregate(self):
        # aggregate means pay attention to the agg param
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'agg': 'count'},
                self.source_column_configs,
                aggregate=True,
            ),
            sqlalchemy.cast(sqlalchemy.func.count(self.table.c.Column1), PlaidUnicode(length=5000)).label('TargetColumn')
        )

    def test_expression_aggregate_false(self):
        # if aggregate is False or absent, agg param is ignored
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'agg': 'count'},
                self.source_column_configs,
            ),
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            ),
        )

    def test_sort_asc(self):
        # sort
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': {'ascending': True}},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.asc(sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000))).label('TargetColumn')
        )

    def test_sort_desc(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': {'ascending': False}},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.desc(sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000))).label('TargetColumn')
        )

    def test_sort_string_asc(self):
        # REST/MCP saves have written the string enum instead of a dict (sc-23317)
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': 'asc'},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.asc(sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000))).label('TargetColumn')
        )

    def test_sort_string_desc(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': 'desc'},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.desc(sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000))).label('TargetColumn')
        )

    def test_sort_string_none(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': 'none'},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn')
        )

    def test_sort_null(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': None},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn')
        )

    def test_sort_but_no_sort_columns(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
                sort=True
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn')
        )

    def test_sort_no_order(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': {'ascending': True}},
                self.source_column_configs
            ),
            sqlalchemy.cast(self.table.c.Column1, PlaidUnicode(length=5000)).label('TargetColumn')
        )

    def test_serial_is_none(self):
        # If a column doesn't have source, expression or constant, but is serial, return None
        self.assertIsNone(
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'serial'},
                self.source_column_configs,
                use_row_number_for_serial=False,
            )
        )

    def test_serial_is_row_number(self):
        # If a column doesn't have source, expression or constant, but is serial, return None
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'serial'},
                self.source_column_configs,
                use_row_number_for_serial=True,
            ),
            sqlalchemy.cast(sqlalchemy.func.row_number().over(), sqlalchemy.Integer).label('TargetColumn')
        )

    def test_bigserial_is_none(self):
        self.assertIsNone(
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'bigserial'},
                self.source_column_configs,
                use_row_number_for_serial=False,
            )
        )

    def test_bigserial_is_row_number(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'bigserial'},
                self.source_column_configs,
                use_row_number_for_serial=True,
            ),
            sqlalchemy.cast(sqlalchemy.func.row_number().over(), sqlalchemy.BigInteger).label('TargetColumn')
        )

    def test_magic_columns_is_none(self):
        for dtype in se.MAGIC_COLUMN_MAPPING.keys():
            if dtype == "source_table_name":
                continue
            self.assertIsNone(
                se.get_from_clause(
                    [self.table],
                    {'target': 'TargetColumn', 'dtype': dtype},
                    self.source_column_configs,
                )
            )

    def test_magic_source_table_name(self):
        aliased_table = sqlalchemy.orm.aliased(self.table, name='table_alias')
        self.assertEquivalent(
            se.get_from_clause(
                [aliased_table],
                {'target': 'TargetColumn', 'dtype': 'source_table_name'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('table_alias').label('TargetColumn'),
                type_=PlaidUnicode(length=5000)
            )
        )

    def test_magic_source_table_name_no_alias(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'source_table_name'},
                self.source_column_configs,
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('table_12345').label('TargetColumn'),
                type_=PlaidUnicode(length=5000)
            )
        )

    def test_errors_when_no_source_expression_or_constant(self):
        # If a column doesn't have source, expression or constant, but is any type other than serial/bigserial, raise error
        with self.assertRaises(se.SQLExpressionError):
            se.get_from_clause(
                [self.table],
                {'target': 'TargetColumn', 'dtype': 'text'},
                self.source_column_configs,
            )

    def test_function_application_order(self):
        # The function application order is sort(cast(agg(x))).label()
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {'source': "Column1", 'target': 'TargetColumn', 'dtype': 'text', 'sort': {'ascending': True}, 'agg': 'count'},
                self.source_column_configs,
                sort=True,
                aggregate=True,
            ),
            sqlalchemy.asc(sqlalchemy.cast(sqlalchemy.func.count(self.table.c.Column1), PlaidUnicode(length=5000))).label('TargetColumn')
        )

    def test_priority_constant_expression_source(self):
        # constant takes priority over expression takes priority over source
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {
                    'constant': 'barfoo',
                    'expression': "'foobar'",
                    'source': 'Column1',
                    'target': 'TargetColumn',
                    'dtype': 'text',
                },
                self.source_column_configs,
            ),
            sqlalchemy.cast(
                sqlalchemy.literal('barfoo').label(
                    'TargetColumn',
                ),
                type_=PlaidUnicode(length=5000),
            ),
        )

    def test_priority_expression_source(self):
        self.assertEquivalent(
            se.get_from_clause(
                [self.table],
                {
                    'expression': "'foobar'",
                    'source': 'Column1',
                    'target': 'TargetColumn',
                    'dtype': 'text',
                },
                self.source_column_configs,
            ),
            sqlalchemy.cast('foobar', PlaidUnicode(length=5000)).label(
                'TargetColumn'
            ),
        )


class TestAggregationRefusal(TestSQLExpression):
    """get_agg_fn dispatches through getattr(sqlalchemy.func, ...) and asks nothing about the
    column, so a dtype the registry refuses to aggregate otherwise reaches the warehouse as
    SUM(<array>) and fails there, in another repo, naming neither the column nor the dtype."""

    def _clause(self, dtype, agg, aggregate=True):
        source_column_configs = [[{'source': 'Column1', 'dtype': dtype}]]
        table = se.get_table_rep('table_12345', source_column_configs[0], 'anlz_schema')
        return se.get_from_clause(
            [table],
            {'source': 'Column1', 'target': 'Target', 'dtype': dtype, 'agg': agg},
            source_column_configs,
            aggregate=aggregate,
        )

    def test_an_aggregation_needing_type_semantics_is_refused(self):
        self.assertIsNone(DTYPES['vector'].default_agg)
        for agg in ('sum', 'min', 'max', 'avg', 'sum_null', 'min_null'):
            with self.subTest(agg=agg):
                with self.assertRaises(UnsupportedDtype) as ctx:
                    self._clause('vector', agg)
                self.assertIn('vector', str(ctx.exception))
                self.assertIn('Target', str(ctx.exception))

    def test_counting_is_allowed_for_any_dtype(self):
        """COUNT tallies rows and COUNT(DISTINCT) compares for equality; neither reads value
        semantics, so refusing them would be over-refusal."""
        for agg in sorted(TYPE_AGNOSTIC_AGGS):
            with self.subTest(agg=agg):
                self._clause('vector', agg)

    def test_a_grouping_token_is_allowed(self):
        for agg in (None, 'group', 'group_null', 'dont_group'):
            with self.subTest(agg=agg):
                self._clause('vector', agg)

    def test_a_non_aggregating_query_is_unaffected(self):
        self._clause('vector', 'sum', aggregate=False)

    def test_min_and_max_still_work_on_a_dtype_that_is_not_aggregatable(self):
        """Gating on `aggregatable` instead of `default_agg` would refuse every one of these.
        frame_lookup aggregates every non-key column of its dedupe subquery with `min`."""
        for dtype in ('text', 'boolean', 'date', 'timestamp', 'json', 'largebinary', 'uuid'):
            self.assertFalse(DTYPES[dtype].aggregatable)
            for agg in ('min', 'max', 'sum'):
                with self.subTest(dtype=dtype, agg=agg):
                    self._clause(dtype, agg)

    def test_an_aggregatable_dtype_is_unaffected(self):
        self._clause('numeric', 'sum')


class TestResolveTargetDtypes(TestSQLExpression):
    """The list form the table-declaring callers need (sc-23870)."""

    SOURCES = [[
        {'source': 'Amount', 'dtype': 'numeric'},
        {'source': 'Region', 'dtype': 'text'},
    ]]

    def test_a_null_dtype_is_filled_from_its_source_column(self):
        resolved = se.resolve_target_dtypes(
            [{'source': 'Amount', 'target': 'Amount', 'dtype': None}], self.SOURCES,
        )
        self.assertEqual(resolved[0]['dtype'], 'numeric')

    def test_an_absent_dtype_key_is_filled_too(self):
        resolved = se.resolve_target_dtypes(
            [{'source': 'Amount', 'target': 'Amount'}], self.SOURCES,
        )
        self.assertEqual(resolved[0]['dtype'], 'numeric')

    def test_a_real_dtype_is_left_alone(self):
        resolved = se.resolve_target_dtypes(
            [{'source': 'Amount', 'target': 'Amount', 'dtype': 'text'}], self.SOURCES,
        )
        self.assertEqual(resolved[0]['dtype'], 'text')

    def test_the_input_configs_are_not_mutated(self):
        columns = [{'source': 'Amount', 'target': 'Amount', 'dtype': None}]
        se.resolve_target_dtypes(columns, self.SOURCES)
        self.assertIsNone(columns[0]['dtype'])

    def test_every_other_key_survives(self):
        resolved = se.resolve_target_dtypes(
            [{'source': 'Amount', 'target': 'Total', 'agg': 'sum', 'dtype': None}],
            self.SOURCES,
        )
        self.assertEqual(resolved[0], {
            'source': 'Amount', 'target': 'Total', 'agg': 'sum', 'dtype': 'numeric',
        })

    def test_table_numbering_start_reaches_the_resolution(self):
        # `table1.` names the second source when numbering starts at 0.
        configs = [
            [{'source': 'Amount', 'dtype': 'text'}],
            [{'source': 'Amount', 'dtype': 'numeric'}],
        ]
        tables = [
            se.get_table_rep('table_1', configs[0], 'anlz_schema'),
            se.get_table_rep('table_2', configs[1], 'anlz_schema'),
        ]
        column = {'source': 'table1.Amount', 'target': 'Amount', 'dtype': None}
        self.assertEqual(
            se.resolve_target_dtypes([column], configs, tables, 0)[0]['dtype'], 'numeric',
        )
        self.assertEqual(
            se.resolve_target_dtypes([column], configs, tables, 1)[0]['dtype'], 'text',
        )

    def test_an_empty_or_missing_column_list_is_not_an_error(self):
        for columns in ([], None):
            with self.subTest(columns=columns):
                self.assertEqual(se.resolve_target_dtypes(columns, self.SOURCES), [])

    def _disagreeing_sources(self):
        configs = [
            [{'source': 'Amount', 'dtype': 'text'}],
            [{'source': 'Amount', 'dtype': 'numeric'}],
        ]
        tables = [
            se.get_table_rep('table_1', configs[0], 'anlz_schema'),
            se.get_table_rep('table_2', configs[1], 'anlz_schema'),
        ]
        return configs, tables

    def test_tables_narrow_a_name_two_sources_disagree_on(self):
        # Without `tables` the name is ambiguous and lands on text; with them the owning-table rule applies.
        configs, tables = self._disagreeing_sources()
        column = {'source': 'table2.Amount', 'target': 'Amount', 'dtype': None}
        self.assertEqual(se.resolve_target_dtypes([column], configs)[0]['dtype'], 'text')
        self.assertEqual(
            se.resolve_target_dtypes([column], configs, tables)[0]['dtype'], 'numeric',
        )

    def test_tables_by_alias_reaches_the_resolution(self):
        # Pass-through, behind four positional arguments a forwarding slip would hide in.
        configs, tables = self._disagreeing_sources()
        column = {'source': 'Amount', 'source_alias': 'b', 'target': 'Amount', 'dtype': None}
        self.assertEqual(
            se.resolve_target_dtypes(
                [column], configs, tables,
                tables_by_alias={'a': tables[0], 'b': tables[1]},
            )[0]['dtype'],
            'numeric',
        )

    def test_resolving_without_tables_freezes_the_lower_fidelity_answer(self):
        # The cost of resolving early: every consumer returns a truthy dtype unchanged, so
        # tables arriving later cannot improve on `text`. Pass them at resolution time.
        configs, tables = self._disagreeing_sources()
        column = {'source': 'table2.Amount', 'target': 'Amount', 'dtype': None}
        frozen = se.resolve_target_dtypes(
            se.resolve_target_dtypes([column], configs), configs, tables,
        )
        self.assertEqual(frozen[0]['dtype'], 'text')
        self.assertEqual(
            se.resolve_target_dtypes([column], configs, tables)[0]['dtype'], 'numeric',
        )


class TestGetCombinedWheres(TestSQLExpression):
    def test_get_combined_wheres(self):
        table = se.get_table_rep(
            'table_12345',
            [
                {'source': 'Column1', 'dtype': 'text'},
                {'source': 'Column2', 'dtype': 'numeric'},
            ],
            'anlz_schema',
        )

        for returned_where, expected_where in zip(
            se.get_combined_wheres(["table.Column1 == 'foo'", "table.Column2 == 0", ""], [table], {}),
            [table.c.Column1 == 'foo', table.c.Column2 == 0]
        ):
            # Not using subTest because I want to test the equivalence of the list
            self.assertEquivalent(returned_where, expected_where)

class TestGetSelectQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [[
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]]
        self.table = se.get_table_rep(
            'table_12345',
            self.source_columns[0],
            'anlz_schema',
        )
        self.from_clause = curry(se.get_from_clause, [self.table], source_column_configs=[self.source_columns])
        self.target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}
        self.column_2_ascending = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': {'ascending': True, 'order': 0}}
        self.column_3_descending = {'target': 'Column3', 'source': 'Column3', 'dtype': 'numeric', 'sort': {'ascending': False, 'order': 1}}
        self.groupby_column_1 = {'target': 'Category', 'source': 'Column1', 'dtype': 'text', 'agg': 'group'}
        self.sum_column_2 = {'target': 'Sum', 'source': 'Column2', 'dtype': 'numeric', 'agg': 'sum'}
        self.distinct_column_1 = {'target': 'Category', 'source': 'Column1', 'dtype': 'text', 'distinct': True}
        self.column_2 = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric'}

    def test_basic_use_case(self):
        # basic function
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], []),
            sqlalchemy.select(self.from_clause(self.target_column))
        )

    def test_none_expression_column_compiles_to_null_through_insert(self):
        # The original is_sequence reproduction, now asserting the coerced
        # outcome: a target column whose expression evaluates to None used to
        # reach insert().from_select(...)'s column scan as bare None and blow up
        # with an opaque AttributeError. It now compiles clean, all the way
        # through the INSERT, as a SQL NULL -- no raise, no AttributeError.
        none_expr_tc = {'target': 'Calc', 'expression': 'None', 'dtype': 'numeric'}
        record_id_tc = {'target': 'RecordID', 'dtype': 'serial'}
        target_columns = [self.target_column, none_expr_tc, record_id_tc]
        target_table = se.get_table_rep(
            'table_54321',
            [{'source': 'TargetColumn', 'dtype': 'text'}, {'source': 'Calc', 'dtype': 'numeric'}, {'source': 'RecordID', 'dtype': 'bigint'}],
            'anlz_schema',
        )
        with self.assertLogs(se.logger, level='WARNING') as logs:
            select_query = se.get_select_query([self.table], self.source_columns, target_columns, [])
        insert_sql, _params = compiled(
            se.get_insert_query(target_table, target_columns, select_query)
        )
        self.assertIn('INSERT INTO', insert_sql)
        # The None column lands in the INSERT as a typed NULL under its own name,
        # and the neighbouring serial/valid columns are untouched.
        self.assertIn('CAST(NULL AS NUMERIC) AS "Calc"', insert_sql)
        self.assertIn('"TargetColumn", "Calc", "RecordID"', insert_sql)
        self.assertIn("'Calc'", logs.output[0])

    def test_valid_expression_with_record_id_compiles_through_insert(self):
        # Regression: a normal valid expression plus a RecordID row_number serial
        # still compiles clean all the way through insert().from_select(...) --
        # genuinely exercising the INSERT default-column scan that used to crash
        # on a None element -- and the select alone matches the hand-built form.
        calc_tc = {'target': 'Calc', 'expression': "'foobar'", 'dtype': 'text'}
        record_id_tc = {'target': 'RecordID', 'dtype': 'serial'}
        target_columns = [self.target_column, calc_tc, record_id_tc]
        select_query = se.get_select_query(
            [self.table], self.source_columns, target_columns, [], use_row_number_for_serial=True,
        )
        self.assertEquivalent(
            select_query,
            sqlalchemy.select(
                self.from_clause(self.target_column),
                self.from_clause(calc_tc),
                self.from_clause(record_id_tc),
            ),
        )
        target_table = se.get_table_rep(
            'table_54321',
            [{'source': 'TargetColumn', 'dtype': 'text'}, {'source': 'Calc', 'dtype': 'text'}, {'source': 'RecordID', 'dtype': 'bigint'}],
            'anlz_schema',
        )
        insert_sql, _params = compiled(
            se.get_insert_query(target_table, target_columns, select_query, use_row_number_for_serial=True)
        )
        self.assertIn('INSERT INTO', insert_sql)
        self.assertIn('RecordID', insert_sql)

    def test_serial(self):
        # serial are ignored
        row_number_tc = {'target': 'RowNumber', 'dtype': 'serial'}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, row_number_tc], [], use_row_number_for_serial=False),
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_row_number_for_serial=False),
        )

    # def test_serial_row_number(self):
    #     # serial are ignored
    #     row_number_tc = {'target': 'RowNumber', 'dtype': 'serial'}
    #     self.assertEquivalent(
    #         se.get_select_query([self.table], [self.source_columns], [self.target_column, row_number_tc], [], use_row_number_for_serial=True),
    #         se.get_select_query([self.table], [self.source_columns], [self.target_column], [], use_row_number_for_serial=True),
    #     )

    def test_wheres(self):
        # wheres section
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], ['table.Column2 > 0']),
            sqlalchemy.select(self.from_clause(self.target_column)).where(self.table.c.Column2 > 0),
        )

    def test_sort(self):
        # sorting
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.target_column, self.column_2_ascending, self.column_3_descending],
                [],
            ),
            sqlalchemy.select(
                self.from_clause(self.target_column),
                self.from_clause(self.column_2_ascending),
                self.from_clause(self.column_3_descending),
            ).order_by(
                self.from_clause(self.column_2_ascending, sort=True),
                self.from_clause(self.column_3_descending, sort=True),
            ),
        )

    def test_dont_sort_serial(self):
        # neither select nor sort should include serial columns
        serial_ascending = {'target': 'RowCount', 'dtype': 'serial', 'sort': {'ascending': True, 'order': 3}}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, self.column_2_ascending, serial_ascending], [], use_row_number_for_serial=False),
            se.get_select_query([self.table], self.source_columns, [self.target_column, self.column_2_ascending], [], use_row_number_for_serial=False),
        )

    def test_dont_sort_without_ascending_param(self):
        # sort should not include columns with sort sections that don't have the 'ascending' param
        malformed_sort = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': {'order': 4}}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.target_column, malformed_sort, self.column_3_descending],
                [],
            ),
            sqlalchemy.select(
                self.from_clause(self.target_column),
                self.from_clause(malformed_sort),
                self.from_clause(self.column_3_descending),
            ).order_by(self.from_clause(self.column_3_descending, sort=True)),
        )

    def test_sort_string_none_ignored(self):
        # sc-23317 crash repro: REST/MCP step saves wrote sort: "none" (string) into
        # column mappings; get_select_query must treat it like no sort at all.
        sort_none = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': 'none'}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, sort_none], []),
            se.get_select_query([self.table], self.source_columns, [self.target_column, self.column_2], []),
        )

    def test_sort_string_asc_matches_dict(self):
        string_asc = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': 'asc'}
        dict_asc = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': {'ascending': True}}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, string_asc], []),
            se.get_select_query([self.table], self.source_columns, [self.target_column, dict_asc], []),
        )

    def test_sort_string_desc_matches_dict(self):
        string_desc = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': 'desc'}
        dict_desc = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': {'ascending': False}}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, string_desc], []),
            se.get_select_query([self.table], self.source_columns, [self.target_column, dict_desc], []),
        )

    def test_sort_null_ignored(self):
        sort_null = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': None}
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column, sort_null], []),
            se.get_select_query([self.table], self.source_columns, [self.target_column, self.column_2], []),
        )

    # In v1.0.0 this kind of config just errors. I'm not sure it's possible to produce a config like this in the UI, but there is a reasonable way to handle such a config, so that's better than erroring
    def test_put_columns_without_order_at_end_of_sort(self):
        # columns without a sort order should go at the end for sort
        sort_without_order = {'target': 'Column2', 'source': 'Column2', 'dtype': 'numeric', 'sort': {'ascending': True}}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.target_column, sort_without_order, self.column_3_descending],
                [],
            ),
            sqlalchemy.select(
                self.from_clause(self.target_column),
                self.from_clause(sort_without_order),
                self.from_clause(self.column_3_descending),
            ).order_by(self.from_clause(self.column_3_descending, sort=True), self.from_clause(sort_without_order, sort=True)),
        )

    def test_groupby(self):
        # groupby (if aggregate)
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=True,
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(self.from_clause(self.groupby_column_1, aggregate=False, cast=False)),
        )

    def test_dont_groupby_constant(self):
        # constants aren't included in groupby
        groupby_constant = {'target': 'Five', 'constant': '5', 'dtype': 'numeric', 'agg': 'group'}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, groupby_constant, self.sum_column_2],
                [],
                aggregate=True,
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(groupby_constant, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(self.from_clause(self.groupby_column_1, aggregate=False, cast=False)),
        )

    def test_dont_groupby_zero_constant(self):
        groupby_zero = {'target': 'Zero', 'constant': 0, 'dtype': 'numeric', 'agg': 'group'}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, groupby_zero, self.sum_column_2],
                [],
                aggregate=True,
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(groupby_zero, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(self.from_clause(self.groupby_column_1, aggregate=False, cast=False)),
        )

    def test_dont_groupby_serial(self):
        # serials aren't included in groupby
        groupby_serial = {'target': 'RowCount', 'dtype': 'serial', 'agg': 'group'}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, groupby_serial, self.sum_column_2],
                [],
                aggregate=True,
                use_row_number_for_serial=False,
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(self.from_clause(self.groupby_column_1, aggregate=False, cast=False)),
        )

    def test_groupby_serial_row_number(self):
        # serials aren't included in groupby
        groupby_serial = {'target': 'RowCount', 'dtype': 'serial', 'agg': 'group'}
        self.assertEquivalent(
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(groupby_serial, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(
                self.from_clause(self.groupby_column_1, aggregate=False, cast=False),
                self.from_clause(groupby_serial, aggregate=False, cast=False),
            ),
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, groupby_serial, self.sum_column_2],
                [],
                aggregate=True,
                use_row_number_for_serial=True,
            ),
        )

    def test_rollup(self):
        # rollups (if aggregate and aggregation_type == 'rollup')
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=True,
                aggregation_type='rollup'
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(sqlalchemy.func.rollup(self.from_clause(self.groupby_column_1, aggregate=False, cast=False))),
        )

    def test_grouping_sets(self):
        # grouping_sets (if aggregate and aggregation_type == 'sets')
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=True,
                aggregation_type='sets'
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(sqlalchemy.func.grouping_sets(self.from_clause(self.groupby_column_1, aggregate=False, cast=False))),
        )

    def test_cube(self):
        # cube (if aggregate and aggregation_type == 'cube')
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=True,
                aggregation_type='cube'
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1, aggregate=True),
                self.from_clause(self.sum_column_2, aggregate=True),
            ).group_by(sqlalchemy.func.cube(self.from_clause(self.groupby_column_1, aggregate=False, cast=False))),
        )

    def test_special_aggregation_with_no_grouping_columns(self):
        # ROLLUP()/CUBE()/GROUPING SETS() with an empty argument list is invalid SQL —
        # Postgres rejects it with 'syntax error at or near ")"'. It is reachable whenever
        # a caller aggregates but no target column carries agg 'group'/'group_null', as
        # frame_join_anti's existence subquery does. Fall back to plain grouping, which
        # emits no GROUP BY at all.
        no_grouping_columns = [{'source': 'Column1', 'target': 'Column1', 'dtype': 'text'}]
        plain = se.get_select_query(
            [self.table], self.source_columns, no_grouping_columns, [],
            aggregate=True, aggregation_type='group',
        )
        for aggregation_type in ('rollup', 'sets', 'cube'):
            with self.subTest(aggregation_type=aggregation_type):
                query = se.get_select_query(
                    [self.table], self.source_columns, no_grouping_columns, [],
                    aggregate=True, aggregation_type=aggregation_type,
                )
                self.assertNotIn('GROUP BY', compiled(query)[0])
                self.assertEquivalent(query, plain)

    def test_aggregate_false(self):
        # don't group by if aggregate is turned off
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=False,
            ),
            sqlalchemy.select(
                self.from_clause(self.groupby_column_1),
                self.from_clause(self.sum_column_2),
            ),
        )

    def test_distinct(self):
        # distinct
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.distinct_column_1, self.column_2],
                [],
                distinct=True
            ),
            sqlalchemy.select(
                self.from_clause(self.distinct_column_1),
                self.from_clause(self.column_2),
            ).distinct(
            #    self.from_clause(self.distinct_column_1)
            ),
        )

    def _distinct_sql(self, columns, **kwargs):
        return compiled(se.get_select_query(
            [self.table], self.source_columns, columns, [], distinct=True, **kwargs,
        ))[0]

    def test_distinct_skipped_for_aggregate_inside_expression(self):
        # sc-31634 repro: aggregate=False, the aggregate lives in the expression; StarRocks rejects DISTINCT (1064)
        rc = {
            'target': 'RC', 'source': None, 'agg': 'group', 'dtype': 'text',
            'expression': "func.sum(case((table.Column1 == 'A', 1), else_=0))",
        }
        query = self._distinct_sql([rc], aggregate=False)
        self.assertNotIn('DISTINCT', query)
        self.assertIn('sum(', query)

    def test_distinct_skipped_for_aggregate_with_constant(self):
        constant = {'target': 'Five', 'constant': '5', 'dtype': 'numeric'}
        self.assertNotIn('DISTINCT', self._distinct_sql([self.sum_column_2, constant], aggregate=True))

    def test_distinct_kept_for_windowed_aggregate(self):
        windowed = {
            'target': 'W', 'source': None, 'dtype': 'numeric',
            'expression': 'func.sum(table.Column2).over()',
        }
        self.assertIn('SELECT DISTINCT', self._distinct_sql([windowed], aggregate=False))

    def test_distinct_kept_for_plain_column(self):
        self.assertIn('SELECT DISTINCT', self._distinct_sql([self.distinct_column_1]))

    def test_distinct_kept_for_aggregate_with_group_by(self):
        self.assertIn('SELECT DISTINCT', self._distinct_sql([self.groupby_column_1, self.sum_column_2], aggregate=True))

    def test_distinct_kept_for_all_constant_projection(self):
        constant = {'target': 'Five', 'constant': '5', 'dtype': 'numeric'}
        self.assertIn('SELECT DISTINCT', self._distinct_sql([constant]))

    def test_dont_distinct_on_constant(self):
        # constants aren't included in distinct
        distinct_constant = {'target': 'Five', 'constant': '5', 'dtype': 'numeric', 'distinct': True}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.distinct_column_1, distinct_constant, self.column_2],
                [],
                distinct=True,
            ),
            sqlalchemy.select(
                self.from_clause(self.distinct_column_1),
                self.from_clause(distinct_constant),
                self.from_clause(self.column_2),
            ).distinct(
                #self.from_clause(self.distinct_column_1)
            ),
        )

    def test_dont_distinct_on_serial(self):
        # serials aren't included in distinct
        distinct_serial = {'target': 'RowCount', 'dtype': 'serial', 'distinct': True}
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.distinct_column_1, distinct_serial, self.column_2],
                [],
                distinct=True,
                use_row_number_for_serial=False,
            ),
            sqlalchemy.select(
                self.from_clause(self.distinct_column_1, use_row_number_for_serial=False),
                self.from_clause(self.column_2, use_row_number_for_serial=False),
            ).distinct(
                #self.from_clause(self.distinct_column_1, use_row_number_for_serial=False)
            ),
        )

    def test_distinct_on_serial_row_number(self):
        # serials row number is included in distinct
        distinct_serial = {'target': 'RowCount', 'dtype': 'serial', 'distinct': True}
        self.assertEquivalent(
            sqlalchemy.select(
                self.from_clause(self.distinct_column_1),
                self.from_clause(distinct_serial),
                self.from_clause(self.column_2),
            ).distinct(
                #self.from_clause(self.distinct_column_1),
                #self.from_clause(distinct_serial),
            ),
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.distinct_column_1, distinct_serial, self.column_2],
                [],
                distinct=True,
                use_row_number_for_serial=True,
            ),
        )

    def test_distinct_false(self):
        # don't apply distinct if distinct is turned off
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.distinct_column_1, self.column_2],
                [],
                distinct=False,
            ),
            sqlalchemy.select(
                self.from_clause(self.distinct_column_1),
                self.from_clause(self.column_2),
            ),
        )

    def test_having(self):
        # having
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], having='result.TargetColumn != 0'),
            se.apply_output_filter(se.get_select_query([self.table], self.source_columns, [self.target_column], []), 'result.TargetColumn != 0', {})
        )

    def test_use_target_slicer(self):
        # use_target_slicer
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, limit_target_start=10, limit_target_end=100),
            sqlalchemy.select(self.from_clause(self.target_column)).limit(90).offset(10),
        )

    def test_limit_defaults(self):
        # defaults are 0
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True),
            sqlalchemy.select(self.from_clause(self.target_column)).limit(0).offset(0),
        )

    def test_limit_target_end_not_start(self):
        # typical use case, 0-10
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, limit_target_end=10),
            sqlalchemy.select(self.from_clause(self.target_column)).limit(10).offset(0),
        )

    def test_count(self):
        # count
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [], [], count=True),
            sqlalchemy.select(sqlalchemy.func.count()).select_from(self.table),
        )

    def test_config(self):
        # args from config are the same as args passed in
        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [self.groupby_column_1, self.sum_column_2],
                [],
                aggregate=True,
            ),
            se.get_select_query([self.table], self.source_columns, [self.groupby_column_1, self.sum_column_2], [], config={'aggregate': True})
        )

    def test_config_lower_priority(self):
        # args passed in take precedence over args from config
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [], [], count=True, config={'count': False}),
            se.get_select_query([self.table], self.source_columns, [], [], count=True),
        )

    def test_config_special_falsy_case(self):
        # Tests that a bug in v1.0.2 is fixed
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, limit_target_start=0, limit_target_end=0, config={'limit_target_start': 10, 'limit_target_end': 100}),
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, limit_target_start=0, limit_target_end=0),
        )

    def test_config_present_but_null_limit_uses_default(self):
        # A step config that carries limit_target_end/start explicitly set to null
        # (rather than omitting the key) used to raise TypeError on `end - start`.
        self.assertEquivalent(
            se.get_select_query(
                [self.table], self.source_columns, [self.target_column], [],
                config={'use_target_slicer': True, 'limit_target_start': None, 'limit_target_end': None},
            ),
            se.get_select_query(
                [self.table], self.source_columns, [self.target_column], [],
                config={'use_target_slicer': True},
            ),
        )

    def test_config_present_but_null_matches_omitted_key(self):
        # Every fill_in-guarded param treats a present-but-null config value as absent.
        # use_target_slicer is forced on as an argument so the limit block really runs —
        # taking it from the null config would skip the block and make this vacuous.
        null_config = {
            name: None
            for name in (
                'aggregate', 'having', 'use_target_slicer', 'limit_target_start',
                'limit_target_end', 'distinct', 'count', 'disable_variables',
                'aggregation_type',
            )
        }
        self.assertEquivalent(
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, config=null_config),
            se.get_select_query([self.table], self.source_columns, [self.target_column], [], use_target_slicer=True, config={}),
        )

    def test_config_present_but_null_aggregation_type_still_groups(self):
        # aggregation_type is the only one of the nine not consumed by truthiness — it
        # drives the rollup/sets/cube equality chain. It is also the only one whose
        # signature default is not None ('group'), so its config value is reachable only
        # when the caller passes the argument as None explicitly. Assert the emitted
        # GROUP BY so this exercises the chain rather than comparing two no-ops.
        aggregated = [self.groupby_column_1, self.sum_column_2]
        query = se.get_select_query(
            [self.table], self.source_columns, aggregated, [],
            aggregation_type=None, config={'aggregate': True, 'aggregation_type': None},
        )
        self.assertIn('GROUP BY', compiled(query)[0])
        # Compared against an explicit 'group', not against another null, so the
        # assertion pins plain grouping rather than just "both sides agree".
        self.assertEquivalent(
            query,
            se.get_select_query(
                [self.table], self.source_columns, aggregated, [],
                aggregation_type='group', config={'aggregate': True},
            ),
        )

    def test_order(self):
        # everything is applied in the right order
        groupby_column_1_new = {'target': 'Category', 'source': 'Column1', 'dtype': 'text', 'agg': 'group'}
        sum_column_2_asc = {'target': 'Sum2', 'source': 'Column2', 'dtype': 'numeric', 'agg': 'sum', 'sort': {'ascending': True, 'order': 0}, 'distinct': True}
        sum_column_3_desc = {'target': 'Sum3', 'source': 'Column3', 'dtype': 'numeric', 'agg': 'sum', 'sort': {'ascending': False, 'order': 1}}

        self.assertEquivalent(
            se.get_select_query(
                [self.table],
                self.source_columns,
                [groupby_column_1_new, sum_column_2_asc, sum_column_3_desc],
                ['table.Column2 > 0'],
                aggregate=True,
                distinct=True,
                having='result.Category != "foobar"',
                use_target_slicer=True,
                limit_target_start=10,
                limit_target_end=100,
            ),
            se.apply_output_filter(
                sqlalchemy.select(
                    self.from_clause(groupby_column_1_new, aggregate=True),
                    self.from_clause(sum_column_2_asc, aggregate=True),
                    self.from_clause(sum_column_3_desc, aggregate=True),
                )
                .where(self.table.c.Column2 > 0)
                .order_by(
                    self.from_clause(sum_column_2_asc, sort=True, aggregate=True),
                    self.from_clause(sum_column_3_desc, sort=True, aggregate=True),
                )
                .group_by(
                    self.from_clause(groupby_column_1_new, aggregate=False, cast=False)
                )
                .distinct(
                    #self.from_clause(sum_column_2_asc, aggregate=True)
                ),
                'result.Category != "foobar"',
                {},
            )
            .limit(90)
            .offset(10)
        )

class TestSimpleSelectQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )
        self.target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}

    def test_basic_use_case(self):
        self.assertEquivalent(
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema'
            }, '_schema', None, {}),
            se.get_select_query([self.table], [self.source_columns], [self.target_column], []),
        )

    def test_source_where(self):
        self.assertEquivalent(
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'source_where': 'table.Column1 == "foobar"',
                'project_schema': 'anlz_schema'
            }, '_schema', None, {}),
            se.get_select_query([self.table], [self.source_columns], [self.target_column], ['table.Column1 == "foobar"']),
        )

    def test_source_alias(self):
        aliased_table = sqlalchemy.orm.aliased(self.table, name='table_alias')
        self.assertEquivalent(
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'source_alias': 'table_alias',
                'project_schema': 'anlz_schema'
            }, '_schema', None, {}),
            se.get_select_query([aliased_table], [self.source_columns], [self.target_column], []),
        )

class TestModifiedSelectQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )
        self.target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}

    def test_errors_when_no_fmt_or_mapping_fn(self):
        # no fmt or mapping_fn
        with self.assertRaises(se.SQLExpressionError):
            se.modified_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None)

    def test_fmt(self):
        # fmt
        self.assertEquivalent(
            se.modified_select_query({
                'source_b': 'table_12345',
                'source_columns_b': self.source_columns,
                'target_columns_b': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, fmt='{}_b'),
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, {}),
        )

    def test_mapping_fn(self):
        #mapping_fn
        self.assertEquivalent(
            se.modified_select_query({
                'source_b': 'table_12345',
                'source_columns_b': self.source_columns,
                'target_columns_b': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, mapping_fn=lambda x: f'{x}_b'),
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, {}),
        )

    def test_default(self):
        #default to standard key
        self.assertEquivalent(
            se.modified_select_query({
                'source_b': 'table_12345',
                'source_columns_b': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, fmt='{}_b'),
            se.simple_select_query({
                'source': 'table_12345',
                'source_columns': self.source_columns,
                'target_columns': [self.target_column],
                'project_schema': 'anlz_schema',
            }, 'schema', None, {}),
        )

class TestApplyOutputFilter(TestSQLExpression):
    def test_apply_output_filter(self):
        source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        table = se.get_table_rep(
            'table_12345',
            source_columns,
            'anlz_schema',
        )
        from_clause = curry(se.get_from_clause, [table], source_column_configs=[source_columns])
        target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}
        select = sqlalchemy.select(from_clause(target_column))
        result = select.subquery('result')
        self.assertEquivalent(
            se.apply_output_filter(select, 'result.TargetColumn != 0', {}),
            sqlalchemy.select(*result.columns).where(result.c.TargetColumn != 0)
        )

class TestGetInsertQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.source_table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )
        self.from_clause = curry(se.get_from_clause, [self.source_table], source_column_configs=[self.source_columns])
        self.target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}

    def test_basic_use_case(self):
        target_table_columns = [
            {'source': 'TargetColumn', 'dtype': 'text'}
        ]
        target_table = se.get_table_rep(
            'table_54321',
            target_table_columns,
            'anlz_schema',
        )
        select = sqlalchemy.select(self.from_clause(self.target_column))
        self.assertEquivalent(
            se.get_insert_query(target_table, [self.target_column], select),
            target_table.insert().from_select(['TargetColumn'], select)
        )

    def test_repeated_target_is_refused_by_name(self):
        target_table = se.get_table_rep('table_54321', [{'source': 'TargetColumn', 'dtype': 'text'}], 'anlz_schema')
        repeat = {'target': 'TargetColumn', 'source': 'Column2', 'dtype': 'text'}
        select = sqlalchemy.select(self.from_clause(self.target_column), self.from_clause(repeat))
        with self.assertRaisesRegex(se.SQLExpressionError, "^Column 'TargetColumn' appears more than once"):
            se.get_insert_query(target_table, [self.target_column, repeat], select)

    def test_serial(self):
        # Don't include serial columns
        serial_column = {'target': 'RowNumber', 'dtype': 'serial'}
        serial_target_table_columns = [{'source': 'TargetColumn', 'dtype': 'text'}, {'source': 'RowNumber', 'dtype': 'serial'}]
        serial_target_table = se.get_table_rep(
            'table_54321',
            serial_target_table_columns,
            'anlz_schema',
        )
        serial_select = sqlalchemy.select(self.from_clause(self.target_column), self.from_clause(serial_column))
        self.assertEquivalent(
            serial_target_table.insert().from_select(['TargetColumn'], serial_select),
            se.get_insert_query(
                serial_target_table,
                [self.target_column, serial_column],
                serial_select,
                use_row_number_for_serial=False,
            ),
        )

    def test_serial_row_number(self):
        # Include serial columns as row_number
        serial_column = {'target': 'RowNumber', 'dtype': 'serial'}
        serial_target_table_columns = [{'source': 'TargetColumn', 'dtype': 'text'}, {'source': 'RowNumber', 'dtype': 'serial'}]
        serial_target_table = se.get_table_rep(
            'table_54321',
            serial_target_table_columns,
            'anlz_schema',
        )
        serial_select = sqlalchemy.select(self.from_clause(self.target_column), self.from_clause(serial_column))
        self.assertEquivalent(
            serial_target_table.insert().from_select(['TargetColumn', 'RowNumber'], serial_select),
            se.get_insert_query(
                serial_target_table,
                [self.target_column, serial_column],
                serial_select,
                use_row_number_for_serial=True,
            ),
        )


class TestGetDeleteQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.source_table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )

    def test_delete_no_where(self):
        # If no where clause, delete everything
        self.assertEquivalent(
            se.get_delete_query(self.source_table, []),
            sqlalchemy.delete(self.source_table),
        )

    def test_delete_where(self):
        # if there's a where clause, use it
        self.assertEquivalent(
            se.get_delete_query(self.source_table, ['table.Column1 == "foobar"']),
            sqlalchemy.delete(self.source_table).where(self.source_table.c.Column1 == 'foobar'),
        )

# these tests error in v1.0.0, because import_data_query is not a true function and generates a random uuid for the temp table name. For testing purposes, I've added the ability to pass in a temp table name.
class TestImportDataQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns = [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.target_column = {'target': 'TargetColumn', 'source': 'Column1', 'dtype': 'text'}
        self.target_table_columns = [{'source': 'TargetColumn', 'dtype': 'text'}]
        self.target_table = se.get_table_rep(
            'table_54321',
            self.target_table_columns,
            'anlz_schema',
        )
        self.expected_temp_table_columns = [[
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'text'},
            {'source': 'Column3', 'dtype': 'text'},
            {'source': ':::DOCUMENT_PATH:::', 'dtype': 'path'},
            {'source': ':::FILE_NAME:::', 'dtype': 'file_name'},
            {'source': ':::TAB_NAME:::', 'dtype': 'tab_name'},
            {'source': ':::LAST_MODIFIED:::', 'dtype': 'last_modified'},
        ]]
        self.expected_temp_table = se.get_table_rep(
            'temp_table',
            self.expected_temp_table_columns[0],
            'anlz_schema',
            alias='text_import',
        )

    def test_basic_use_case(self):
        expected_target_column = {
            'target': 'TargetColumn',
            'source': 'Column1',
            'dtype': 'text',
            'expression': """func.import_col(get_column(table, 'Column1'), 'text', '', False)""",
        }
        self.assertEquivalent(
            se.import_data_query(
                '_schema',
                'table_54321',
                self.source_columns,
                [self.target_column],
                temp_table_id='temp_table',
                config={'project_schema': 'anlz_schema'},
            ),
            se.get_insert_query(
                self.target_table,
                [expected_target_column],
                se.get_select_query(
                    [self.expected_temp_table],
                    self.expected_temp_table_columns,
                    [expected_target_column],
                    [],
                ),
            ),
        )

    def test_trailing_negatives(self):
        # trailing_negatives
        expected_target_column_tn = {
            'target': 'TargetColumn',
            'source': 'Column1',
            'dtype': 'text',
            'expression': """func.import_col(get_column(table, 'Column1'), 'text', '', True)""",
        }
        self.assertEquivalent(
            se.import_data_query(
                '_schema',
                'table_54321',
                self.source_columns,
                [self.target_column],
                trailing_negatives=True,
                temp_table_id='temp_table',
                config={'project_schema': 'anlz_schema'},
            ),
            se.get_insert_query(
                self.target_table,
                [expected_target_column_tn],
                se.get_select_query(
                    [self.expected_temp_table],
                    self.expected_temp_table_columns,
                    [expected_target_column_tn],
                    [],
                    config={'project_schema': 'anlz_schema'},
                ),
            ),
        )

    def test_date_format(self):
        # date_format
        expected_target_column_df = {
            'target': 'TargetColumn',
            'source': 'Column1',
            'dtype': 'text',
            'expression': """func.import_col(get_column(table, 'Column1'), 'text', 'YYYYMMDD', False)""",
        }
        self.assertEquivalent(
            se.import_data_query(
                '_schema',
                'table_54321',
                self.source_columns,
                [self.target_column],
                date_format='YYYYMMDD',
                temp_table_id='temp_table',
                config={'project_schema': 'anlz_schema'},
            ),
            se.get_insert_query(
                self.target_table,
                [expected_target_column_df],
                se.get_select_query(
                    [self.expected_temp_table],
                    self.expected_temp_table_columns,
                    [expected_target_column_df],
                    [],
                    config={'project_schema': 'anlz_schema'},
                ),
            ),
        )

    def test_magic_columns(self):
        # magic columns
        magic_target_columns = [
            {'target': 'Path', 'dtype': 'path'},
            {'target': 'FileName', 'dtype': 'file_name'},
            {'target': 'TabName', 'dtype': 'tab_name'},
            {'target': 'LastModified', 'dtype': 'last_modified'},
        ]
        magic_target_table_columns = [
            {'source': 'Path', 'dtype': 'path'},
            {'source': 'FileName', 'dtype': 'file_name'},
            {'source': 'TabName', 'dtype': 'tab_name'},
            {'source': 'LastModified', 'dtype': 'last_modified'},
        ]
        magic_target_table = se.get_table_rep(
            'table_54321',
            magic_target_table_columns,
            'anlz_schema',
        )
        magic_expected_target_columns = [
            {
                'target': 'Path',
                'source': ':::DOCUMENT_PATH:::',
                'dtype': 'path',
                'expression': """func.import_col(get_column(table, ':::DOCUMENT_PATH:::'), 'path', '', False)""",
            },
            {
                'target': 'FileName',
                'source': ':::FILE_NAME:::',
                'dtype': 'file_name',
                'expression': """func.import_col(get_column(table, ':::FILE_NAME:::'), 'file_name', '', False)""",
            },
            {
                'target': 'TabName',
                'source': ':::TAB_NAME:::',
                'dtype': 'tab_name',
                'expression': """func.import_col(get_column(table, ':::TAB_NAME:::'), 'tab_name', '', False)""",
            },
            {
                'target': 'LastModified',
                'source': ':::LAST_MODIFIED:::',
                'dtype': 'last_modified',
                'expression': """func.import_col(get_column(table, ':::LAST_MODIFIED:::'), 'last_modified', '', False)""",
            },
        ]

        self.assertEquivalent(
            se.import_data_query(
                '_schema',
                'table_54321',
                self.source_columns,
                magic_target_columns,
                temp_table_id='temp_table',
                config={'project_schema': 'anlz_schema'},
            ),
            se.get_insert_query(
                magic_target_table,
                magic_expected_target_columns,
                se.get_select_query(
                    [self.expected_temp_table],
                    self.expected_temp_table_columns,
                    magic_expected_target_columns,
                    [],
                    config={'project_schema': 'anlz_schema'},
                ),
            ),
        )

# This function doesn't exist in v1.0.0. It's used to implement another function more clearly, and test more cleanly
class TestGetUpdateValue(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )
        self.dtype_map = {
            sc['source']: sc['dtype']
            for sc in self.source_columns
        }

    def test_nullify(self):
        null_target_col = {'source': 'Column1', 'nullify': 'True'}
        self.assertEqual(
            se.get_update_value(null_target_col, self.table, self.dtype_map, {}),
            (True, None)
        )

    def test_expression(self):
        expression_col = {'source': 'Column1', 'expression': '"foobar"'}
        self.assertEqual(
            se.get_update_value(expression_col, self.table, self.dtype_map, {}),
            (True, 'foobar')
        )

    def test_constant(self):
        constant_col = {'source': 'Column2', 'constant': '5'}
        include, value = se.get_update_value(constant_col, self.table, self.dtype_map, {})
        self.assertTrue(include)
        self.assertEquivalent(
            value,
            sqlalchemy.literal('5', type_=sqlalchemy.NUMERIC)
        )

    def test_number_constant(self):
        include, value = se.get_update_value({'source': 'Column1', 'constant': 5}, self.table, self.dtype_map, {})
        self.assertEquivalent(value, sqlalchemy.cast(sqlalchemy.literal(5), sqlalchemy_from_dtype('text')))

    def test_zero_constant_is_included(self):
        self.assertTrue(se.get_update_value({'source': 'Column2', 'constant': 0}, self.table, self.dtype_map, {})[0])

    def test_expression_none_returns_empty_string_for_text(self):
        empty_string_col = {'source': 'Column1', 'expression': 'None'}
        self.assertEqual(
            se.get_update_value(empty_string_col, self.table, self.dtype_map, {}),
            (True, u''),
        )

    def test_include_because_text(self):
        include_because_text_col = {'source': 'Column1'}
        self.assertEqual(
            se.get_update_value(include_because_text_col, self.table, self.dtype_map, {}),
            (True, u'')
        )

    def test_dont_include(self):
        dont_include_col = {'source': 'Column2'}
        # We don't care about the value, only about include
        self.assertFalse(se.get_update_value(dont_include_col, self.table, self.dtype_map, {})[0])

class TestGetUpdateQuery(TestSQLExpression):
    def setUp(self):
        self.source_columns =  [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.table = se.get_table_rep(
            'table_12345',
            self.source_columns,
            'anlz_schema',
        )
        self.dtype_map = {
            sc['source']: sc['dtype']
            for sc in self.source_columns
        }
        self.target_columns = [
            {'source': 'Column1', 'nullify': True},
            {'source': 'Column2', 'expression': '2'},
            {'source': 'Column3'},
        ]

    def test_basic_use_case(self):
        self.assertEquivalent(
            se.get_update_query(self.table, self.target_columns, [], self.dtype_map),
            sqlalchemy.update(self.table).values({'Column1': None, 'Column2': 2}),
        )

    def test_wheres(self):
        self.assertEquivalent(
            se.get_update_query(self.table, self.target_columns, ['table.Column1 == "foobar"'], self.dtype_map),
            sqlalchemy.update(self.table).where(self.table.c.Column1 == 'foobar').values({'Column1': None, 'Column2': 2}),
        )

    def test_empty_string(self):
        # weird empty string stuff
        # This one makes sense to me
        empty_string_col = {'source': 'Column1', 'expression': 'None'}
        self.assertEquivalent(
            se.get_update_query(self.table, [empty_string_col], [], self.dtype_map),
            sqlalchemy.update(self.table).values({'Column1': u''})
        )

    def test_empty_string_no_matter_what(self):
        # It works this way because it's impossible to type 'constant': '' in the UI
        include_because_text_col = {'source': 'Column1'}
        self.assertEquivalent(
            se.get_update_query(self.table, [include_because_text_col], [], self.dtype_map),
            sqlalchemy.update(self.table).values({'Column1': u''})
        )

    def test_nothing_to_update_raises(self):
        # Every excluded column leaves an empty values dict, which compiles to
        # `UPDATE ... SET  WHERE ...` -- a syntax error at the warehouse.
        for target_columns in ([], [{'source': 'Column2'}], [{'source': 'Column2'}, {'source': 'Column3'}]):
            with self.assertRaises(se.SQLExpressionError):
                se.get_update_query(self.table, target_columns, ['table.Column1 == "foobar"'], self.dtype_map)

    def test_nothing_to_update_error_names_the_columns(self):
        with self.assertRaises(se.SQLExpressionError) as caught:
            se.get_update_query(self.table, [{'source': 'Column2'}], [], self.dtype_map)
        self.assertIn('Column2', str(caught.exception))


class TestGetUpdateRewriteQuery(TestSQLExpression):
    """The projection form: wheres pick which rows change, not which rows come back."""

    def setUp(self):
        self.source_columns = [
            {'source': 'Column1', 'dtype': 'text'},
            {'source': 'Column2', 'dtype': 'numeric'},
            {'source': 'Column3', 'dtype': 'numeric'},
        ]
        self.table = se.get_table_rep('table_12345', self.source_columns, 'anlz_schema')
        self.dtype_map = {sc['source']: sc['dtype'] for sc in self.source_columns}

    def rewrite(self, target_columns, wheres=None, variables=None):
        return se.get_update_rewrite_query(
            self.table, self.source_columns, target_columns,
            wheres or [], self.dtype_map, variables,
        )

    def test_filter_becomes_a_case(self):
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column2', 'expression': 'table.Column2 * 2'}],
                         ['table.Column1 == "foobar"']),
            sqlalchemy.select(
                c.Column1.label('Column1'),
                sqlalchemy.case((c.Column1 == 'foobar', c.Column2 * 2), else_=c.Column2).label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_filter_never_becomes_a_where(self):
        sql, _ = compiled(self.rewrite(
            [{'source': 'Column2', 'expression': 'table.Column2 * 2'}],
            ['table.Column1 == "foobar"'],
        ))
        self.assertNotIn('WHERE', sql.upper())

    def test_projects_every_source_column_in_order(self):
        query = self.rewrite([{'source': 'Column2', 'constant': '5'}])
        self.assertEqual(
            [col.name for col in query.selected_columns],
            [sc['source'] for sc in self.source_columns],
        )

    def test_no_filter_emits_the_value_unconditionally(self):
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column2', 'nullify': True}]),
            sqlalchemy.select(
                c.Column1.label('Column1'),
                sqlalchemy.literal(None, type_=se.sqlalchemy_from_dtype('numeric')).label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_nullify_with_a_filter(self):
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column2', 'nullify': True}], ['table.Column1 == "foobar"']),
            sqlalchemy.select(
                c.Column1.label('Column1'),
                sqlalchemy.case(
                    (c.Column1 == 'foobar',
                     sqlalchemy.literal(None, type_=se.sqlalchemy_from_dtype('numeric'))),
                    else_=c.Column2,
                ).label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_text_column_with_no_value_blanks_matching_rows_only(self):
        # get_update_value's quirk: a text column listed with no constant/expression/
        # nullify is set to ''. Under a filter that must reach matching rows only.
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column1'}], ['table.Column2 == 1']),
            sqlalchemy.select(
                sqlalchemy.case(
                    (c.Column2 == 1, sqlalchemy.literal(u'', type_=se.sqlalchemy_from_dtype('text'))),
                    else_=c.Column1,
                ).label('Column1'),
                c.Column2.label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_unmapped_non_text_column_passes_through(self):
        # A numeric column with no value is excluded from the update, so it does not
        # reach the projection -- only the columns beside it do.
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column2'}, {'source': 'Column1', 'constant': 'x'}]),
            sqlalchemy.select(
                sqlalchemy.literal('x', type_=se.sqlalchemy_from_dtype('text')).label('Column1'),
                c.Column2.label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_unknown_update_column_raises(self):
        with self.assertRaises(se.SQLExpressionError):
            self.rewrite([{'source': 'ghost', 'constant': 'X'}])

    def test_nothing_to_update_raises(self):
        # The equivalent UPDATE was invalid SQL, so this always failed loudly. The
        # projection form is a valid query -- an exact copy -- so it must be rejected
        # here or the step reports success having changed nothing.
        for target_columns in ([], [{'source': 'Column2'}]):
            with self.assertRaises(se.SQLExpressionError):
                self.rewrite(target_columns)

    def test_variables_are_applied(self):
        c = self.table.c
        self.assertEquivalent(
            self.rewrite([{'source': 'Column1', 'constant': '{env}'}], variables={'env': 'prod'}),
            sqlalchemy.select(
                sqlalchemy.literal('prod', type_=se.sqlalchemy_from_dtype('text')).label('Column1'),
                c.Column2.label('Column2'),
                c.Column3.label('Column3'),
            ).select_from(self.table),
        )

    def test_awkward_column_names(self):
        source_columns = [
            {'source': 'Calendar Date', 'dtype': 'date'},
            {'source': '1.0', 'dtype': 'numeric'},
        ]
        table = se.get_table_rep('table_12345', source_columns, 'anlz_schema')
        query = se.get_update_rewrite_query(
            table, source_columns, [{'source': '1.0', 'constant': '5'}], [],
            {sc['source']: sc['dtype'] for sc in source_columns},
        )
        self.assertEqual([col.name for col in query.selected_columns], ['Calendar Date', '1.0'])


class TestApplyRules(TestSQLExpression):
    """A rule condition that compiles to no SQL must be rejected, not emitted.

    `valid_rules` only filters on the condition *text*. `and_()` is non-empty text
    that compiles to nothing: under `include_once` it makes `case()` emit
    `WHEN  THEN <id>` (unparseable), and without it SQLAlchemy drops the `WHERE`
    so the rule matches every row (sc-23440).
    """

    def setUp(self):
        source_columns = [
            {'source': 'combo', 'dtype': 'text'},
            {'source': 'amount', 'dtype': 'numeric'},
        ]
        table = se.get_table_rep('table_12345', source_columns, 'anlz_schema')
        self.source_query = sqlalchemy.select(table.c.combo, table.c.amount)

    def rules(self, *conditions):
        """One rule per condition, in order, with ids R0001, R0002, ..."""
        return pandas.DataFrame([
            {
                'rule_id': f'R{index + 1:04d}',
                'condition': condition,
                'include': True,
                'value': 'v',
            }
            for index, condition in enumerate(conditions)
        ])

    def apply(self, df_rules, include_once=True):
        return se.apply_rules(
            self.source_query, df_rules, rule_id_column='rule_id',
            target_columns=['value'], include_once=include_once,
        )

    def test_empty_predicate_raises_naming_the_rule(self):
        df_rules = self.rules("get_column(table, 'combo')=='x'", 'and_()')
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.apply(df_rules)
        self.assertIn('R0002', str(raised.exception))
        self.assertIn('and_()', str(raised.exception))

    def test_a_condition_may_read_an_alias_of_the_source(self):
        """An alias of a CTE is a CTE itself, of the query that reads the table the rules may not name."""
        highest = "sqlalchemy.select(func.max(table.amount.table.alias('o').c.amount)).scalar_subquery()"
        for include_once in (True, False):
            with self.subTest(include_once=include_once):
                _, query = self.apply(self.rules(f'table.amount == {highest}'), include_once=include_once)
                self.assertIn('FROM source AS o', str(query))

    def test_empty_predicate_raises_without_include_once(self):
        """The silent half: `.where(and_())` compiles away rather than failing."""
        df_rules = self.rules("get_column(table, 'combo')=='x'", 'and_()')
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.apply(df_rules, include_once=False)
        self.assertIn('R0002', str(raised.exception))

    def test_a_rule_holding_a_statement_is_refused(self):
        rule = "get_column(table, 'combo') == sqlalchemy.literal_column('(SELECT 1)')"
        for include_once in (True, False):
            with self.subTest(include_once=include_once), self.assertRaisesRegex(se.SQLExpressionError, 'SELECT 1'):
                self.apply(self.rules(rule), include_once=include_once)

    def test_null_predicate_raises(self):
        """`str(None)` is the non-empty 'None', so emptiness alone would miss it."""
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.apply(self.rules('null'))
        self.assertIn('R0001', str(raised.exception))

    def test_dialect_only_construct_is_not_mistaken_for_empty(self):
        """`str()` compiles under the default dialect, where `titlecase` raises.

        The rule is valid on StarRocks; the guard must not turn "I cannot render
        this here" into "this is empty".
        """
        df_rules = self.rules("func.titlecase(get_column(table, 'combo'))=='X'")
        _, query = self.apply(df_rules)
        self.assertIsNotNone(query)

    def test_render_failure_that_is_not_a_sqlalchemy_error_still_passes(self):
        """A compiler may raise anything — `slice_string` raises NotImplementedError.

        Probing the render must not turn an unrenderable predicate into a failed
        rule build; whatever it is, it is not empty.
        """
        df_rules = self.rules("func.slice_string(get_column(table, 'combo'), -3, 2)=='xx'")
        _, query = self.apply(df_rules)
        self.assertIsNotNone(query)

    def test_catchall_rule_is_accepted(self):
        """`and_(true)` is a real predicate — the guard must not reject it."""
        df_rules = self.rules("get_column(table, 'combo')=='x'", 'and_(true)')
        _, query = self.apply(df_rules)
        sql, _ = compiled(query)
        self.assertIn('WHEN true THEN', sql)
        self.assertNotIn('WHEN  THEN', sql)


class TestApplyRulesIterations(TestSQLExpression):
    """Rules in several iterations give one row per source row, later iterations overriding earlier ones.

    The SQL engine used to evaluate each iteration as its own pass and `UNION ALL`
    them, so every source row came out once per iteration (sc-29921). The pandas
    engine, `frame_manager.apply_rules`, is the reference.
    """

    ACCOUNTS = ['A', 'B', 'C', 'D']
    WAREHOUSES = ['starrocks', 'databend', 'snowflake', 'databricks']

    def setUp(self):
        self.table = sqlalchemy.table('source_rows', sqlalchemy.column('acct', sqlalchemy.Text))

    def rules(self, *rules):
        """One rule per `(account, iteration, tag)`, in priority order, with ids R1, R2, ..."""
        return pandas.DataFrame([
            {
                'rule_id': f'R{index + 1}',
                'account': account,
                'condition': f"get_column(table, 'acct')=='{account}'",
                'include': True,
                'iteration': iteration,
                'tag': tag,
            }
            for index, (account, iteration, tag) in enumerate(rules)
        ])

    def apply(self, df_rules):
        _, query = se.apply_rules(
            sqlalchemy.select(self.table.c.acct), df_rules, rule_id_column='rule_id', target_columns=['tag'],
        )
        return query

    def sql_rows(self, df_rules):
        """Run the SQL engine's query on DuckDB, one `(acct, rule_number, rule_id, tag)` per row.

        A row no rule matched is NULL throughout on SQL and `''` on pandas, a long-standing
        difference that a single iteration has too, so only those rows read NULL as `''`.
        """
        import duckdb
        from sqlalchemy.dialects import postgresql

        sql = str(self.apply(df_rules).compile(dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
        connection = duckdb.connect()
        connection.execute('CREATE TABLE source_rows (acct TEXT)')
        connection.executemany('INSERT INTO source_rows VALUES (?)', [[account] for account in self.ACCOUNTS])
        rows = connection.sql(f'SELECT acct, rule_number, rule_id, tag FROM ({sql})').fetchall()
        return sorted(
            (acct, '', '', '') if rule_id is None else (acct, rule_number, rule_id, tag)
            for acct, rule_number, rule_id, tag in rows
        )

    def pandas_rows(self, df_rules):
        """The pandas engine's answer for the same rules, in the same shape."""
        from plaidcloud.utilities import frame_manager

        df_pandas_rules = df_rules.assign(condition=[f'acct == "{account}"' for account in df_rules['account']])
        df_mapped, _ = frame_manager.apply_rules(
            pandas.DataFrame({'acct': self.ACCOUNTS}), df_pandas_rules, target_columns=['tag'], show_rules=True,
            verbose=False, rule_id_column='rule_id', raise_exceptions=True,
        )
        return sorted(df_mapped[['acct', 'rule_number', 'rule_id', 'tag']].itertuples(index=False, name=None))

    def test_single_iteration_is_unchanged(self):
        query = self.apply(self.rules(('A', 1, 'a'), ('B', 1, 'b')))
        sql, _ = compiled(query)
        self.assertNotIn('_iteration_', sql)
        self.assertIsInstance(query.selected_columns['rule_number'].type, sqlalchemy.Integer)

    def test_iterations_are_one_pass_with_text_rule_numbers(self):
        query = self.apply(self.rules(('A', 1, 'a'), ('B', 1, 'b'), ('B', 2, 'b2')))
        sql, _ = compiled(query)
        self.assertNotIn('UNION ALL', sql)
        self.assertIsInstance(query.selected_columns['rule_number'].type, sqlalchemy.Text)

    def test_iterations_compile_on_every_warehouse(self):
        query = self.apply(self.rules(('A', 1, 'a'), ('B', 2, 'b')))
        for warehouse in self.WAREHOUSES:
            with self.subTest(warehouse=warehouse):
                try:
                    sql, _ = _compiled(query, dialect=warehouse)
                except sqlalchemy.exc.NoSuchModuleError:
                    self.skipTest(f'{warehouse} dialect not installed')
                self.assertNotIn('UNION ALL', sql)

    def test_an_iteration_with_no_rules_is_skipped(self):
        """A `CASE` with no branches renders `CASE END`, which no warehouse accepts."""
        df_rules = self.rules(('A', 1, 'a'), ('B', 2, 'b'))
        df_rules.loc[1, 'include'] = False
        sql, _ = compiled(self.apply(df_rules))
        self.assertNotIn('CASE END', sql)

    def test_no_rules_in_any_iteration_raises(self):
        df_rules = self.rules(('A', 1, 'a'), ('B', 2, 'b'))
        df_rules['include'] = False
        with self.assertRaises(se.SQLExpressionError):
            self.apply(df_rules)

    @unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
    def test_matches_the_pandas_engine(self):
        scenarios = {
            'a later iteration overrides': [('A', 1, 'a'), ('B', 1, 'b'), ('B', 2, 'b2')],
            'a blank later value does not override': [('B', 1, 'b'), ('B', 2, '')],
            'matched only in a later iteration': [('A', 1, 'a'), ('C', 2, 'c2')],
            'first match wins within an iteration': [('A', 1, 'first'), ('A', 1, 'second'), ('B', 2, 'b')],
            'three iterations with gaps': [('A', 1, 'a1'), ('B', 2, 'b2'), ('A', 3, 'a3'), ('D', 3, 'd3')],
            'blank everywhere keeps the rule': [('A', 1, ''), ('A', 2, 'None'), ('B', 2, 'b')],
            'a blank marker is not written as a value': [('A', 1, 'None'), ('A', 2, ''), ('C', 1, 'nan')],
        }
        for name, rules in scenarios.items():
            df_rules = self.rules(*rules)
            with self.subTest(scenario=name):
                self.assertEqual(self.pandas_rows(df_rules), self.sql_rows(df_rules))

    @unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
    def test_a_rule_holding_null_leaves_the_column_null(self):
        """The one place several iterations do not match pandas, pinned rather than fixed.

        A rule whose target value is null sets nothing on either engine, but pandas
        leaves the `''` it starts each row with and SQL leaves NULL. A single iteration
        has always read NULL there, so this keeps the two SQL paths saying the same
        thing; changing it would change what every single-iteration step writes.
        """
        df_rules = self.rules(('A', 1, None), ('B', 2, 'b'))

        unmatched = [('C', '', '', ''), ('D', '', '', '')]

        self.assertEqual([('A', '0', 'R1', None), ('B', '1', 'R2', 'b')] + unmatched, self.sql_rows(df_rules))
        self.assertEqual([('A', '0', 'R1', ''), ('B', '1', 'R2', 'b')] + unmatched, self.pandas_rows(df_rules))


class TestHasConstant(unittest.TestCase):
    def test_zero_and_false_are_constants(self):
        for constant in (0, 0.0, False, '0', 'x'):
            with self.subTest(constant=constant):
                self.assertTrue(se.has_constant({'constant': constant}))

    def test_none_and_empty_are_not(self):
        for column in ({}, {'constant': None}, {'constant': ''}):
            with self.subTest(column=column):
                self.assertFalse(se.has_constant(column))


class TestTextConstant(unittest.TestCase):
    """Text is all the step form sends for a constant, so on every engine it has to build whether the statement is
    rendered with parameters or with `literal_binds`. An update's date, timestamp or time only has to with parameters."""

    DIALECTS = {
        name: sqlalchemy.dialects.registry.load(name)()
        for name in ('databend', 'starrocks', 'snowflake', 'databricks', 'postgresql', 'duckdb')
    }

    def statements(self, dtype: str, constant: object, variables: dict | None = None) -> dict[str, sqlalchemy.Executable]:
        """Each statement a step builds from the constant of its one `dtype` column."""
        source_columns = [{'source': 'c', 'dtype': dtype}]
        table = se.get_table_rep('t', source_columns, 'main')
        updates = [{'source': 'c', 'constant': constant}]
        return {
            'select': se.get_select_query(
                [table], [source_columns], [{'target': 'c', 'dtype': dtype, 'constant': constant}], [], variables=variables),
            'update': se.get_update_query(table, updates, [], {'c': dtype}, variables),
            'rewrite': se.get_update_rewrite_query(
                table, source_columns, updates, ['table.c.is_(None)'], {'c': dtype}, variables),
        }

    def parameterised(self, statement: sqlalchemy.Executable, dialect: sqlalchemy.Dialect) -> tuple[str, dict]:
        """The SQL and the parameter values as the driver is handed them."""
        compiled_statement = statement.compile(dialect=dialect)
        processors = {
            name: bind.type.dialect_impl(dialect).bind_processor(dialect) or ident
            for name, bind in compiled_statement.binds.items()
        }
        return str(compiled_statement), {name: processors[name](value) for name, value in compiled_statement.params.items()}

    def literal(self, statement: sqlalchemy.Executable, dialect: sqlalchemy.Dialect) -> str:
        return str(statement.compile(dialect=dialect, compile_kwargs={'literal_binds': True}))

    def written(self, dtype: str, constant: object, variables: dict | None = None,
                literal: tuple[str, ...] = ('select', 'update', 'rewrite')) -> list[object]:
        """What each statement leaves in the column of a one-row DuckDB table, those in `literal` run both ways."""
        values = []
        with sqlalchemy.create_engine('duckdb:///:memory:').connect() as connection:
            for name, statement in self.statements(dtype, constant, variables).items():
                runnables = [statement]
                if name in literal:
                    runnables.append(sqlalchemy.text(self.literal(statement, self.DIALECTS['duckdb']).replace(':', '\\:')))
                for runnable in runnables:
                    connection.exec_driver_sql(f'CREATE OR REPLACE TABLE main.t AS SELECT CAST(NULL AS {dtype}) AS c')
                    result = connection.execute(runnable)
                    if name == 'update':
                        result = connection.exec_driver_sql('SELECT c FROM main.t')
                    values.append(result.scalar_one())
        return values

    def test_true_and_false_build_what_a_json_boolean_does(self):
        for text, boolean in (('true', True), ('True', True), (' TRUE ', True), ('false', False), ('FALSE\n', False)):
            expected = self.statements('boolean', boolean)
            for name, statement in self.statements('boolean', text).items():
                for dialect_name, dialect in self.DIALECTS.items():
                    with self.subTest(text=text, statement=name, dialect=dialect_name):
                        self.assertEqual(self.parameterised(statement, dialect), self.parameterised(expected[name], dialect))
                        self.assertEqual(self.literal(statement, dialect), self.literal(expected[name], dialect))

    def test_boolean_constants_are_written(self):
        for constant, boolean in (('true', True), (' False ', False), (True, True), (False, False), (1, True), (0, False)):
            with self.subTest(constant=constant):
                self.assertEqual(self.written('boolean', constant), [boolean] * 6)

    def test_boolean_from_a_variable(self):
        for value, boolean in (('true', True), (' FALSE ', False), (True, True), (False, False)):
            with self.subTest(value=value):
                self.assertEqual(self.written('boolean', '{flag}', {'flag': value}), [boolean] * 6)

    def test_other_text_on_a_boolean_column_is_refused(self):
        for constant, value in (('yes', 'yes'), ('1', '1'), ('t', 't'), ('true false', 'true false'), ('  ', '  '),
                                ('{flag}', 'maybe'), ('{blank}', ''), ('{number}', '1')):
            with self.subTest(constant=constant):
                with self.assertRaises(se.SQLExpressionError) as caught:
                    self.statements('boolean', constant, {'flag': 'maybe', 'blank': '', 'number': 1})
                self.assertEqual(
                    str(caught.exception),
                    f"The constant for boolean column 'c' must be true or false, but it is {value!r}.")

    def test_an_update_refuses_other_text_on_a_boolean_column(self):
        table = se.get_table_rep('t', [{'source': 'c', 'dtype': 'boolean'}], 'main')
        with self.assertRaisesRegex(se.SQLExpressionError, "boolean column 'c' must be true or false, but it is 'yes'"):
            se.get_update_value({'source': 'c', 'constant': 'yes'}, table, {'c': 'boolean'}, {})

    def test_braces_stay_text_when_variables_are_disabled(self):
        with self.assertRaisesRegex(se.SQLExpressionError, r"it is '\{flag\}'"):
            se.constant_from_clause('{flag}', None, sqlalchemy.Boolean, 'c', {'flag': 'true'}, disable_variables=True)

    def test_selected_dates_and_times_are_cast_from_text(self):
        for dtype, text in (('date', '2026-01-31'), ('timestamp', '2026-01-31 10:20:30'), ('time', '10:20:30')):
            statement = self.statements(dtype, text)['select']
            for dialect_name, dialect in self.DIALECTS.items():
                with self.subTest(dtype=dtype, dialect=dialect_name):
                    self.assertIn(f"CAST('{text}' AS ", self.literal(statement, dialect).replace('try_cast', 'CAST'))
                    self.assertEqual(list(self.parameterised(statement, dialect)[1].values()), [text])

    def test_an_update_sends_a_date_or_time_uncast(self):
        """A cast would drop a timestamp's offset, and where it is a try-cast an invalid date would become NULL."""
        psycopg = sqlalchemy.dialects.registry.load('postgresql.psycopg')()
        for dtype, text in (('date', '2026-01-31'), ('timestamp', '2026-01-31T10:20:30+05:00'), ('time', '10:20:30')):
            statements = self.statements(dtype, text)
            for name in ('update', 'rewrite'):
                for dialect in (*self.DIALECTS.values(), psycopg):
                    with self.subTest(dtype=dtype, statement=name, dialect=dialect.name, driver=dialect.driver):
                        sent = statements[name].compile(dialect=dialect)
                        self.assertNotIn('CAST', str(sent).upper())
                        self.assertNotIn('::VARCHAR', str(sent))
                        self.assertEqual(list(sent.params.values()), [text])

    def test_an_update_keeps_the_offset_of_a_timestamp(self):
        statements = self.statements('timestamp', '2026-01-31T10:20:30+05:00')
        with sqlalchemy.create_engine('duckdb:///:memory:').connect() as connection:
            connection.exec_driver_sql('CREATE TABLE main.t AS SELECT CAST(NULL AS TIMESTAMPTZ) AS c')
            rewritten = connection.execute(statements['rewrite']).scalar_one()
            connection.execute(statements['update'])
            updated = connection.exec_driver_sql('SELECT c FROM main.t').scalar_one()
        moment = datetime.datetime(2026, 1, 31, 5, 20, 30, tzinfo=datetime.timezone.utc)
        self.assertEqual([rewritten, updated], [moment, moment])

    def test_dates_and_times_are_written(self):
        moment = datetime.datetime(2026, 1, 31, 10, 20, 30)
        for dtype, constant, value in (
            ('date', '2026-01-31', moment.date()), ('timestamp', '2026-01-31 10:20:30', moment),
            ('time', '10:20:30', moment.time()), ('date', '{year}-01-31', moment.date()),
        ):
            with self.subTest(dtype=dtype, constant=constant):
                self.assertEqual(self.written(dtype, constant, {'year': 2026}, literal=('select',)), [value] * 4)

    def test_an_interval_is_not_cast_to_the_datetime_that_stores_it(self):
        statements = self.statements('interval', '01:30:00')
        for name in ('update', 'rewrite'):
            for dialect_name in ('starrocks', 'snowflake'):
                with self.subTest(statement=name, dialect=dialect_name):
                    self.assertNotIn('CAST', str(statements[name].compile(dialect=self.DIALECTS[dialect_name])).upper())
        for name, statement in statements.items():
            with self.subTest(statement=name):
                self.assertEqual({type(bind.type) for bind in statement.compile().binds.values()}, {sqlalchemy.Interval})

    def test_an_update_of_a_text_column_has_no_cast(self):
        statements = self.statements('text', 'x')
        for name in ('update', 'rewrite'):
            for dialect_name, dialect in self.DIALECTS.items():
                with self.subTest(statement=name, dialect=dialect_name):
                    self.assertNotIn('CAST', self.literal(statements[name], dialect).upper())


class TestAggVocabulary(TestSQLExpression):
    """One definition of "this agg leaves the value alone", so callers stop restating it."""

    def test_every_agg_get_agg_fn_passes_through_is_a_passthrough(self):
        """The vocabulary must match `get_agg_fn`'s identity set minus the grouping tokens —
        `dont_group_null` included, which `frame_join_multi`'s hand-rolled spelling misses."""
        for agg in (None, '', 'dont_group', 'dont_group_null'):
            with self.subTest(agg=agg):
                self.assertIs(se.get_agg_fn(agg), ident)
                self.assertTrue(se.is_passthrough_agg(agg))

    def test_grouping_and_real_aggregates_are_not_passthroughs(self):
        for agg in ('group', 'group_null', 'sum', 'count', 'count_distinct', 'min'):
            with self.subTest(agg=agg):
                self.assertFalse(se.is_passthrough_agg(agg))

    def test_only_a_real_aggregate_contributes_one(self):
        self.assertTrue(se.column_contributes_an_aggregate({'source': 'a', 'agg': 'sum'}))
        self.assertFalse(se.column_contributes_an_aggregate({'source': 'a', 'agg': 'group'}))
        self.assertFalse(se.column_contributes_an_aggregate({'source': 'a', 'agg': 'dont_group'}))
        self.assertFalse(se.column_contributes_an_aggregate({'source': 'a'}))

    def test_a_constants_agg_contributes_nothing(self):
        """`constant_from_clause` hard-passes `None` as the agg, so it never reaches the SQL."""
        self.assertFalse(se.column_contributes_an_aggregate({'constant': 'x', 'agg': 'sum'}))

    def test_a_zero_constants_agg_contributes_nothing(self):
        self.assertFalse(se.column_contributes_an_aggregate({'constant': 0, 'agg': 'sum'}))


class TestAggregateProjectionRefusal(TestSQLExpression):
    """An aggregate step must not project a bare source column that is neither grouped nor
    aggregated (sc-30766).

    `agg: 'dont_group'` and an absent `agg` key both left the column unwrapped in the SELECT
    list while the GROUP BY omitted it, which StarRocks rejects. The defect is dtype-agnostic
    — `text` produces the identical invalid shape a vector column does — so these assertions
    are made on the rendered StarRocks SQL string, not on any classifier's verdict.
    """

    def setUp(self):
        self.source_columns = [[
            {'source': 'region', 'dtype': 'text'},
            {'source': 'note', 'dtype': 'text'},
            {'source': 'amount', 'dtype': 'numeric'},
        ]]
        self.table = se.get_table_rep('src', self.source_columns[0], 'sch')
        self.grouped_region = {'target': 'region', 'source': 'region', 'dtype': 'text', 'agg': 'group'}

    def render(self, *target_columns, **kwargs):
        kwargs.setdefault('aggregate', True)
        sql, _params = compiled(
            se.get_select_query([self.table], self.source_columns, list(target_columns), [], **kwargs),
            dialect='starrocks',
        )
        # `compiled` flattens newlines to spaces, so clause boundaries arrive as runs of
        # whitespace. Collapse them; the assertions pin SQL text, not indentation.
        return ' '.join(sql.split())

    def test_dont_group_source_column_is_refused(self):
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.render(self.grouped_region, {'target': 'note', 'source': 'note', 'dtype': 'text', 'agg': 'dont_group'})
        self.assertIn("'note'", str(raised.exception))
        self.assertIn('neither grouped nor aggregated', str(raised.exception))

    def test_missing_agg_source_column_is_refused(self):
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.render(self.grouped_region, {'target': 'note', 'source': 'note', 'dtype': 'text'})
        self.assertIn("'note'", str(raised.exception))
        self.assertIn('neither grouped nor aggregated', str(raised.exception))

    def test_refusal_names_the_offending_column_not_a_grouped_one(self):
        """The message has to point at the column the user must fix."""
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.render(
                self.grouped_region,
                {'target': 'amount', 'source': 'amount', 'dtype': 'numeric', 'agg': 'sum'},
                {'target': 'note_out', 'source': 'note', 'dtype': 'text', 'agg': 'dont_group'},
            )
        self.assertIn("'note_out'", str(raised.exception))
        self.assertNotIn("'region'", str(raised.exception))

    # --- shapes that were valid before the refusal and must render EXACTLY as they did ---

    def test_real_aggregate_still_renders(self):
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(sum(sch.src.amount) AS DECIMAL(38, 10)) AS amount '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(self.grouped_region, {'target': 'amount', 'source': 'amount', 'dtype': 'numeric', 'agg': 'sum'}),
        )

    def test_constant_still_renders(self):
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(%(param_1)s AS STRING) AS lit '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(self.grouped_region, {'target': 'lit', 'constant': 'x', 'dtype': 'text'}),
        )

    def test_zero_constant_naming_an_ungrouped_source_is_not_refused(self):
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(%(param_1)s AS DECIMAL(38, 10)) AS zero '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(self.grouped_region,
                        {'target': 'zero', 'constant': 0, 'source': 'note', 'dtype': 'numeric', 'agg': 'dont_group'}),
        )

    def test_dont_group_with_self_aggregating_expression_still_renders(self):
        """The Alteryx Summarize/WeightedAvg conversions are built exactly this way."""
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, '
            'CAST(sum(sch.src.amount) / count(sch.src.amount) AS DECIMAL(38, 10)) AS wavg '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(
                self.grouped_region,
                {
                    'target': 'wavg', 'dtype': 'numeric', 'agg': 'dont_group',
                    'expression': 'func.sum(table1.amount)/func.count(table1.amount)',
                },
            ),
        )

    def test_dont_group_with_a_non_aggregating_expression_is_refused(self):
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.render(
                self.grouped_region,
                {'target': 'note_text', 'dtype': 'text', 'agg': 'dont_group',
                 'expression': 'func.cast(table1.note, sqlalchemy.Text)'},
            )
        self.assertIn("'note_text'", str(raised.exception))
        self.assertIn('neither grouped nor aggregated', str(raised.exception))

    def test_dont_group_expression_over_a_grouped_column_still_renders(self):
        self.render(
            self.grouped_region,
            {'target': 'region_copy', 'dtype': 'text', 'agg': 'dont_group', 'expression': 'table1.region'},
        )

    def test_dont_group_expression_with_a_function_still_renders(self):
        self.render(
            self.grouped_region,
            {'target': 'note_lower', 'dtype': 'text', 'agg': 'dont_group', 'expression': 'func.lower(table1.note)'},
        )

    def test_dont_group_expression_shapes_that_supply_their_own_aggregate_still_render(self):
        """The exemption protects these converter shapes; a tightening to an aggregate-name
        list must not refuse them."""
        for label, expression in (
            ('cast of an aggregate', 'func.cast(func.sum(table1.amount), sqlalchemy.Text)'),
            ('min_by first', 'func.min_by(table1.note, table1.amount)'),
            ('max_by last', 'func.max_by(table1.note, table1.amount)'),
            ('window', 'func.sum(table1.amount).over()'),
            ('scalar subquery', 'sqlalchemy.select(func.max(table1.amount)).scalar_subquery()'),
        ):
            with self.subTest(shape=label):
                self.render(
                    self.grouped_region,
                    {'target': 'picked', 'dtype': 'text', 'agg': 'dont_group', 'expression': expression},
                )

    def test_dont_group_on_an_already_grouped_source_column_still_renders(self):
        """`SELECT region, region AS region_copy ... GROUP BY region` is legal SQL."""
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(sch.src.region AS STRING) AS region_copy '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(
                self.grouped_region,
                {'target': 'region_copy', 'source': 'region', 'dtype': 'text', 'agg': 'dont_group'},
            ),
        )

    def test_serial_row_number_still_renders(self):
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(row_number() OVER () AS SIGNED INTEGER) AS rn '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(self.grouped_region, {'target': 'rn', 'dtype': 'serial'}),
        )

    def test_count_query_ignores_an_ungrouped_projection(self):
        """`count` projects only count(*), so target_columns never reach the SELECT list."""
        self.assertEqual(
            'SELECT count(*) AS count_1 FROM sch.src GROUP BY sch.src.region',
            self.render(
                self.grouped_region,
                {'target': 'note', 'source': 'note', 'dtype': 'text', 'agg': 'dont_group'},
                count=True,
            ),
        )

    def test_a_constants_agg_does_not_arm_the_refusal(self):
        """`constant_from_clause` hard-passes `None` as the agg, so a constant's `agg` never
        reaches the SQL. It must not decide that this query aggregates either — `grouping_columns`
        ignores a constant for the same reason. `frame_join_multi` derives `aggregate` over every
        target column including constants, so a constant at `agg: 'sum'` is reachable."""
        columns = [
            {'source': 'region', 'target': 'region', 'dtype': 'text', 'agg': 'dont_group'},
            {'source': 'amount', 'target': 'amount', 'dtype': 'numeric', 'agg': 'dont_group'},
        ]
        without_constant = self.render(*columns)
        with_constant = self.render(*columns, {'target': 'tag', 'constant': 'x', 'dtype': 'text', 'agg': 'sum'})
        self.assertNotIn('GROUP BY', without_constant)
        self.assertNotIn('GROUP BY', with_constant)
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, '
            'CAST(sch.src.amount AS DECIMAL(38, 10)) AS amount, '
            'CAST(%(param_1)s AS STRING) AS tag FROM sch.src',
            with_constant,
        )

    def test_a_column_with_both_a_source_and_an_expression_is_not_refused(self):
        """The expression wins in `get_from_clause`, so the `source` key is inert — a column
        carrying both must be read as an expression. Pins the `expression` arm of the skip,
        which a source-less expression column cannot reach."""
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, '
            'CAST(sum(sch.src.amount) AS DECIMAL(38, 10)) AS agg_amount '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(
                self.grouped_region,
                {
                    'source': 'amount', 'target': 'agg_amount', 'dtype': 'numeric',
                    'agg': 'dont_group', 'expression': 'func.sum(table1.amount)',
                },
            ),
        )

    def test_an_expression_backed_grouping_column_does_not_excuse_an_ungrouped_projection(self):
        """The GROUP BY is read for the columns it actually references, so grouping on an
        expression does not wave the check through. Converter output groups on expressions
        routinely."""
        with self.assertRaises(se.SQLExpressionError) as raised:
            self.render(
                {'target': 'r', 'dtype': 'text', 'agg': 'group', 'expression': 'table1.region'},
                {'source': 'note', 'target': 'note', 'dtype': 'text', 'agg': 'dont_group'},
            )
        self.assertIn("'note'", str(raised.exception))

    def test_a_grouping_expression_over_the_projected_column_is_accepted(self):
        """`SELECT note ... GROUP BY CAST(note AS STRING)` references the column in its own
        GROUP BY, so it is not the defect this refuses."""
        self.assertEqual(
            'SELECT CAST(sch.src.note AS STRING) AS r, CAST(sch.src.note AS STRING) AS note_out '
            'FROM sch.src GROUP BY CAST(sch.src.note AS STRING)',
            self.render(
                {'target': 'r', 'dtype': 'text', 'agg': 'group', 'expression': 'table1.note'},
                {'source': 'note', 'target': 'note_out', 'dtype': 'text', 'agg': 'dont_group'},
            ),
        )

    def test_the_remedy_never_names_something_the_dtype_refuses(self):
        """A vector refuses `joinable_as_key` AND `default_agg`, so neither "Group By" nor
        "choose an aggregation" is available — naming either sends the user round a loop. This
        is the trigger to expect, since vector is what `agg_type` answers `dont_group` for."""
        source_columns = [[{'source': 'region', 'dtype': 'text'}, {'source': 'embedding', 'dtype': 'vector'}]]
        table = se.get_table_rep('src', source_columns[0], 'sch')
        with self.assertRaises(se.SQLExpressionError) as raised:
            se.get_select_query(
                [table], source_columns,
                [
                    self.grouped_region,
                    {'source': 'embedding', 'target': 'embedding', 'dtype': 'vector', 'agg': 'dont_group'},
                ],
                [], aggregate=True,
            )
        message = str(raised.exception)
        self.assertIn("'embedding'", message)
        self.assertIn('neither grouped nor aggregated', message)
        self.assertIn('can be neither grouped nor aggregated', message)
        self.assertNotIn('Group By', message)

    def test_two_sources_of_the_same_name_are_not_confused(self):
        """Keyed on the `Table` object, not its name. Two tables can share a name — the same
        table name in two schemas, which `frame_join_multi` accepts from MCP — and grouping one
        side's `region` must not excuse projecting the other's. An `Alias` already carries a
        distinct `.name`, so this cross-schema pair is the case that discriminates."""
        left = se.get_table_rep('src', self.source_columns[0], 'sch_a')
        right = se.get_table_rep('src', self.source_columns[0], 'sch_b')
        self.assertEqual(right.name, left.name)  # the collision the check must survive
        self.assertIsNot(right, left)
        with self.assertRaises(se.SQLExpressionError) as raised:
            se.get_select_query(
                [left, right], [self.source_columns[0], self.source_columns[0]],
                [
                    {'source': 'region', 'target': 'region', 'dtype': 'text', 'agg': 'group',
                     'source_table': 'table1'},
                    {'source': 'region', 'target': 'other_region', 'dtype': 'text',
                     'agg': 'dont_group', 'source_table': 'table2'},
                ],
                [], aggregate=True,
            )
        self.assertIn("'other_region'", str(raised.exception))

    def test_a_magic_column_is_not_refused(self):
        """Not an exemption in the body — a magic column carries no `source`, which is the only
        way `get_from_clause` renders it as a magic literal at all."""
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(%(param_1)s AS STRING) AS src_name '
            'FROM sch.src GROUP BY sch.src.region',
            self.render(self.grouped_region, {'target': 'src_name', 'dtype': 'source_table_name'}),
        )

    def test_aggregation_on_with_nothing_grouped_or_aggregated_still_renders(self):
        """No grouping column and no real aggregate means no GROUP BY is emitted at all, so
        the projection is plain, valid SQL. frame_join_anti's existence subquery is built
        this way."""
        sql = self.render({'target': 'note', 'source': 'note', 'dtype': 'text', 'agg': 'dont_group'})
        self.assertEqual('SELECT CAST(sch.src.note AS STRING) AS note FROM sch.src', sql)
        self.assertNotIn('GROUP BY', sql)

    def test_non_aggregate_step_still_projects_the_column(self):
        self.assertEqual(
            'SELECT CAST(sch.src.region AS STRING) AS region, CAST(sch.src.note AS STRING) AS note FROM sch.src',
            self.render(
                self.grouped_region,
                {'target': 'note', 'source': 'note', 'dtype': 'text', 'agg': 'dont_group'},
                aggregate=False,
            ),
        )


class TestFloatIsDouble(unittest.TestCase):
    """`cast(x, Float)` is 64-bit everywhere; StarRocks and Databend FLOAT is 32-bit and loses precision on amounts (sc-31931)."""

    EXPECTED = {
        'postgresql': 'CAST(t.amt AS DOUBLE PRECISION)',
        'snowflake': 'CAST(t.amt AS DOUBLE)',
        'databend': 'CAST(t.amt AS DOUBLE)',
        'starrocks': 'CAST(t.amt AS DOUBLE)',
    }

    def test_float_names_cast_to_double(self):
        table = sqlalchemy.table('t', sqlalchemy.column('amt', sqlalchemy.Text))
        for type_name in ('Float', 'float', 'FLOAT'):
            expression = se.eval_expression(f"cast(get_column(table, 'amt'), {type_name})", {}, [table])
            for dialect, cast in self.EXPECTED.items():
                with self.subTest(type_name=type_name, dialect=dialect):
                    try:
                        sql, _ = _compiled(sqlalchemy.select(expression), dialect=dialect)
                    except sqlalchemy.exc.NoSuchModuleError:
                        self.skipTest(f'{dialect} dialect not installed')
                    self.assertIn(cast, sql)

    def test_float_precision(self):
        """Float(p > 24) is double everywhere (StarRocks rejects a sized Double); Float(p <= 24) stays single."""
        table = sqlalchemy.table('t', sqlalchemy.column('amt', sqlalchemy.Text))
        expected = {
            'Float(53)': self.EXPECTED,
            'Float(precision=53)': self.EXPECTED,
            'Float(10)': {
                'postgresql': 'CAST(t.amt AS FLOAT(10))',
                'snowflake': 'CAST(t.amt AS FLOAT)',
                'databend': 'CAST(t.amt AS FLOAT)',
                'starrocks': 'CAST(t.amt AS FLOAT)',
            },
        }
        for type_expr, casts in expected.items():
            expression = se.eval_expression(f"cast(get_column(table, 'amt'), {type_expr})", {}, [table])
            for dialect, cast in casts.items():
                with self.subTest(type_expr=type_expr, dialect=dialect):
                    sql, _ = _compiled(sqlalchemy.select(expression), dialect=dialect)
                    self.assertIn(cast, sql)


class TestStarRocksCastTargets(unittest.TestCase):
    """Every expression-namespace and dtype cast renders a CAST of the right width on StarRocks.

    The MySQL-derived compiler drops casts it has no MySQL target for, renders BIGINT as
    SIGNED INTEGER (32-bit INT before StarRocks 4.1.3) and an unsized Numeric as
    DECIMAL (= DECIMAL(10, 0)).
    """

    NAMESPACE = {
        'float': 'DOUBLE',
        'bigint': 'BIGINT',
        'numeric': 'DECIMAL(38, 10)',
        'currency': 'DECIMAL(18, 4)',
        'json': 'JSON',
        'text': 'STRING',
        'integer': 'SIGNED INTEGER',
        'boolean': 'BOOLEAN',
        'date': 'DATE',
        'timestamp': 'DATETIME',
    }
    DTYPES = {
        'float': 'DOUBLE',
        'double': 'DOUBLE',
        'bigint': 'BIGINT',
        'numeric': 'DECIMAL(38, 10)',
        'json': 'JSON',
        'vector': 'ARRAY<FLOAT>',
    }
    TYPES = {
        sqlalchemy.Float(10): 'FLOAT',
        sqlalchemy.Float(53): 'DOUBLE',
        sqlalchemy.Numeric(20, 4): 'DECIMAL(20, 4)',
    }

    def assert_cast(self, type_, target):
        table = sqlalchemy.table('t', sqlalchemy.column('c', sqlalchemy.Text))
        sql, _ = _compiled(sqlalchemy.select(sqlalchemy.cast(table.c.c, type_)), dialect='starrocks')
        self.assertIn(f'CAST(t.c AS {target})', sql)

    def test_namespace_types(self):
        for name, target in self.NAMESPACE.items():
            with self.subTest(name=name):
                self.assert_cast(se.get_safe_dict([])[name], target)

    def test_dtypes(self):
        for dtype, target in self.DTYPES.items():
            with self.subTest(dtype=dtype):
                self.assert_cast(sqlalchemy_from_dtype(dtype), target)

    def test_sized_types(self):
        for type_, target in self.TYPES.items():
            with self.subTest(type_=type_):
                self.assert_cast(type_, target)


if __name__ == '__main__':
    unittest.main()
