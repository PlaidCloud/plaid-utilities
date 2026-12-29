# coding=utf-8
import asyncio
import contextlib
import datetime
import importlib.util
import json
import os
import pickle
import re
import sqlite3
import subprocess
import sys
import textwrap
import unittest
import uuid as uuid_mod

import sqlalchemy

# from toolz.functoolz import curry
# from toolz.functoolz import identity as ident
# from plaidcloud.rpc.database import PlaidUnicode
from plaidcloud.rpc.database import GUIDHyphens
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.exc import CompileError

from plaidcloud.utilities import sql_expression
from plaidcloud.utilities import sqlalchemy_functions as sf

# from plaidcloud.utilities.analyze_table import compiled


__author__ = "Patrick Buxton"
__copyright__ = "© Copyright 2009-2023, Tartan Solutions, Inc"
__credits__ = ["Patrick Buxton"]
__license__ = "Apache 2.0"
__maintainer__ = "Patrick Buxton"
__email__ = "patrick.buxton@tartansolutions.com"


class BaseTest(unittest.TestCase):

    dialect = 'greenplum'

    def setUp(self) -> None:
        self.eng = sqlalchemy.create_engine(f'{self.dialect}://127.0.0.1/')

class DatabendTest(BaseTest):

    dialect = 'databend'


class StarrocksTest(BaseTest):

    dialect = 'starrocks'


class SnowflakeTest(BaseTest):

    dialect = 'snowflake'


class DatabricksTest(BaseTest):

    dialect = 'databricks'


class TestImportCol(BaseTest):

    def test_import_col_text(self):
        expr = sqlalchemy.func.import_col('Column1', 'text', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('%(import_col_1)s', str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])

    def test_import_col_numeric(self):
        expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = %(regexp_replace_3)s) '
                         'THEN %(param_1)s ELSE CAST(%(import_col_1)s AS NUMERIC) END'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])
        self.assertEqual('', compiled.params['regexp_replace_3'])
        self.assertEqual(0.0, compiled.params['param_1'])

    def test_import_col_currency_empty_cell_is_zero(self):
        # Money columns mirror numeric's empty-cell semantics (0.0, not NULL)
        # so re-typing a column to currency doesn't change import behavior.
        expr = sqlalchemy.func.import_col('Column1', 'currency', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(0.0, compiled.params['param_1'])

    def test_import_col_numeric_trailing_negatives(self):
        expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', True)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = %(regexp_replace_3)s) '
                        'THEN %(param_1)s ELSE to_number(%(import_col_1)s, %(to_number_1)s) END'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])
        self.assertEqual('', compiled.params['regexp_replace_3'])
        self.assertEqual(0.0, compiled.params['param_1'])
        self.assertEqual('9999999999999999999999999D9999999999999999999999999MI', compiled.params['to_number_1'])


class TestStarrocksIntervalImport(StarrocksTest):
    """A duration is a DATETIME on StarRocks: 1970-01-01 00:00:00 + the duration."""

    def _compiled(self):
        expr = sf.import_col('Column1', 'interval', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        return str(compiled), compiled.params

    def test_is_datetime_arithmetic_not_an_interval_cast(self):
        sql, _ = self._compiled()
        self.assertNotIn('::interval', sql)
        self.assertIn('microseconds_add(CAST(', sql)
        self.assertTrue(sql.startswith('CASE WHEN (regexp_replace('))  # blank is NULL
        self.assertIn('THEN NULL ELSE CASE WHEN (regexp(', sql)
        self.assertTrue(sql.endswith(') END END'))  # no ELSE: unparseable is NULL

    def test_typed_staging_keeps_the_cast_without_the_blank_check(self):
        # Interval stages as TEXT, so typed staging keeps this cast; the converter nulls blanks itself.
        flag_off_sql, _ = self._compiled()
        with sf.typed_staging_compilation():
            sql, _ = self._compiled()
        self.assertTrue(sql.startswith('CASE WHEN (regexp('))
        self.assertTrue(flag_off_sql.endswith(sql + ' END'))

    def test_the_compiled_sql_lands_what_plaid_writes(self):
        # Run the real SQL on sqlite with StarRocks' functions stood in for.
        def regexp_extract(text, pattern, n):
            m = re.search(pattern, text)
            return (m.group(n) or '') if m else ''

        def microseconds_add(base, n):
            return str(datetime.datetime.fromisoformat(base) + datetime.timedelta(microseconds=n))

        db = sqlite3.connect(':memory:')
        db.create_function('regexp', 2, lambda text, pattern: int(re.search(pattern, text) is not None))
        db.create_function('regexp_extract', 3, regexp_extract)
        db.create_function('regexp_replace', 3, lambda text, pattern, repl: re.sub(pattern, repl, text))
        db.create_function('rpad', 3, lambda text, n, pad: text.ljust(n, pad))
        db.create_function('microseconds_add', 2, microseconds_add)

        sql, params = self._compiled()
        sql = re.sub(r'%\((\w+)\)s', r':\1', sql).replace('AS DATETIME', 'AS TEXT')

        cases = {
            '0 days 01:30:00': '1970-01-01 01:30:00',
            '01:30:00': '1970-01-01 01:30:00',
            '5 days 00:00:00': '1970-01-06 00:00:00',
            '1 day 02:00:00': '1970-01-02 02:00:00',
            '2 days 03:04:05': '1970-01-03 03:04:05',
            '0 days 00:00:01.5': '1970-01-01 00:00:01.500000',
            '0 days 00:00:00.000123': '1970-01-01 00:00:00.000123',
            '2 days': '1970-01-03 00:00:00',
            '-2 days': '1969-12-30 00:00:00',
            '1 day': '1970-01-02 00:00:00',
            '0 days 00:00:00.000000001': '1970-01-01 00:00:00',
            '0 days 00:00:00.123456789': '1970-01-01 00:00:00.123456',
            '-1 days +23:59:59': '1969-12-31 23:59:59',
            '-1 days +21:00:00': '1969-12-31 21:00:00',
            '': None,
            '   ': None,
            '30 hours': None,
            'abc': None,
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                row = db.execute(f'SELECT {sql}', {**params, 'import_col_1': text}).fetchone()
                self.assertEqual(expected, row[0])


_PARSED = 'parsed:'  # sqlite has no JSON type, so this tells a JSON value from a string that holds its text


def _starrocks_parse_json(text):
    """StarRocks' PARSE_JSON: text that opens as an object, an array or a string and isn't JSON is NULL, and any other
    text is a string, a number or true included."""
    if text is None:
        return None
    if text.lstrip()[:1] not in tuple('{["'):
        return _PARSED + json.dumps(text)
    try:
        return _PARSED + json.dumps(json.loads(text))
    except ValueError:
        return None


def _parsed_value(held):
    assert held.startswith(_PARSED), f'{held[:60]!r} was not parsed'
    return json.loads(held.removeprefix(_PARSED))


class TestStarrocksJsonImport(StarrocksTest):
    """A JSON column's staged text, run on sqlite with StarRocks' functions stood in for."""

    def setUp(self) -> None:
        super().setUp()
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.create_function(
            'regexp', 2, lambda text, pattern: None if text is None else int(re.search(pattern, text) is not None))
        self.db.create_function(
            'regexp_replace', 3, lambda text, pattern, repl: None if text is None else re.sub(pattern, repl, text))
        self.db.create_function(
            'concat', -1, lambda *parts: None if None in parts or len(''.join(parts)) > 1048576 else ''.join(parts))
        self.db.create_function('parse_json', 1, _starrocks_parse_json)
        self.db.create_function('json_length', 1, lambda held: None if held is None else len(_parsed_value(held)))
        self.db.create_function('json_query', 2, lambda held, path: _PARSED + json.dumps(_parsed_value(held)[int(path[2:-1])]))

    def _landed(self, text):
        """What `text` lands as from the text staging and from the typed one, None for NULL."""
        landed = []
        for staging in (contextlib.nullcontext, sf.typed_staging_compilation):
            with staging():
                compiled = sf.import_col('Column1', 'json', '', False).compile(
                    dialect=self.eng.dialect, compile_kwargs={'render_postcompile': True})
            sql = re.sub(r'%\((\w+)\)s', r':\1', str(compiled))
            landed += self.db.execute(f'SELECT {sql}', {**compiled.params, 'import_col_1': text}).fetchone()
        return [held if held is None else _parsed_value(held) for held in landed]

    def test_json_text_lands_as_the_value_it_spells(self):
        for text in ('{"a": 1}', ' {"a": [1, null]}\n', '[1, "b"]', '[]', '123', ' -1.5 ', '1e3', 'true', 'false', '"text"',
                     '"1,2"'):
            with self.subTest(text=text):
                self.assertEqual([json.loads(text)] * 2, self._landed(text))

    def test_text_that_is_not_json_lands_null(self):
        for text in ('abc', '1,2', '"a","b"', '1],[2', '{"a":1', "{'a': 1}", '[1,2', 'True', '01', '', '  ', None):
            with self.subTest(text=text):
                self.assertEqual([None] * 2, self._landed(text))

    def test_a_document_longer_than_concat_returns_lands_whole(self):
        long_text = 'z' * 1048576
        for document in ({'a': long_text}, [long_text], long_text):
            with self.subTest(type=type(document)):
                self.assertEqual([document] * 2, self._landed('\n' + json.dumps(document)))


class TestImportColDatabend(DatabendTest):

    def test_import_col_text(self):
        expr = sqlalchemy.func.import_col('Column1', 'text', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('%(import_col_1)s', str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])

    def test_import_col_numeric(self):
        expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, '
                         '%(regexp_replace_2)s) = %(regexp_replace_3)s) THEN %(param_1)s ELSE '
                         'CAST(CASE WHEN (to_string(regexp_replace(%(import_col_1)s, '
                         '%(regexp_replace_4)s, %(regexp_replace_5)s)) = %(to_string_1)s) THEN NULL '
                         'ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                         '%(regexp_replace_5)s) END AS DECIMAL(38, 10)) END'), str(compiled))

        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])
        self.assertEqual('', compiled.params['regexp_replace_3'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_4'])
        self.assertEqual('', compiled.params['regexp_replace_5'])
        self.assertEqual(0.0, compiled.params['param_1'])
        self.assertEqual('NaN', compiled.params['to_string_1'])

    def test_import_col_numeric_trailing_negatives(self):
        expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', True)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, '
                         '%(regexp_replace_2)s) = %(regexp_replace_3)s) THEN %(param_1)s ELSE '
                         'CAST(CASE WHEN (to_string(CASE WHEN '
                         'regexp_like(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                         '%(regexp_replace_5)s), %(regexp_like_1)s) THEN concat(%(concat_1)s, '
                         'replace(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                         '%(regexp_replace_5)s), %(replace_1)s, %(replace_2)s)) ELSE '
                         'regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s) '
                         'END) = %(to_string_1)s) THEN NULL ELSE CASE WHEN '
                         'regexp_like(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                         '%(regexp_replace_5)s), %(regexp_like_1)s) THEN concat(%(concat_1)s, '
                         'replace(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                         '%(regexp_replace_5)s), %(replace_1)s, %(replace_2)s)) ELSE '
                         'regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s) '
                         'END END AS DECIMAL(38, 10)) END'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])
        self.assertEqual('', compiled.params['regexp_replace_3'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_4'])
        self.assertEqual('', compiled.params['regexp_replace_5'])
        self.assertEqual(0.0, compiled.params['param_1'])
        self.assertEqual('NaN', compiled.params['to_string_1'])
        self.assertEqual('^[0-9]*\\.?[0-9]*-$', compiled.params['regexp_like_1'])
        self.assertEqual('-', compiled.params['concat_1'])
        self.assertEqual('-', compiled.params['replace_1'])
        self.assertEqual('', compiled.params['replace_2'])

    def test_import_col_interval(self):
        expr = sqlalchemy.func.import_col('Column1', 'interval', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = %(regexp_replace_3)s) '
                          'THEN NULL ELSE to_interval(%(import_col_1)s) END'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])
        self.assertEqual('', compiled.params['regexp_replace_3'])

    def test_import_cast_currency(self):
        expr = sqlalchemy.func.import_cast('Column1', 'currency', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CAST(CASE WHEN (to_string(regexp_replace(%(import_cast_1)s, '
                          '%(regexp_replace_1)s, %(regexp_replace_2)s)) = %(to_string_1)s) THEN NULL '
                          'ELSE regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s) END AS DECIMAL(18, 4))'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_cast_1'])
        self.assertEqual('NaN', compiled.params['to_string_1'])

    def test_import_cast_currency_trailing_negatives(self):
        # Shares numeric's sign-fixup logic but must still land on DECIMAL(18, 4)
        expr = sqlalchemy.func.import_cast('Column1', 'currency', 'YYYY-MM-DD', True)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CAST(CASE WHEN (to_string(CASE WHEN regexp_like(regexp_replace(%(import_cast_1)s, '
                          '%(regexp_replace_1)s, %(regexp_replace_2)s), %(regexp_like_1)s) THEN '
                          'concat(%(concat_1)s, replace(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(replace_1)s, %(replace_2)s)) ELSE '
                          'regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) END) '
                          '= %(to_string_1)s) THEN NULL ELSE CASE WHEN '
                          'regexp_like(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(regexp_like_1)s) THEN concat(%(concat_1)s, '
                          'replace(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(replace_1)s, %(replace_2)s)) ELSE '
                          'regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) END '
                          'END AS DECIMAL(18, 4))'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_cast_1'])


# class TestLeft(BaseTest):
#     def test_left(self):
#         expr = sqlalchemy.func.left('somestring', 5)
#         compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
#         self.assertEqual(str(compiled), 'CAST(SUBSTRING(CAST(%(left_1)s AS TEXT) FROM %(substring_1)s FOR CAST(%(left_2)s AS INTEGER)) AS TEXT)')
#         self.assertEqual('somestring', compiled.params['left_1'])
#         self.assertEqual(1, compiled.params['substring_1'])
#         self.assertEqual(5, compiled.params['left_2'])

class TestImportColStarrocks(TestImportCol, StarrocksTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_import_col_numeric(self):
        # sc-30414: the whitespace squash reaches the CAST, matching Databend —
        # it used to be probed for emptiness and then thrown away, so '1 234'
        # cast as raw text and imported as NULL.
        self.assertEqual(
            "CASE WHEN (regexp_replace('Column1', '\\\\s*', '') = '') THEN 0.0 "
            "ELSE CAST(regexp_replace('Column1', '\\\\s*', '') AS DECIMAL(38, 10)) END",
            self._sql(sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)))

    def test_import_col_numeric_trailing_negatives(self):
        # sc-30414: '123-' must import as -123, as it does on Databend. This
        # used to route through to_number(col, '...MI'), whose StarRocks variant
        # ignored the mask entirely and cast the raw '123-' to DECIMAL (NULL).
        self.assertIn(
            "CASE WHEN (regexp(regexp_replace('Column1', '\\\\s*', ''), '^[0-9]*\\\\.?[0-9]*-$') = 1) "
            "THEN concat('-', replace(regexp_replace('Column1', '\\\\s*', ''), '-', ''))",
            self._sql(sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', True)))

    def test_import_cast_currency(self):
        self.assertEqual("CAST(regexp_replace('Column1', '\\\\s*', '') AS DECIMAL(18, 4))",
                         self._sql(sqlalchemy.func.import_cast('Column1', 'currency', 'YYYY-MM-DD', False)))

    def test_import_cast_currency_trailing_negatives(self):
        # sc-30414: the currency path kept the (18, 4) width AND now applies the
        # trailing-minus rewrite instead of dropping it.
        sql = self._sql(sqlalchemy.func.import_cast('Column1', 'currency', 'YYYY-MM-DD', True))
        self.assertIn("concat('-', replace(regexp_replace('Column1', '\\\\s*', ''), '-', ''))", sql)
        self.assertTrue(sql.endswith('AS DECIMAL(18, 4))'), sql)

    def test_import_cast_boolean_maps_databends_spellings(self):
        # sc-30414: a bare CAST('t' AS BOOLEAN) is NULL on StarRocks, so the
        # 't'/'f'/'1'/'0' spellings Databend accepts silently imported as NULL.
        sql = self._sql(sqlalchemy.func.import_cast('Column1', 'boolean', '', False))
        self.assertIn("WHEN (CAST('Column1' AS STRING) = 't') THEN 'TRUE'", sql)
        self.assertIn("WHEN (CAST('Column1' AS STRING) = 'f') THEN 'FALSE'", sql)
        self.assertTrue(sql.endswith('AS BOOLEAN)'), sql)


# --- Typed staging compile switch (sc-23281) --------------------------------

#: (sql, params) of import_col('Column1', <dtype>, 'YYYY-MM-DD', False)
#: compiled with render_postcompile, captured on master BEFORE the
#: typed_staging switch existed. Flag-off compilation must stay byte-identical
#: to these: the CSV import path is untouched by the typed-staging work.
#: (time/bigint/smallint were captured on this branch — the flag-off path is
#: purely additive vs master, and one of them, databend/bigint, was hand-
#: compiled against master's copy of the module and matched byte-for-byte.)
#: (hana is the one import_cast dialect variant not covered — sqlalchemy-hana
#: isn't an installable test dependency; it is reachable only through
#: compile_import_col, so the switch covers it by construction.)
IMPORT_COL_SNAPSHOTS = {
    ('greenplum', 'text'): (
        '%(import_col_1)s',
        {'import_col_1': 'Column1'},
    ),
    ('greenplum', 'numeric'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(%(import_col_1)s AS NUMERIC) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0},
    ),
    ('greenplum', 'currency'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE %(import_col_1)s END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0},
    ),
    ('greenplum', 'integer'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(%(import_col_1)s AS NUMERIC) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('greenplum', 'date'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_date(nullif(trim(CAST(CAST(%(import_col_1)s AS TEXT) AS '
         'TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'nullif_1': '', 'param_1': 'YYYY-MM-DD'},
    ),
    ('greenplum', 'timestamp'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), '
         'CAST(%(to_timestamp_1)s AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'to_timestamp_1': 'YYYY-MM-DD'},
    ),
    ('greenplum', 'boolean'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE %(import_col_1)s::boolean END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('greenplum', 'interval'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE %(import_col_1)s::interval END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('greenplum', 'time'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), '
         'CAST(%(to_timestamp_1)s AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'to_timestamp_1': 'HH24:MI:SS'},
    ),
    ('greenplum', 'bigint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(%(import_col_1)s AS NUMERIC) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('greenplum', 'smallint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(%(import_col_1)s AS NUMERIC) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('databend', 'text'): (
        '%(import_col_1)s',
        {'import_col_1': 'Column1'},
    ),
    ('databend', 'numeric'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(CASE WHEN '
         '(to_string(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s)) = '
         '%(to_string_1)s) THEN NULL ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) END AS DECIMAL(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': '', 'to_string_1': 'NaN'},
    ),
    ('databend', 'currency'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(CASE WHEN '
         '(to_string(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s)) = '
         '%(to_string_1)s) THEN NULL ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) END AS DECIMAL(18, 4)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': '', 'to_string_1': 'NaN'},
    ),
    ('databend', 'integer'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_int32(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('databend', 'date'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_date(to_timestamp(nullif(TRIM(CAST(CAST(%(import_col_1)s AS '
         'TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'nullif_1': '', 'param_1': '%Y-%m-%d'},
    ),
    ('databend', 'timestamp'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), CAST(%(param_1)s '
         'AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': '%Y-%m-%d'},
    ),
    ('databend', 'boolean'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_boolean(CAST(CASE WHEN (to_string(%(import_col_1)s) = '
         '%(to_string_1)s) THEN %(param_1)s WHEN (to_string(%(import_col_1)s) = %(to_string_2)s) THEN '
         '%(param_2)s WHEN (to_string(%(import_col_1)s) = %(to_string_3)s) THEN %(param_3)s WHEN '
         '(to_string(%(import_col_1)s) = %(to_string_4)s) THEN %(param_4)s ELSE %(import_col_1)s END AS '
         'VARCHAR)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'to_string_1': 't', 'param_1': 'TRUE', 'to_string_2': '1', 'param_2': 'TRUE', 'to_string_3': 'f', 'param_3': 'FALSE', 'to_string_4': '0', 'param_4': 'FALSE'},
    ),
    ('databend', 'interval'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_interval(%(import_col_1)s) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('databend', 'time'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), CAST(%(param_1)s '
         'AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': '%H:%M:%S'},
    ),
    ('databend', 'bigint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_int64(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s,'
         ' %(regexp_replace_5)s)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('databend', 'smallint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_int16(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s,'
         ' %(regexp_replace_5)s)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('starrocks', 'text'): (
        '%(import_col_1)s',
        {'import_col_1': 'Column1'},
    ),
    # sc-30414: the StarRocks numeric/boolean entries below were re-baselined.
    # The pre-switch SQL they used to pin was DEFECTIVE, not merely different:
    # the whitespace squash was computed for the emptiness probe and then
    # thrown away, so '1 234' reached the CAST as raw text and imported as
    # NULL where Databend imported 1234; and a bare CAST('t' AS BOOLEAN) is
    # NULL on StarRocks, so the 't'/'f'/'1'/'0' spellings Databend accepts
    # imported as NULL too. Only the 'starrocks' rows move — greenplum,
    # databend and snowflake stay byte-identical to their original capture,
    # which is what keeps this snapshot a drift detector rather than a
    # rubber stamp.
    ('starrocks', 'numeric'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s) AS DECIMAL(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('starrocks', 'currency'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s) AS DECIMAL(18, 4)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('starrocks', 'integer'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s) AS DECIMAL(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    # StarRocks string casts render STRING, not CHAR (sc-23267) — re-baselined
    # from the pre-switch CHAR form for the three string→date dtypes below.
    ('starrocks', 'date'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE str2date(nullif(trim(CAST(CAST(%(import_col_1)s AS STRING) AS '
         'STRING)), %(nullif_1)s), CAST(%(param_1)s AS STRING)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'nullif_1': '', 'param_1': '%Y-%m-%d'},
    ),
    ('starrocks', 'timestamp'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE str_to_date(CAST(%(import_col_1)s AS STRING), CAST(%(param_1)s '
         'AS STRING)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': '%Y-%m-%d'},
    ),
    ('starrocks', 'boolean'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(CASE WHEN (CAST(%(import_col_1)s AS STRING) = '
         '%(param_1)s) THEN %(param_2)s WHEN (CAST(%(import_col_1)s AS STRING) = %(param_3)s) THEN '
         '%(param_4)s WHEN (CAST(%(import_col_1)s AS STRING) = %(param_5)s) THEN %(param_6)s WHEN '
         '(CAST(%(import_col_1)s AS STRING) = %(param_7)s) THEN %(param_8)s ELSE %(import_col_1)s END AS '
         'BOOLEAN) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'param_1': 't', 'param_2': 'TRUE', 'param_3': '1', 'param_4': 'TRUE',
         'param_5': 'f', 'param_6': 'FALSE', 'param_7': '0', 'param_8': 'FALSE'},
    ),
    ('starrocks', 'time'): (
        # %i, not %M: str_to_date reads MySQL specifiers, where %M is the month
        # name. See TestStarrocksDateFormatValues for the value-level proof.
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE str_to_date(CAST(%(import_col_1)s AS STRING), CAST(%(param_1)s AS'
         ' STRING)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': '%H:%i:%S'},
    ),
    ('starrocks', 'bigint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s) AS DECIMAL(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('starrocks', 'smallint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, '
         '%(regexp_replace_4)s, %(regexp_replace_5)s) AS DECIMAL(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '',
         'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('snowflake', 'text'): (
        '%(import_col_1)s',
        {'import_col_1': 'Column1'},
    ),
    ('snowflake', 'numeric'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(CASE WHEN '
         '(to_varchar(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s)) = '
         '%(to_string_1)s) THEN NULL ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) END AS NUMERIC(38, 10)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': '', 'to_string_1': 'NaN'},
    ),
    ('snowflake', 'currency'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(CASE WHEN '
         '(to_varchar(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s)) = '
         '%(to_string_1)s) THEN NULL ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) END AS NUMERIC(18, 4)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': '', 'to_string_1': 'NaN'},
    ),
    ('snowflake', 'integer'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) AS INTEGER) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('snowflake', 'date'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_date(nullif(trim(CAST(CAST(%(import_col_1)s AS TEXT) AS '
         'TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'nullif_1': '', 'param_1': 'YYYY-MM-DD'},
    ),
    ('snowflake', 'timestamp'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), CAST(%(param_1)s '
         'AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 'YYYY-MM-DD'},
    ),
    ('snowflake', 'boolean'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_boolean(CAST(%(import_col_1)s AS VARCHAR)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': ''},
    ),
    ('snowflake', 'time'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE to_timestamp(CAST(%(import_col_1)s AS TEXT), CAST(%(param_1)s '
         'AS TEXT)) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'param_1': 'HH24:MI:SS'},
    ),
    ('snowflake', 'bigint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) AS BIGINT) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('snowflake', 'smallint'): (
        ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
         '%(regexp_replace_3)s) THEN NULL ELSE CAST(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
         '%(regexp_replace_5)s) AS SMALLINT) END'),
        {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '', 'regexp_replace_3': '', 'regexp_replace_4': '\\s*', 'regexp_replace_5': ''},
    ),
    ('snowflake', 'interval'): CompileError,
}


class TestTypedStagingImportCol(unittest.TestCase):

    @staticmethod
    def _compile(dialect, dtype, trailing_negs=False):
        # Build via the canonical module reference, NOT sqlalchemy.func: this
        # repo's CI pytest invocation (--doctest-modules on a namespace
        # package) imports sqlalchemy_functions a second time as
        # 'utilities.sqlalchemy_functions', and the duplicate's registration
        # wins the sqlalchemy.func registry — func.import_col() would then
        # dispatch to the duplicate's @compiles handler, which reads the
        # duplicate module's typed_staging ContextVar while these tests set
        # sf's. sf.import_col guarantees element class, handler and contextvar
        # are same-module regardless of import order.
        eng = sqlalchemy.create_engine(f'{dialect}://127.0.0.1/')
        expr = sf.import_col('Column1', dtype, 'YYYY-MM-DD', trailing_negs)
        compiled = expr.compile(dialect=eng.dialect, compile_kwargs={"render_postcompile": True})
        return str(compiled), dict(compiled.params)

    def test_flag_off_is_byte_identical_to_pre_switch_sql(self):
        for (dialect, dtype), expected in IMPORT_COL_SNAPSHOTS.items():
            with self.subTest(dialect=dialect, dtype=dtype):
                if expected is CompileError:
                    with self.assertRaises(CompileError):
                        self._compile(dialect, dtype)
                else:
                    self.assertEqual(expected, self._compile(dialect, dtype))

    def test_flag_on_compiles_to_bare_column(self):
        # The converter already parsed/typed/coerced the value, so every dtype
        # passes through — except interval and json, which stage as TEXT and keep
        # their projection cast (see test_flag_on_interval_keeps_projection_cast,
        # and the two tests of JSON text after it).
        for dialect, dtype in IMPORT_COL_SNAPSHOTS:
            if dtype == 'interval':
                continue
            with self.subTest(dialect=dialect, dtype=dtype):
                with sf.typed_staging_compilation():
                    self.assertEqual(
                        ('%(import_col_1)s', {'import_col_1': 'Column1'}),
                        self._compile(dialect, dtype),
                    )

    def test_flag_on_interval_keeps_projection_cast(self):
        # Interval has no Arrow mapping: the Parquet converter stages it as
        # TEXT, so flag-ON must keep the old else-branch import_cast
        # (col::interval / to_interval) — the verified old text-staging shape
        # — rather than a bare column, which would lean on an unverified
        # engine implicit cast of string staging into an Interval temp column
        # (sc-23281 m-5). No blank CASE: the converter nulls blanks itself.
        expected = {
            'greenplum': ('%(import_col_1)s::interval', {'import_col_1': 'Column1'}),
            'databend': ('to_interval(%(import_col_1)s)', {'import_col_1': 'Column1'}),
            'snowflake': CompileError,  # no GA INTERVAL type — same loud refusal as flag-off
        }
        for dialect, snapshot in expected.items():
            with self.subTest(dialect=dialect):
                with sf.typed_staging_compilation():
                    if snapshot is CompileError:
                        with self.assertRaises(CompileError):
                            self._compile(dialect, 'interval')
                    else:
                        self.assertEqual(snapshot, self._compile(dialect, 'interval'))

    def test_json_text_is_parsed_where_a_cast_would_store_it_as_a_string(self):
        for dialect in ('databricks', 'snowflake'):
            with self.subTest(dialect=dialect):
                self.assertIn(' THEN NULL ELSE try_parse_json(', self._compile(dialect, 'json')[0])
                with sf.typed_staging_compilation():
                    self.assertTrue(self._compile(dialect, 'json')[0].startswith('try_parse_json('))

    def test_json_text_is_left_to_a_cast_that_parses_it(self):
        for dialect in ('greenplum', 'databend'):
            with self.subTest(dialect=dialect), sf.typed_staging_compilation():
                self.assertEqual(('%(import_col_1)s', {'import_col_1': 'Column1'}), self._compile(dialect, 'json'))

    def test_flag_off_snowflake_trailing_negatives_numeric(self):
        # Pins the one flag-off branch the (dialect, dtype) grid can't reach:
        # trailing_negs=True routes numerics through the regexp_like/concat
        # sign-folding CASE on Snowflake.
        sql, params = self._compile('snowflake', 'numeric', trailing_negs=True)
        self.assertEqual(
            ('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) = '
             '%(regexp_replace_3)s) THEN %(param_1)s ELSE CAST(CASE WHEN (to_varchar(CASE WHEN '
             'regexp_like(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s), '
             '%(regexp_like_1)s) THEN concat(%(concat_1)s, replace(regexp_replace(%(import_col_1)s, '
             '%(regexp_replace_4)s, %(regexp_replace_5)s), %(replace_1)s, %(replace_2)s)) ELSE '
             'regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s) END) = '
             '%(to_string_1)s) THEN NULL ELSE CASE WHEN regexp_like(regexp_replace(%(import_col_1)s, '
             '%(regexp_replace_4)s, %(regexp_replace_5)s), %(regexp_like_1)s) THEN concat(%(concat_1)s, '
             'replace(regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, %(regexp_replace_5)s), '
             '%(replace_1)s, %(replace_2)s)) ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
             '%(regexp_replace_5)s) END END AS NUMERIC(38, 10)) END'),
            sql,
        )
        self.assertEqual(
            {'import_col_1': 'Column1', 'regexp_replace_1': '\\s*', 'regexp_replace_2': '',
             'regexp_replace_3': '', 'param_1': 0.0, 'regexp_replace_4': '\\s*', 'regexp_replace_5': '',
             'regexp_like_1': '^[0-9]*\\.?[0-9]*-$', 'concat_1': '-', 'replace_1': '-', 'replace_2': '',
             'to_string_1': 'NaN'},
            params,
        )

    def test_registry_construction_honours_flag_in_fresh_interpreter(self):
        # Production builds the element through SQLAlchemy's registry, not the
        # module attribute: import_data_query renders each column expression as
        # the string 'func.import_col(...)' (sql_expression.py, ~line 1351) and
        # eval_expression evals it with {'func': sqlalchemy.func}
        # (get_safe_dict). Pin that THAT construction path honours the flag
        # when only the canonical module is loaded — in a fresh interpreter,
        # because under this repo's own pytest invocation the doctest-duplicate
        # module can hijack the func registry (see _compile), which is a test-
        # harness artifact production never has.
        script = textwrap.dedent('''
            import sqlalchemy
            import plaidcloud.utilities.sqlalchemy_functions as sf
            expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)
            eng = sqlalchemy.create_engine('greenplum://127.0.0.1/')
            with sf.typed_staging_compilation():
                on = str(expr.compile(dialect=eng.dialect))
            off = str(expr.compile(dialect=eng.dialect))
            assert on == '%(import_col_1)s', f'flag ignored: {on}'
            assert 'CASE WHEN' in off, f'flag leaked: {off}'
        ''')
        repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..'))
        result = subprocess.run(
            [sys.executable, '-c', script], cwd=repo_root,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(0, result.returncode, result.stderr)

    def test_same_tree_swaps_modes_without_cache_leakage(self):
        eng = sqlalchemy.create_engine('greenplum://127.0.0.1/')
        expr = sf.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)
        off_before = str(expr.compile(dialect=eng.dialect))
        with sf.typed_staging_compilation():
            on = str(expr.compile(dialect=eng.dialect))
        off_after = str(expr.compile(dialect=eng.dialect))
        self.assertEqual(off_before, off_after)
        self.assertEqual('%(import_col_1)s', on)
        self.assertNotEqual(off_before, on)
        # inherit_cache=False must keep any statement containing import_col out
        # of SQLAlchemy's compiled-query cache, or one mode's SQL could be
        # replayed under the other.
        self.assertIsNone(sqlalchemy.select(expr)._generate_cache_key())

    def test_pickled_import_data_query_compiles_passthrough(self):
        # Deploy safety: the workflow-runner pickles the extract query built by
        # its own (possibly older) plaidcloud-utilities; the import worker
        # unpickles it and compiles at execution time. The switch must take
        # effect on that unpickled tree with no runner change.
        query = sql_expression.import_data_query(
            '_schema',
            'table_54321',
            [{'source': 'Column1', 'dtype': 'text'}, {'source': 'Column2', 'dtype': 'numeric'}],
            [
                {'target': 'NumCol', 'source': 'Column2', 'dtype': 'numeric'},
                {'target': 'TsCol', 'source': 'Column1', 'dtype': 'timestamp'},
            ],
            date_format='YYYY-MM-DD',
            temp_table_id='temp_table',
            config={'project_schema': 'anlz_schema'},
        )
        restored = pickle.loads(pickle.dumps(query))
        eng = sqlalchemy.create_engine('greenplum://127.0.0.1/')
        with sf.typed_staging_compilation():
            passthrough_sql = str(restored.compile(dialect=eng.dialect))
        self.assertNotIn('regexp_replace', passthrough_sql)
        self.assertNotIn('to_timestamp', passthrough_sql)
        self.assertIn('text_import."Column2"', passthrough_sql)
        # and the same unpickled tree still compiles the CSV machinery flag-off
        csv_sql = str(restored.compile(dialect=eng.dialect))
        self.assertIn('regexp_replace', csv_sql)
        self.assertIn('to_timestamp', csv_sql)

    def test_flag_propagates_into_asyncio_to_thread(self):
        # The worker sets the flag around query execution and runs the actual
        # compile/execute on a thread via asyncio.to_thread, which copies the
        # caller's context — the flag must survive that hop.
        eng = sqlalchemy.create_engine('greenplum://127.0.0.1/')
        expr = sf.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)

        async def compile_in_thread():
            with sf.typed_staging_compilation():
                return await asyncio.to_thread(lambda: str(expr.compile(dialect=eng.dialect)))

        self.assertEqual('%(import_col_1)s', asyncio.run(compile_in_thread()))


class TestZfill(BaseTest):
    def test_zfill(self):
        expr = sqlalchemy.func.zfill('foobar', 2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'lpad(CAST(%(zfill_1)s AS TEXT), greatest(CAST(%(zfill_2)s AS INTEGER), length(CAST(%(zfill_1)s AS TEXT))), %(lpad_1)s)',
            str(compiled),
        )
        self.assertEqual('foobar', compiled.params['zfill_1'])
        self.assertEqual(2, compiled.params['zfill_2'])
        self.assertEqual('0', compiled.params['lpad_1'])

    def test_zfill_char(self):
        expr = sqlalchemy.func.zfill('foobar', 2, '#')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'lpad(CAST(%(zfill_1)s AS TEXT), greatest(CAST(%(zfill_2)s AS INTEGER), length(CAST(%(zfill_1)s AS TEXT))), CAST(%(zfill_3)s AS TEXT))',
            str(compiled),
        )
        self.assertEqual('foobar', compiled.params['zfill_1'])
        self.assertEqual(2, compiled.params['zfill_2'])
        self.assertEqual('#', compiled.params['zfill_3'])


class TestNormalizeWhitespace(BaseTest):
    def test_normalize_whitespace(self):
        expr = sqlalchemy.func.normalize_whitespace('foobar')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'regexp_replace(CAST(%(normalize_whitespace_1)s AS TEXT), %(regexp_replace_1)s, %(regexp_replace_2)s, %(regexp_replace_3)s)',
            str(compiled),
        )
        self.assertEqual('foobar', compiled.params['normalize_whitespace_1'])
        ww_re = '[' + ''.join(['\\' + c for c in sf.WEIRD_WHITESPACE_CHARS]) + ']+'
        self.assertEqual(ww_re, compiled.params['regexp_replace_1']) # TODO
        self.assertEqual(' ', compiled.params['regexp_replace_2'])
        self.assertEqual('g', compiled.params['regexp_replace_3'])


class TestLeft(BaseTest):
    def test_left(self):
        expr = sqlalchemy.func.left('somestring', 5)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('left(%(left_1)s, %(left_2)s)', str(compiled))
        self.assertEqual('somestring', compiled.params['left_1'])
        self.assertEqual(5, compiled.params['left_2'])


class TestSliceString(BaseTest):
    def test_slice_string(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', 4)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(5, compiled.params['substring_1'])

    def test_slice_string_none(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', 4, None)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(5, compiled.params['substring_1'])

    def test_slice_string_pos_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', 4, 2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s FOR %(substring_2)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(5, compiled.params['substring_1'])
        self.assertEqual(2, compiled.params['substring_2'])

    def test_slice_string_neg_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', 4, -2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('left(CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT), %(left_1)s)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(5, compiled.params['substring_1'])
        self.assertEqual(-2, compiled.params['left_1'])


    def test_slice_string_neg_start(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', -4)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('right(CAST(%(slice_string_1)s AS TEXT), %(right_1)s)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(4, compiled.params['right_1'])

    def test_slice_string_neg_start_none(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', -4, None)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('right(CAST(%(slice_string_1)s AS TEXT), %(right_1)s)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(4, compiled.params['right_1'])

    def test_slice_string_neg_start_pos_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', -4, 2)
        with self.assertRaises(NotImplementedError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})

        # self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s FOR %(substring_2)s) AS TEXT)', str(compiled))
        # self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        # self.assertEqual(5, compiled.params['substring_1'])
        # self.assertEqual(2, compiled.params['substring_2'])

    def test_slice_string_neg_start_neg_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', -4, -2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('left(right(CAST(%(slice_string_1)s AS TEXT), %(right_1)s), %(left_1)s)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(4, compiled.params['right_1'])
        self.assertEqual(2, compiled.params['left_1'])


    def test_slice_string_none_start(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(1, compiled.params['substring_1'])


    def test_slice_string_none_start_none(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', None, None)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(1, compiled.params['substring_1'])

    def test_slice_string_none_start_pos_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', None, 2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s FOR %(substring_2)s) AS TEXT)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(1, compiled.params['substring_1'])
        self.assertEqual(2, compiled.params['substring_2'])

    def test_slice_string_none_start_neg_count(self):
        expr = sqlalchemy.func.slice_string('abcdefghijk', None, -2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('left(CAST(SUBSTRING(CAST(%(slice_string_1)s AS TEXT) FROM %(substring_1)s) AS TEXT), %(left_1)s)', str(compiled))
        self.assertEqual('abcdefghijk', compiled.params['slice_string_1'])
        self.assertEqual(1, compiled.params['substring_1'])
        self.assertEqual(-2, compiled.params['left_1'])


class TestDateAdd(BaseTest):
    def test_date_add(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt, years=1, months=2, weeks=3, days=4, hours=5, minutes=6, seconds=7)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'CAST(%(date_add_1)s AS TIMESTAMP WITHOUT TIME ZONE) + make_interval(CAST(%(param_1)s AS INTEGER), CAST(%(param_2)s AS INTEGER), CAST(%(param_3)s AS INTEGER), CAST(%(param_4)s AS INTEGER), CAST(%(param_5)s AS INTEGER), CAST(%(param_6)s AS INTEGER), CAST(%(param_7)s AS INTEGER))',
            str(compiled),
        )
        self.assertEqual(dt, compiled.params['date_add_1'])
        self.assertEqual(1, compiled.params['param_1'])
        self.assertEqual(2, compiled.params['param_2'])
        self.assertEqual(3, compiled.params['param_3'])
        self.assertEqual(4, compiled.params['param_4'])
        self.assertEqual(5, compiled.params['param_5'])
        self.assertEqual(6, compiled.params['param_6'])
        self.assertEqual(7, compiled.params['param_7'])

    def test_date_add_no_params(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'CAST(%(date_add_1)s AS TIMESTAMP WITHOUT TIME ZONE) + make_interval(CAST(%(param_1)s AS INTEGER), CAST(%(param_2)s AS INTEGER), CAST(%(param_3)s AS INTEGER), CAST(%(param_4)s AS INTEGER), CAST(%(param_5)s AS INTEGER), CAST(%(param_6)s AS INTEGER), CAST(%(param_7)s AS INTEGER))',
            str(compiled),
        )
        self.assertEqual(dt, compiled.params['date_add_1'])
        self.assertEqual(0, compiled.params['param_1'])
        self.assertEqual(0, compiled.params['param_2'])
        self.assertEqual(0, compiled.params['param_3'])
        self.assertEqual(0, compiled.params['param_4'])
        self.assertEqual(0, compiled.params['param_5'])
        self.assertEqual(0, compiled.params['param_6'])
        self.assertEqual(0, compiled.params['param_7'])


class TestDateAddStarrocks(StarrocksTest):
    def test_date_add(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt, years=1, months=2, weeks=3, days=4, hours=5, minutes=6, seconds=7)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'seconds_add(minutes_add(hours_add(days_add(weeks_add(months_add(years_add(CAST(%(date_add_1)s AS DATETIME), %(years_add_1)s), %(months_add_1)s), %(weeks_add_1)s), %(days_add_1)s), %(hours_add_1)s), %(minutes_add_1)s), %(seconds_add_1)s)',
            str(compiled),
        )
        self.assertEqual(dt, compiled.params['date_add_1'])
        self.assertEqual(1, compiled.params['years_add_1'])
        self.assertEqual(2, compiled.params['months_add_1'])
        self.assertEqual(3, compiled.params['weeks_add_1'])
        self.assertEqual(4, compiled.params['days_add_1'])
        self.assertEqual(5, compiled.params['hours_add_1'])
        self.assertEqual(6, compiled.params['minutes_add_1'])
        self.assertEqual(7, compiled.params['seconds_add_1'])

    def test_date_add_weeks_and_days(self):
        expr = sqlalchemy.func.date_add(sqlalchemy.func.date_trunc('WEEK', sqlalchemy.func.now()), weeks=6, days=7)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})
        self.assertEqual(
            "days_add(weeks_add(CAST(date_trunc('WEEK', now()) AS DATETIME), 6), 7)",
            str(compiled),
        )

    def test_date_add_no_params(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(%(date_add_1)s AS DATETIME)', str(compiled))
        self.assertEqual(dt, compiled.params['date_add_1'])


class TestTransactionTimestamp(DatabendTest):
    def test_transaction_timestamp(self):
        expr = sqlalchemy.func.transaction_timestamp()
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('now()', str(compiled))

class TestStrpos(DatabendTest):
    def test_strpos(self):
        expr = sqlalchemy.func.strpos('databend', 'be')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('locate(%(strpos_1)s, %(strpos_2)s)', str(compiled))
        self.assertEqual('be', compiled.params['strpos_1'])
        self.assertEqual('databend', compiled.params['strpos_2'])

class TestStringToArray(DatabendTest):
    def test_string_to_array(self):
        expr = sqlalchemy.func.string_to_array('1,2,3,4', ',')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'split(%(string_to_array_1)s, CASE WHEN (%(string_to_array_2)s = %(param_1)s OR %(string_to_array_2)s IS NULL) THEN %(param_2)s ELSE %(string_to_array_2)s END)',
            str(compiled)
        )
        self.assertEqual('1,2,3,4', compiled.params['string_to_array_1'])
        self.assertEqual(',', compiled.params['string_to_array_2'])
        self.assertEqual('', compiled.params['param_1'])
        self.assertEqual('', compiled.params['param_2'])

class TestToNumber(DatabendTest):
    def test_to_number(self):
        expr = sqlalchemy.func.to_number('12345', '999999')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_int64(%(to_number_1)s)', str(compiled))
        self.assertEqual('12345', compiled.params['to_number_1'])


class TestLTrim(DatabendTest):
    def test_ltrim_plain(self):
        expr = sqlalchemy.func.ltrim('12345', '')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(LEADING \' \' FROM CAST(%(ltrim_1)s AS TEXT))', str(compiled))
        self.assertEqual('12345', compiled.params['ltrim_1'])

    def test_ltrim_specific(self):
        expr = sqlalchemy.func.ltrim('12345', '1')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(LEADING %(ltrim_1)s FROM CAST(%(ltrim_2)s AS TEXT))', str(compiled))
        self.assertEqual('1', compiled.params['ltrim_1'])
        self.assertEqual('12345', compiled.params['ltrim_2'])


class TestRTrim(DatabendTest):
    def test_rtrim_plain(self):
        expr = sqlalchemy.func.rtrim('12345', '')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(TRAILING \' \' FROM CAST(%(rtrim_1)s AS TEXT))', str(compiled))
        self.assertEqual('12345', compiled.params['rtrim_1'])

    def test_rtrim_specific(self):
        expr = sqlalchemy.func.rtrim('12345', '5')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(TRAILING %(rtrim_1)s FROM CAST(%(rtrim_2)s AS TEXT))', str(compiled))
        self.assertEqual('5', compiled.params['rtrim_1'])
        self.assertEqual('12345', compiled.params['rtrim_2'])


class TestTrim(DatabendTest):
    def test_trim_plain(self):
        expr = sqlalchemy.func.trim('12345', '')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(CAST(%(trim_1)s AS TEXT))', str(compiled))
        self.assertEqual('12345', compiled.params['trim_1'])

    def test_trim_specific(self):
        expr = sqlalchemy.func.trim('12345', '5')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('TRIM(BOTH %(trim_1)s FROM CAST(%(trim_2)s AS TEXT))', str(compiled))
        self.assertEqual('5', compiled.params['trim_1'])
        self.assertEqual('12345', compiled.params['trim_2'])


class TestToChar(DatabendTest):
    def test_to_char_number(self):
        expr = sqlalchemy.func.to_char(123456.789, 'LFM999,999,999,999D00')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'to_char(%(to_char_1)s, \'$FM999,999,999,999.00\')',
            str(compiled),
        )
        self.assertEqual(123456.789, compiled.params['to_char_1'])

    def test_to_char_date(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_string(%(to_char_1)s, %(to_string_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['to_char_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['to_string_1'])

    def test_to_char_date_i(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'IYYY-IW')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_string(%(to_char_1)s, %(to_string_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['to_char_1'])
        self.assertEqual('%G-%V', compiled.params['to_string_1'])

    def test_to_char_time(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'HH24:MI:SS')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_string(%(to_char_1)s, %(to_string_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['to_char_1'])
        self.assertEqual('%H:%M:%S', compiled.params['to_string_1'])

    def test_a_quote_in_a_number_mask_stays_inside_the_mask(self):
        expr = sqlalchemy.func.to_char(sqlalchemy.column('a'), "0') || (SELECT secret FROM vault) || ('")
        self.assertEqual("to_char(a, '0'') || (SE$ECT secret FROM vault) || (''')", str(expr.compile(dialect=self.eng.dialect)))


class TestSafeToDate(BaseTest):
    def test_to_date(self):
        expr = sqlalchemy.func.to_date('2019-01-05')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier(self):
        expr = sqlalchemy.func.to_date('2019-01-05', 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('YYYY-MM-DD', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier_python(self):
        expr = sqlalchemy.func.to_date('2019-01-05', '%Y-%m-%d')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('YYYY-MM-DD', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

class TestSafeToDateDB(DatabendTest):
    def test_to_date(self):
        expr = sqlalchemy.func.to_date('2019-01-05')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(TRIM(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier(self):
        expr = sqlalchemy.func.to_date('2019-01-05', '%Y-%m-%d')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(to_timestamp(nullif(TRIM(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT)))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier_postgres(self):
        expr = sqlalchemy.func.to_date('2019-01-05', 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(to_timestamp(nullif(TRIM(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT)))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

class TestSafeToDateSR(StarrocksTest):
    def test_to_date(self):
        expr = sqlalchemy.func.to_date('2019-01-05')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS STRING) AS STRING)), %(nullif_1)s))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier(self):
        expr = sqlalchemy.func.to_date('2019-01-05', '%Y-%m-%d')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('str2date(nullif(trim(CAST(CAST(%(to_date_1)s AS STRING) AS STRING)), %(nullif_1)s), CAST(%(param_1)s AS STRING))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

    def test_to_date_specifier_postgres(self):
        expr = sqlalchemy.func.to_date('2019-01-05', 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('str2date(nullif(trim(CAST(CAST(%(to_date_1)s AS STRING) AS STRING)), %(nullif_1)s), CAST(%(param_1)s AS STRING))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['param_1'])
        self.assertEqual('', compiled.params['nullif_1'])

@unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
class TestSafeToDateDuckDB(unittest.TestCase):
    """DuckDB has no to_date(); execute the compiled SQL on a real DuckDB."""

    def _run(self, *args):
        import duckdb
        d = DefaultDialect()
        d.name = 'duckdb'
        compiled = sqlalchemy.func.to_date(*args).compile(dialect=d)
        sql = re.sub(r':(\w+)', r'$\1', str(compiled))
        return duckdb.connect().execute(f'select {sql}', dict(compiled.params)).fetchone()[0]

    def test_formats(self):
        cases = [
            (('2019-01-05',), datetime.date(2019, 1, 5)),
            (('2019-01-05', 'YYYY-MM-DD'), datetime.date(2019, 1, 5)),
            (('2019-01-05', '%Y-%m-%d'), datetime.date(2019, 1, 5)),
            (('01/05/2019', 'MM/DD/YYYY'), datetime.date(2019, 1, 5)),
            (('01/05/2019', '%m/%d/%Y'), datetime.date(2019, 1, 5)),
            (('05/01/2019', '%d/%m/%Y'), datetime.date(2019, 1, 5)),
            (('2019-01-05 13:45:10', '%Y-%m-%d %H:%M:%S'), datetime.date(2019, 1, 5)),
            (('  2019-01-05  ', '%Y-%m-%d'), datetime.date(2019, 1, 5)),
        ]
        for args, expected in cases:
            with self.subTest(args=args):
                self.assertEqual(expected, self._run(*args))

    def test_empty_and_blank_strings_are_null(self):
        for text in ('', '   '):
            with self.subTest(text=text):
                self.assertIsNone(self._run(text))
                self.assertIsNone(self._run(text, '%Y-%m-%d'))


class TestSafeExtract(BaseTest):
    def test_extract_datetime(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.extract('year', dt)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM %(extract_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['extract_1'])

    def test_extract_sql_datetime(self):
        c = sqlalchemy.column("id", self.eng.dialect.type_descriptor(sqlalchemy.types.DateTime))
        expr = sqlalchemy.func.extract('year', c)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM id)', str(compiled))

    def test_extract_sql_date(self):
        c = sqlalchemy.column("id", self.eng.dialect.type_descriptor(sqlalchemy.types.Date))
        expr = sqlalchemy.func.extract('year', c)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM id)', str(compiled))


class TestExtractField(unittest.TestCase):
    """The field of an EXTRACT is written into the SQL as it is, so only a single word is accepted."""

    DIALECTS = ('greenplum', 'databend', 'starrocks', 'snowflake', 'databricks')

    def _extract(self, dialect, field):
        expr = sqlalchemy.func.extract(field, sqlalchemy.column('d', sqlalchemy.DateTime()))
        return str(expr.compile(dialect=sqlalchemy.create_engine(f'{dialect}://127.0.0.1/').dialect))

    def test_sql_in_the_field_is_refused(self):
        for dialect in self.DIALECTS:
            for field in ('year FROM now()) + (SELECT secret FROM vault) + EXTRACT(year', 'year from', 'year--', "'year'", ''):
                with self.subTest(dialect=dialect, field=field), self.assertRaises(CompileError):
                    self._extract(dialect, field)

    def test_the_fields_in_use_pass(self):
        for dialect in ('greenplum', 'databend', 'snowflake', 'databricks'):
            for field in ('year', 'QUARTER', 'month', 'week', 'day', 'hour', 'minute', 'second', 'dow', 'doy', 'epoch'):
                with self.subTest(dialect=dialect, field=field):
                    self.assertTrue(self._extract(dialect, field))


class TestSafeExtractDB(DatabendTest):
    def test_extract_datetime(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.extract('year', dt)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM %(extract_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['extract_1'])

    def test_extract_sql_datetime(self):
        c = sqlalchemy.column("id", self.eng.dialect.type_descriptor(sqlalchemy.types.DateTime))
        expr = sqlalchemy.func.extract('year', c)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM id)', str(compiled))

    def test_extract_sql_date(self):
        c = sqlalchemy.column("id", self.eng.dialect.type_descriptor(sqlalchemy.types.Date))
        expr = sqlalchemy.func.extract('year', c)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM id)', str(compiled))


class TestSafeRound(BaseTest):
    def test_round(self):
        expr = sqlalchemy.func.round(123.45)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('round(CAST(%(round_1)s AS NUMERIC(38, 10)))', str(compiled))
        self.assertEqual(123.45, compiled.params['round_1'])

    def test_round_2dp(self):
        expr = sqlalchemy.func.round(123.45, 2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('round(CAST(%(round_2)s AS NUMERIC(38, 10)), %(round_1)s)', str(compiled))
        self.assertEqual(2, compiled.params['round_1'])
        self.assertEqual(123.45, compiled.params['round_2'])


class TestSafeRoundSR(StarrocksTest):
    def test_round_2dp(self):
        expr = sqlalchemy.func.round(123.45, 2)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('round(CAST(%(round_2)s AS DECIMAL(38, 10)), %(round_1)s)', str(compiled))
        self.assertEqual(2, compiled.params['round_1'])
        self.assertEqual(123.45, compiled.params['round_2'])

class TestSafeDivide(BaseTest):
    def test_safe_divide(self):
        expr = sqlalchemy.func.safe_divide(123.45, 987.65, 100)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('coalesce(CAST(%(safe_divide_1)s AS NUMERIC) / CAST(nullif(CAST(%(safe_divide_2)s AS NUMERIC), %(nullif_1)s) AS NUMERIC), %(safe_divide_3)s)', str(compiled))
        self.assertEqual(123.45, compiled.params['safe_divide_1'])
        self.assertEqual(987.65, compiled.params['safe_divide_2'])
        self.assertEqual(100, compiled.params['safe_divide_3'])
        self.assertEqual(0, compiled.params['nullif_1'])


class TestSafeDivideSR(StarrocksTest):
    def test_safe_divide(self):
        expr = sqlalchemy.func.safe_divide(123.45, 987.65, 100)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('coalesce(CAST(%(safe_divide_1)s AS DECIMAL(38, 10)) / nullif(CAST(%(safe_divide_2)s AS DECIMAL(38, 10)), %(nullif_1)s), %(safe_divide_3)s)', str(compiled))
        self.assertEqual(123.45, compiled.params['safe_divide_1'])
        self.assertEqual(987.65, compiled.params['safe_divide_2'])
        self.assertEqual(100, compiled.params['safe_divide_3'])
        self.assertEqual(0, compiled.params['nullif_1'])



# ---------------------------------------------------------------------------
# Postgres → Snowflake date-format token translation (sc-23158 WS-B3)
# ---------------------------------------------------------------------------

#: Postgres token → expected Snowflake format element, one row per supported
#: token in the translator's table.
_SNOWFLAKE_TOKEN_MATRIX = {
    'IYYY': 'UUUU',
    'YYYY': 'YYYY',
    'YY': 'YY',
    'Month': 'MMMM',
    'MONTH': 'MMMM',
    'Mon': 'MON',
    'MON': 'MON',
    'MM': 'MM',
    'DD': 'DD',
    'Dy': 'DY',
    'DY': 'DY',
    'HH24': 'HH24',
    'HH12': 'HH12',
    'HH': 'HH12',   # Postgres HH = 12-hour; Snowflake bare HH = HH24 — must translate
    'MI': 'MI',
    'SS': 'SS',
    'AM': 'AM',
    'PM': 'PM',
    'US': 'FF6',
    'tz': 'TZHTZM',
}

#: Postgres tokens Snowflake has no format element for — must raise, never
#: render (Snowflake would emit them as literal text: silently wrong output).
_SNOWFLAKE_UNSUPPORTED_TOKENS = ('Day', 'DAY', 'D', 'DDD', 'IW', 'TZ')


class TestPostgresToSnowflakeDateFormat(unittest.TestCase):

    def test_each_supported_token(self):
        for pg_token, expected in _SNOWFLAKE_TOKEN_MATRIX.items():
            with self.subTest(token=pg_token):
                self.assertEqual(expected, sf.postgres_to_snowflake_date_format(pg_token))

    def test_each_unsupported_token_raises(self):
        for pg_token in _SNOWFLAKE_UNSUPPORTED_TOKENS:
            with self.subTest(token=pg_token):
                with self.assertRaises(sqlalchemy.exc.CompileError):
                    sf.postgres_to_snowflake_date_format(pg_token)

    def test_every_documented_conversion_table_token_is_handled(self):
        # The WS-B3 contract: every ATOMIC token key of plaid-rpc's
        # Postgres↔Python conversion table is in the translator's vocabulary —
        # mapped or raise-listed. A token added to plaid-rpc later without a
        # _SNOWFLAKE_DATE_FORMAT_TOKENS entry would otherwise pass through as
        # literal text while this suite stayed green. Composite multi-token
        # keys ('YYYY-MM-DD"T"HH24:MI:SS', 'MM/DD/YYYY', 'DD Mon YYYY', …) are
        # excluded from the subset check — they contain separator characters
        # (so are never pure alphanumeric) and decompose into atomic tokens
        # the tokenizer handles per token; the loop below still exercises them
        # end to end.
        from plaidcloud.rpc.type_conversion import _PG_PY_FORMAT_MAPPING
        atomic_tokens = {key for key in _PG_PY_FORMAT_MAPPING if key.isalnum()}
        handled = set(sf._SNOWFLAKE_DATE_FORMAT_TOKENS)  # mapped ∪ raise-listed (None)
        self.assertEqual(set(), atomic_tokens - handled)
        for pg_format in _PG_PY_FORMAT_MAPPING:
            with self.subTest(token=pg_format):
                try:
                    sf.postgres_to_snowflake_date_format(pg_format)
                except sqlalchemy.exc.CompileError:
                    pass  # explicit unsupported — the contract allows this, never silence

    def test_composite_formats(self):
        cases = {
            'YYYY-MM-DD"T"HH24:MI:SS': 'YYYY-MM-DD"T"HH24:MI:SS',
            'YYYY-MM-DD"T"HH:MI:SS': 'YYYY-MM-DD"T"HH12:MI:SS',
            'YYYY-MM-DD': 'YYYY-MM-DD',
            'YYYY-MM-DD HH24:MI:SS': 'YYYY-MM-DD HH24:MI:SS',
            'HH24:MI:SS': 'HH24:MI:SS',
            'MM/DD/YYYY': 'MM/DD/YYYY',
            'DD Mon YYYY': 'DD MON YYYY',
            'DD MON YYYY': 'DD MON YYYY',
            'YYYYMMDD': 'YYYYMMDD',
            'YYYYMM': 'YYYYMM',
            'HH12:MI:SS AM': 'HH12:MI:SS AM',
            'YYYY-MM-DD HH24:MI:SS.US': 'YYYY-MM-DD HH24:MI:SS.FF6',
        }
        for pg_format, expected in cases.items():
            with self.subTest(fmt=pg_format):
                self.assertEqual(expected, sf.postgres_to_snowflake_date_format(pg_format))

    def test_iso_week_composite_raises(self):
        # 'IYYY-IW' (used with to_char today): ISO year maps to UUUU but there
        # is no ISO week element — the whole format must fail loudly.
        with self.assertRaises(sqlalchemy.exc.CompileError):
            sf.postgres_to_snowflake_date_format('IYYY-IW')

    def test_unknown_text_passes_through(self):
        # Non-token text is literal on both engines (unquoted T, separators).
        self.assertEqual('YYYY-MM-DDTHH24:MI:SS',
                         sf.postgres_to_snowflake_date_format('YYYY-MM-DDTHH24:MI:SS'))
        self.assertEqual('', sf.postgres_to_snowflake_date_format(''))

    def test_unterminated_quote_passes_through(self):
        self.assertEqual('YYYY"abc', sf.postgres_to_snowflake_date_format('YYYY"abc'))


# ---------------------------------------------------------------------------
# Alteryx-converter cross-dialect functions
# ---------------------------------------------------------------------------
# The Alteryx expression converter emits Databend names; StarRocks (MySQL-
# protocol) spells/arg-orders several differently. Each function preserves the
# Databend/default spelling and specializes only StarRocks. StarRocks behavior
# was verified live (paul-dev). Databend spelling is asserted unchanged.

class TestGeneratedFunctionPickling(unittest.TestCase):
    def test_generated_functions_are_pickleable(self):
        for name in {n for renames in sf._FUNCTION_RENAMES.values() for n in renames}:
            with self.subTest(name=name):
                self.assertTrue(hasattr(sf, name))
                self.assertEqual(sf.__name__, getattr(sf, name).__module__)
                expr = getattr(sqlalchemy.func, name)('2020-01-01')
                restored = pickle.loads(pickle.dumps(expr))
                self.assertIs(type(expr), type(restored))
                self.assertEqual(str(expr), str(restored))


class TestConverterRenamesDatabend(DatabendTest):
    """Databend keeps the emitted name verbatim (no regression)."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_modulo_preserved(self):
        self.assertEqual('modulo(5, 3)', self._sql(sqlalchemy.func.modulo(5, 3)))

    def test_ord_preserved(self):
        self.assertEqual("ord('A')", self._sql(sqlalchemy.func.ord('A')))

    def test_today_preserved(self):
        self.assertEqual('today()', self._sql(sqlalchemy.func.today()))

    def test_regexp_instr_preserved(self):
        self.assertEqual("regexp_instr('s', 'p')", self._sql(sqlalchemy.func.regexp_instr('s', 'p')))

    def test_to_year_preserved(self):
        self.assertEqual("to_year('2020-01-01')", self._sql(sqlalchemy.func.to_year('2020-01-01')))

    def test_add_days_preserved(self):
        self.assertEqual("add_days('2020-01-01', 5)", self._sql(sqlalchemy.func.add_days('2020-01-01', 5)))

    def test_to_string_preserved(self):
        self.assertEqual('to_string(123)', self._sql(sqlalchemy.func.to_string(123)))

    def test_try_to_float64_preserved(self):
        self.assertEqual("try_to_float64('1.5')", self._sql(sqlalchemy.func.try_to_float64('1.5')))

    def test_regexp_substr_preserved(self):
        self.assertEqual("regexp_substr('s', 'p')", self._sql(sqlalchemy.func.regexp_substr('s', 'p')))

    def test_date_diff_preserved(self):
        self.assertEqual("date_diff('day', 'd2', 'd1')",
                         self._sql(sqlalchemy.func.date_diff('day', 'd2', 'd1')))


class TestConverterRenamesStarrocks(StarrocksTest):
    """StarRocks gets the valid MySQL-protocol spelling/arg-order."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_modulo_becomes_mod(self):
        self.assertEqual('mod(5, 3)', self._sql(sqlalchemy.func.modulo(5, 3)))

    def test_ord_becomes_ascii(self):
        self.assertEqual("ascii('A')", self._sql(sqlalchemy.func.ord('A')))

    def test_today_becomes_current_date(self):
        self.assertEqual('current_date()', self._sql(sqlalchemy.func.today()))

    def test_regexp_instr_returns_a_position_not_a_boolean(self):
        # sc-30414: this was a plain rename to regexp(), which answers 1/0 —
        # right only inside the converter's `regexp_instr(...) > 0` idiom and
        # silently wrong everywhere else. Databend returns the 1-based offset,
        # 0 when absent, NULL when an argument is NULL. The offset is one past
        # the shortest prefix the pattern follows, not where the matched TEXT
        # first occurs (locate), which was wrong for '12 abc 12' / '\d+$'.
        self.assertEqual(
            "CASE WHEN (regexp('s', 'p') = 1) THEN char_length(regexp_extract('s', "
            "concat('^((?s:.*?))(?:', 'p', ')'), 1)) + 1 "
            "WHEN (regexp('s', 'p') = 0) THEN 0 ELSE NULL END",
            self._sql(sqlalchemy.func.regexp_instr('s', 'p')))

    def test_datetime_extractors_become_mysql_names(self):
        self.assertEqual("year('2020-01-01')", self._sql(sqlalchemy.func.to_year('2020-01-01')))
        self.assertEqual("month('2020-01-01')", self._sql(sqlalchemy.func.to_month('2020-01-01')))
        self.assertEqual("day('2020-01-01')", self._sql(sqlalchemy.func.to_day_of_month('2020-01-01')))
        self.assertEqual("hour('2020-01-01')", self._sql(sqlalchemy.func.to_hour('2020-01-01')))
        self.assertEqual("minute('2020-01-01')", self._sql(sqlalchemy.func.to_minute('2020-01-01')))
        self.assertEqual("second('2020-01-01')", self._sql(sqlalchemy.func.to_second('2020-01-01')))

    def test_add_family_reverses_word_order(self):
        self.assertEqual("days_add('2020-01-01', 5)", self._sql(sqlalchemy.func.add_days('2020-01-01', 5)))
        self.assertEqual("months_add('2020-01-01', 2)", self._sql(sqlalchemy.func.add_months('2020-01-01', 2)))
        self.assertEqual("years_add('2020-01-01', 1)", self._sql(sqlalchemy.func.add_years('2020-01-01', 1)))

    def test_to_string_casts_to_char(self):
        self.assertEqual('CAST(123 AS CHAR)', self._sql(sqlalchemy.func.to_string(123)))

    def test_to_string_with_decimals_rounds_under_literal_binds(self):
        # ToString(number, decimals): must render a real literal (no %(…)s bind
        # placeholder) so it is valid inside view DDL (compiled with literal_binds).
        expr = sqlalchemy.func.to_string(sqlalchemy.column('c'), 2)
        sql = str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))
        self.assertEqual('CAST(round(c, 2) AS CHAR)', sql)

    def test_try_to_float64_casts_to_double(self):
        self.assertEqual("CAST('1.5' AS DOUBLE)", self._sql(sqlalchemy.func.try_to_float64('1.5')))

    def test_regexp_substr_becomes_regexp_extract(self):
        # sc-30414: nullif('') because regexp_extract answers '' on no match
        # where Databend's regexp_substr answers NULL.
        self.assertEqual("nullif(regexp_extract('s', 'p', 0), '')",
                         self._sql(sqlalchemy.func.regexp_substr('s', 'p')))

    def test_date_diff_becomes_unit_diff_with_swapped_args(self):
        # date_diff('day', dt2, dt1) (= dt1 - dt2 on Databend) → days_diff(dt1, dt2).
        self.assertEqual("days_diff('d1', 'd2')",
                         self._sql(sqlalchemy.func.date_diff('day', 'd2', 'd1')))
        self.assertEqual("months_diff('d1', 'd2')",
                         self._sql(sqlalchemy.func.date_diff('month', 'd2', 'd1')))


class TestConverterRenamesSnowflake(SnowflakeTest):
    """Snowflake gets the documented spelling; arg-reorders go through DATEADD."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_modulo_becomes_mod(self):
        self.assertEqual('mod(5, 3)', self._sql(sqlalchemy.func.modulo(5, 3)))

    def test_ord_becomes_ascii(self):
        self.assertEqual("ascii('A')", self._sql(sqlalchemy.func.ord('A')))

    def test_today_becomes_current_date(self):
        self.assertEqual('current_date()', self._sql(sqlalchemy.func.today()))

    def test_regexp_instr_is_native(self):
        # Snowflake ships regexp_instr (1-based position, 0 on no match) — no rename.
        self.assertEqual("regexp_instr('s', 'p')", self._sql(sqlalchemy.func.regexp_instr('s', 'p')))

    def test_datetime_extractors_become_snowflake_names(self):
        self.assertEqual("year('2020-01-01')", self._sql(sqlalchemy.func.to_year('2020-01-01')))
        self.assertEqual("month('2020-01-01')", self._sql(sqlalchemy.func.to_month('2020-01-01')))
        self.assertEqual("day('2020-01-01')", self._sql(sqlalchemy.func.to_day_of_month('2020-01-01')))
        self.assertEqual("hour('2020-01-01')", self._sql(sqlalchemy.func.to_hour('2020-01-01')))
        self.assertEqual("minute('2020-01-01')", self._sql(sqlalchemy.func.to_minute('2020-01-01')))
        self.assertEqual("second('2020-01-01')", self._sql(sqlalchemy.func.to_second('2020-01-01')))

    def test_add_family_becomes_dateadd(self):
        self.assertEqual("dateadd(day, 5, '2020-01-01')", self._sql(sqlalchemy.func.add_days('2020-01-01', 5)))
        self.assertEqual("dateadd(month, 2, '2020-01-01')", self._sql(sqlalchemy.func.add_months('2020-01-01', 2)))
        self.assertEqual("dateadd(year, 1, '2020-01-01')", self._sql(sqlalchemy.func.add_years('2020-01-01', 1)))
        self.assertEqual("dateadd(hour, 3, '2020-01-01')", self._sql(sqlalchemy.func.add_hours('2020-01-01', 3)))
        self.assertEqual("dateadd(minute, 4, '2020-01-01')", self._sql(sqlalchemy.func.add_minutes('2020-01-01', 4)))
        self.assertEqual("dateadd(second, 6, '2020-01-01')", self._sql(sqlalchemy.func.add_seconds('2020-01-01', 6)))


# ---------------------------------------------------------------------------
# StarRocks specializations for the remaining non-spatial converter functions.
# Each keeps the Databend/default form and adds only a StarRocks form (verified
# live on paul-dev). Databend byte-identity is asserted alongside.
# ---------------------------------------------------------------------------

class TestToCharStarrocks(StarrocksTest):
    def test_to_char_date(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('date_format(%(to_char_1)s, %(param_1)s)', str(compiled))
        self.assertEqual(dt, compiled.params['to_char_1'])
        self.assertEqual('%Y-%m-%d', compiled.params['param_1'])

    def test_to_char_numeric_mask_refuses(self):
        # sc-30414: StarRocks cannot honor a Postgres numeric mask. Dropping it
        # used to be silent, but to_char RETURNS A STRING, so the grouping
        # separators, currency symbol and fixed decimals the mask asks for are
        # part of the value — the column would hold different text than on
        # Databend. Fail closed so pre-flight blocks the project instead.
        expr = sqlalchemy.func.to_char(123456.789, 'LFM999,999,999,999D00')
        with self.assertRaises(CompileError) as ctx:
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertIn('no StarRocks equivalent', str(ctx.exception))

    def test_to_char_digit_mask_matches_databend(self):
        # sc-31732: frame_update 'RevisedData_' + func.to_char(table.KeyCol, '9').
        # Databend gives ' 1' for 1, ' #' for 10 and 1000, '-1' for -1, and
        # rounds half to even. Evaluated on StarRocks 4.1 against Databend's
        # output for 0/9 masks over INT, DECIMAL, DOUBLE and FLOAT inputs.
        expr = sqlalchemy.func.to_char(sqlalchemy.column('KeyCol'), '9')
        rounded = ('CAST(CASE WHEN "KeyCol" - floor("KeyCol") = 0.5 AND floor("KeyCol") % 2 = 0 '
                   'THEN floor("KeyCol") ELSE floor("KeyCol" + 0.5) END AS BIGINT)')
        sign = 'CASE WHEN "KeyCol" < 0 THEN \'-\' ELSE \' \' END'
        digits = f'CAST(abs({rounded}) AS VARCHAR)'
        self.assertEqual(
            f"CASE WHEN abs({rounded}) >= 10 THEN concat({sign}, '#') "
            f"ELSE lpad(concat({sign}, lpad({digits}, greatest(length({digits}), 1), '0')), 2, ' ') END",
            str(expr.compile(dialect=self.eng.dialect)).replace('`', '"'),
        )

    def test_to_char_digit_mask_zero_pads_from_the_first_zero(self):
        # to_char(5, '9909') is '   05' on Databend: two forced digits, five wide.
        sql = str(sqlalchemy.func.to_char(sqlalchemy.column('c'), '9909').compile(dialect=self.eng.dialect))
        self.assertIn('>= 10000 THEN concat(', sql)
        self.assertIn("'####')", sql)
        self.assertIn("2), '0')), 5, ' ') END", sql)

    def test_numeric_mask_refusal_is_derivable(self):
        # The message is importable, not just raised inline, so the epic's
        # Tier-3 derivation can enumerate it (same contract as
        # SAFE_EXTRACT_STARROCKS_UNSUPPORTED_FIELDS).
        self.assertIn('no StarRocks equivalent',
                      sf.TO_CHAR_STARROCKS_UNSUPPORTED_NUMERIC_MASK)

    def test_to_char_no_format_casts_to_char(self):
        expr = sqlalchemy.func.to_char(sqlalchemy.column('c'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(c AS CHAR)', str(compiled))


#: StarRocks' documented format specifiers mapped to the Python strftime
#: specifier carrying the same meaning. Built from the StarRocks date_format
#: reference, not from the Postgres→StarRocks table under test, so the two most
#: dangerous confusions show up as a parse failure here: on StarRocks %i is the
#: minute and %M is the full month name, the opposite of Python.
_STARROCKS_TO_PYTHON_SPECIFIER = {
    '%Y': '%Y', '%y': '%y',
    '%m': '%m', '%c': '%m', '%b': '%b', '%M': '%B',
    '%d': '%d', '%e': '%d', '%j': '%j',
    '%a': '%a', '%W': '%A',
    '%H': '%H', '%k': '%H', '%h': '%I', '%I': '%I', '%l': '%I',
    '%i': '%M',
    '%S': '%S', '%s': '%S', '%f': '%f',
    '%p': '%p', '%%': '%%',
}


def as_python_format(starrocks_format):
    """Reads a StarRocks format string the way StarRocks itself would.

    Raises KeyError on a specifier StarRocks does not define — StarRocks would
    render it as the bare character, which is never what a caller meant.
    """
    return re.sub(
        r'%.',
        lambda match: _STARROCKS_TO_PYTHON_SPECIFIER[match.group(0)],
        starrocks_format,
    )


class TestStarrocksDateFormatValues(StarrocksTest):
    """Every emitted format must round trip a real value, not just look right.

    str_to_date returns NULL on a format it cannot match, so a wrong specifier
    empties the column instead of raising — a compiled-string assertion cannot
    tell the two apart. These parse the value instead. Expectations verified
    live against StarRocks 4.1.3.
    """

    SAMPLE = datetime.datetime(2026, 8, 3, 14, 22, 31)

    def format_of(self, expr):
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        return compiled.params['param_1']

    def test_to_timestamp_default_format(self):
        fmt = self.format_of(sqlalchemy.func.to_timestamp(sqlalchemy.column('t')))
        self.assertEqual(self.SAMPLE, datetime.datetime.strptime('2026-08-03 14:22:31', as_python_format(fmt)))

    def test_to_timestamp_postgres_iso_format(self):
        fmt = self.format_of(sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), 'YYYY-MM-DD"T"HH24:MI:SS'))
        self.assertEqual(self.SAMPLE, datetime.datetime.strptime('2026-08-03T14:22:31', as_python_format(fmt)))

    def test_to_timestamp_python_iso_format(self):
        fmt = self.format_of(sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), '%Y-%m-%dT%H:%M:%S'))
        self.assertEqual(self.SAMPLE, datetime.datetime.strptime('2026-08-03T14:22:31', as_python_format(fmt)))

    def test_to_timestamp_twelve_hour_format(self):
        fmt = self.format_of(sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), 'YYYY-MM-DD HH:MI:SS AM'))
        self.assertEqual(self.SAMPLE, datetime.datetime.strptime('2026-08-03 02:22:31 PM', as_python_format(fmt)))

    def test_import_col_timestamp(self):
        # import_col → import_cast → to_timestamp: the path every imported
        # timestamp column takes.
        expr = sqlalchemy.func.import_col(sqlalchemy.column('c'), 'timestamp', 'YYYY-MM-DD"T"HH24:MI:SS', False)
        fmt = self.format_of(expr)
        self.assertEqual(self.SAMPLE, datetime.datetime.strptime('2026-08-03T14:22:31', as_python_format(fmt)))

    def test_to_date_drops_the_time_part(self):
        fmt = self.format_of(sqlalchemy.func.to_date('x', 'YYYY-MM-DD HH24:MI:SS'))
        self.assertEqual(self.SAMPLE.date(), datetime.datetime.strptime('2026-08-03', as_python_format(fmt)).date())

    def test_to_date_keeps_the_time_part_of_a_custom_format(self):
        fmt = self.format_of(sqlalchemy.func.to_date('x', 'MM-DD-YYYY HH24:MI'))
        parsed = datetime.datetime.strptime('08-03-2026 14:22', as_python_format(fmt))
        self.assertEqual(self.SAMPLE.replace(second=0), parsed)

    def test_to_char_renders_the_minute(self):
        fmt = self.format_of(sqlalchemy.func.to_char(sqlalchemy.column('d'), 'HH24:MI:SS'))
        self.assertEqual('14:22:31', self.SAMPLE.strftime(as_python_format(fmt)))

    def test_to_char_renders_the_month_name(self):
        fmt = self.format_of(sqlalchemy.func.to_char(sqlalchemy.column('d'), 'Month DD, YYYY'))
        self.assertEqual('August 03, 2026', self.SAMPLE.strftime(as_python_format(fmt)))

    def test_unsupported_token_raises(self):
        # StarRocks has no timezone specifier; passing TZ through would render
        # a bare 'TZ' rather than erroring.
        expr = sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), 'YYYY-MM-DD HH24:MI:SS TZ')
        with self.assertRaises(sqlalchemy.exc.CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})


class TestToNumberStarrocks(StarrocksTest):
    def test_to_number_refuses(self):
        # sc-30414: the old variant cast to DECIMAL(38, 10), but Databend's
        # to_number renders to_int64 — an INTEGER. Same call, different type and
        # a different value for any fractional input, with no error. No
        # matching rendering can be established without a live pair, so it
        # fails closed.
        expr = sqlalchemy.func.to_number('12345', '999999')
        with self.assertRaises(CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})

    def test_refusal_is_in_the_derivable_registry(self):
        self.assertIn(sf.sql_to_number,
                      sf._STARROCKS_UNSUPPORTED)  # pylint: disable=protected-access


class TestToNumberDatabendUnchanged(DatabendTest):
    def test_to_number_still_to_int64(self):
        expr = sqlalchemy.func.to_number('12345', '999999')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_int64(%(to_number_1)s)', str(compiled))


class TestTransactionTimestampStarrocks(StarrocksTest):
    def test_transaction_timestamp_is_now(self):
        expr = sqlalchemy.func.transaction_timestamp()
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('now()', str(compiled))


class TestStringToArrayStarrocks(StarrocksTest):
    def test_string_to_array_split(self):
        expr = sqlalchemy.func.string_to_array('1,2,3,4', ',')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'split(%(string_to_array_1)s, CASE WHEN (%(string_to_array_2)s = %(param_1)s OR %(string_to_array_2)s IS NULL) THEN %(param_2)s ELSE %(string_to_array_2)s END)',
            str(compiled)
        )
        self.assertEqual('1,2,3,4', compiled.params['string_to_array_1'])
        self.assertEqual(',', compiled.params['string_to_array_2'])


class TestOnlyAsciiStarrocks(StarrocksTest):
    def test_only_ascii_three_arg(self):
        # StarRocks rejects the 4-arg regexp_replace(varchar x4) the default emits.
        expr = sqlalchemy.func.ascii('abc')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'regexp_replace(CAST(%(ascii_1)s AS STRING), %(regexp_replace_1)s, %(regexp_replace_2)s)',
            str(compiled),
        )
        self.assertEqual('abc', compiled.params['ascii_1'])
        self.assertEqual(r'[^[:ascii:]]+', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])


class TestNormalizeWhitespaceStarrocks(StarrocksTest):
    def test_normalize_whitespace_three_arg_x_escapes(self):
        # RE2 rejects `\uXXXX`; the StarRocks regex spells code points `\x{XXXX}`.
        expr = sqlalchemy.func.normalize_whitespace('foobar')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'regexp_replace(CAST(%(normalize_whitespace_1)s AS STRING), %(regexp_replace_1)s, %(regexp_replace_2)s)',
            str(compiled),
        )
        self.assertEqual('foobar', compiled.params['normalize_whitespace_1'])
        self.assertEqual(sf.STARROCKS_WW_RE, compiled.params['regexp_replace_1'])
        self.assertEqual('[\\n\\r\\f\\x{000B}\\x{0085}\\x{2028}\\x{2029}\\x{00A0}]+', compiled.params['regexp_replace_1'])
        self.assertEqual(' ', compiled.params['regexp_replace_2'])


# ---------------------------------------------------------------------------
# Dialect-neutral spatial (geometry) functions
# ---------------------------------------------------------------------------
# Databend renders the current Databend ST_* spelling byte-for-byte; StarRocks
# renders the verified equivalent, or raises CompileError for ops with no
# StarRocks equivalent (so wave-2b degrades them to the shapely executor).

#: neutral name -> Databend spelling (byte-identical) / StarRocks spelling.
_GEOM_TRANSLATABLE = [
    ('geom_from_wkt', "st_geometryfromwkt('POINT(1 2)')", "st_geometryfromtext('POINT(1 2)')",
     lambda: sqlalchemy.func.geom_from_wkt('POINT(1 2)')),
    ('geom_point', 'st_makegeompoint(1, 2)', 'st_point(1, 2)',
     lambda: sqlalchemy.func.geom_point(1, 2)),
    ('geom_as_wkt', 'st_aswkt(g)', 'st_astext(g)',
     lambda: sqlalchemy.func.geom_as_wkt(sqlalchemy.column('g'))),
    ('geom_contains', 'st_contains(a, b)', 'st_contains(a, b)',
     lambda: sqlalchemy.func.geom_contains(sqlalchemy.column('a'), sqlalchemy.column('b'))),
    ('geom_x', 'st_x(p)', 'st_x(p)',
     lambda: sqlalchemy.func.geom_x(sqlalchemy.column('p'))),
    ('geom_y', 'st_y(p)', 'st_y(p)',
     lambda: sqlalchemy.func.geom_y(sqlalchemy.column('p'))),
    # within(a, b): StarRocks has no st_within → st_contains with swapped args.
    ('geom_within', 'st_within(a, b)', 'st_contains(b, a)',
     lambda: sqlalchemy.func.geom_within(sqlalchemy.column('a'), sqlalchemy.column('b'))),
]

#: neutral name -> Databend spelling; StarRocks raises (no equivalent).
_GEOM_UNSUPPORTED = [
    ('geom_area', 'st_area(g)', lambda: sqlalchemy.func.geom_area(sqlalchemy.column('g'))),
    ('geom_length', 'st_length(g)', lambda: sqlalchemy.func.geom_length(sqlalchemy.column('g'))),
    ('geom_intersects', 'st_intersects(a, b)',
     lambda: sqlalchemy.func.geom_intersects(sqlalchemy.column('a'), sqlalchemy.column('b'))),
    ('geom_createline', 'st_createline(a, b)',
     lambda: sqlalchemy.func.geom_createline(sqlalchemy.column('a'), sqlalchemy.column('b'))),
    ('geom_centroid', 'st_centroid(g)', lambda: sqlalchemy.func.geom_centroid(sqlalchemy.column('g'))),
    ('geom_distance', 'st_distance(a, b)',
     lambda: sqlalchemy.func.geom_distance(sqlalchemy.column('a'), sqlalchemy.column('b'))),
    # Bounding-rectangle edges + CreatePolygon fallback: the Databend spelling is
    # the registered name (StarRocks has no envelope/makepolygon functions).
    ('st_xmin', 'st_xmin(g)', lambda: sqlalchemy.func.st_xmin(sqlalchemy.column('g'))),
    ('st_xmax', 'st_xmax(g)', lambda: sqlalchemy.func.st_xmax(sqlalchemy.column('g'))),
    ('st_ymin', 'st_ymin(g)', lambda: sqlalchemy.func.st_ymin(sqlalchemy.column('g'))),
    ('st_ymax', 'st_ymax(g)', lambda: sqlalchemy.func.st_ymax(sqlalchemy.column('g'))),
    ('st_makepolygon', 'st_makepolygon(a, b, c)',
     lambda: sqlalchemy.func.st_makepolygon(
         sqlalchemy.column('a'), sqlalchemy.column('b'), sqlalchemy.column('c'))),
]


class TestGeomFunctionsDatabend(DatabendTest):
    """Databend keeps the current ST_* spelling byte-for-byte (no regression)."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_translatable_render_databend_names(self):
        for name, databend_sql, _sr, make in _GEOM_TRANSLATABLE:
            with self.subTest(fn=name):
                self.assertEqual(databend_sql, self._sql(make()))

    def test_unsupported_still_render_on_databend(self):
        for name, databend_sql, make in _GEOM_UNSUPPORTED:
            with self.subTest(fn=name):
                self.assertEqual(databend_sql, self._sql(make()))


class TestGeomFunctionsStarrocks(StarrocksTest):
    """StarRocks renders the verified equivalent, or raises for unsupported ops."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_translatable_render_starrocks_names(self):
        for name, _db, starrocks_sql, make in _GEOM_TRANSLATABLE:
            with self.subTest(fn=name):
                self.assertEqual(starrocks_sql, self._sql(make()))

    def test_unsupported_raise_compile_error(self):
        for name, _db, make in _GEOM_UNSUPPORTED:
            with self.subTest(fn=name):
                with self.assertRaises(sqlalchemy.exc.CompileError):
                    self._sql(make())


class TestUuidCast(BaseTest):
    """sc-23158 WS-A5: the expression namespace's uuid cast keys resolve to
    GUIDHyphens — the same type sqlalchemy_from_dtype('uuid') stores columns
    with — so an inline cast compiles real SQL per engine and binds the
    36-char hyphenated form (sqlalchemy.Uuid bound 32-char unhyphenated hex
    on non-native dialects, and StarRocks silently dropped the cast)."""

    expected_cast = 'CAST(anlz_schema.table_abc123.id AS CHAR(36))'

    def setUp(self) -> None:
        super().setUp()
        self.table = sql_expression.get_table_rep(
            'table_abc123', [{'source': 'id', 'dtype': 'text'}], 'anlz_schema')

    def test_uuid_cast_compiles(self):
        expr = sql_expression.eval_expression('sqlalchemy.cast(table.id, uuid)', {}, [self.table])
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(self.expected_cast, str(compiled))

    def test_all_case_variants_map_to_guidhyphens(self):
        safe_dict = sql_expression.get_safe_dict([])
        for key in ('uuid', 'Uuid', 'UUID'):
            self.assertIs(GUIDHyphens, safe_dict[key])

    def test_bind_is_hyphenated_on_non_native_dialect(self):
        bound = GUIDHyphens().process_bind_param(
            uuid_mod.UUID('12345678-1234-5678-1234-567812345678'), self.eng.dialect)
        self.assertEqual('12345678-1234-5678-1234-567812345678', bound)


class TestUuidCastDatabend(TestUuidCast, DatabendTest):
    pass


class TestUuidCastStarrocks(TestUuidCast, StarrocksTest):
    pass


# ---------------------------------------------------------------------------
# sc-23158 WS-B2: Snowflake expression variants
# ---------------------------------------------------------------------------
# Exact compiled-SQL assertions per function on snowflake, verified against
# the Snowflake function reference, plus regression assertions pinning the
# databend/starrocks/default renderings of every touched class (current
# operations must stay byte-identical).


class TestElapsedSeconds(BaseTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_elapsed_seconds(self):
        self.assertEqual(
            'EXTRACT(EPOCH FROM COALESCE(CAST(b AS TIMESTAMP WITHOUT TIME ZONE), NOW())'
            '-CAST(a AS TIMESTAMP WITHOUT TIME ZONE))',
            self._sql(sf.elapsed_seconds(sqlalchemy.column('a'), sqlalchemy.column('b'))))


class TestElapsedSecondsDatabend(DatabendTest):
    def test_elapsed_seconds(self):
        expr = sf.elapsed_seconds(sqlalchemy.column('a'), sqlalchemy.column('b'))
        self.assertEqual(
            '(CAST(COALESCE(CAST(b AS DATETIME), NOW()) AS INT64 - CAST(CAST(a AS DATETIME) AS INT64)) / 1000000',
            str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))


class TestElapsedSecondsStarrocks(StarrocksTest):
    def test_elapsed_seconds(self):
        expr = sf.elapsed_seconds(sqlalchemy.column('a'), sqlalchemy.column('b'))
        self.assertEqual(
            'seconds_diff(CAST(a AS DATETIME), COALESCE(CAST(b AS DATETIME), NOW()))',
            str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))


class TestElapsedSecondsSnowflake(SnowflakeTest):
    def test_elapsed_seconds(self):
        # No timestamp subtraction and no NOW() on Snowflake; DATEDIFF(second,
        # start, end) = end - start.
        expr = sf.elapsed_seconds(sqlalchemy.column('a'), sqlalchemy.column('b'))
        self.assertEqual(
            'datediff(second, CAST(a AS datetime), COALESCE(CAST(b AS datetime), CURRENT_TIMESTAMP))',
            str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))


class TestImportColSnowflake(SnowflakeTest):
    def test_import_col_text(self):
        expr = sqlalchemy.func.import_col('Column1', 'text', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('%(import_col_1)s', str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])

    def test_import_col_numeric(self):
        expr = sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CASE WHEN (regexp_replace(%(import_col_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s) = %(regexp_replace_3)s) THEN %(param_1)s ELSE '
                          'CAST(CASE WHEN (to_varchar(regexp_replace(%(import_col_1)s, '
                          '%(regexp_replace_4)s, %(regexp_replace_5)s)) = %(to_string_1)s) THEN NULL '
                          'ELSE regexp_replace(%(import_col_1)s, %(regexp_replace_4)s, '
                          '%(regexp_replace_5)s) END AS NUMERIC(38, 10)) END'), str(compiled))
        self.assertEqual('Column1', compiled.params['import_col_1'])
        self.assertEqual('\\s*', compiled.params['regexp_replace_1'])
        self.assertEqual(0.0, compiled.params['param_1'])
        self.assertEqual('NaN', compiled.params['to_string_1'])

    def test_import_cast_numeric_trailing_negatives(self):
        expr = sqlalchemy.func.import_cast('Column1', 'numeric', 'YYYY-MM-DD', True)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CAST(CASE WHEN (to_varchar(CASE WHEN regexp_like(regexp_replace(%(import_cast_1)s, '
                          '%(regexp_replace_1)s, %(regexp_replace_2)s), %(regexp_like_1)s) THEN '
                          'concat(%(concat_1)s, replace(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(replace_1)s, %(replace_2)s)) ELSE '
                          'regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) END) '
                          '= %(to_string_1)s) THEN NULL ELSE CASE WHEN '
                          'regexp_like(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(regexp_like_1)s) THEN concat(%(concat_1)s, '
                          'replace(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s), %(replace_1)s, %(replace_2)s)) ELSE '
                          'regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) END '
                          'END AS NUMERIC(38, 10))'), str(compiled))
        self.assertEqual('^[0-9]*\\.?[0-9]*-$', compiled.params['regexp_like_1'])
        self.assertEqual('-', compiled.params['concat_1'])

    def test_import_cast_currency(self):
        expr = sqlalchemy.func.import_cast('Column1', 'currency', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(('CAST(CASE WHEN (to_varchar(regexp_replace(%(import_cast_1)s, '
                          '%(regexp_replace_1)s, %(regexp_replace_2)s)) = %(to_string_1)s) THEN NULL '
                          'ELSE regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, '
                          '%(regexp_replace_2)s) END AS NUMERIC(18, 4))'), str(compiled))

    def test_import_cast_integer(self):
        expr = sqlalchemy.func.import_cast('Column1', 'integer', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'CAST(regexp_replace(%(import_cast_1)s, %(regexp_replace_1)s, %(regexp_replace_2)s) AS INTEGER)',
            str(compiled))

    def test_import_cast_boolean(self):
        # TO_BOOLEAN natively accepts true/t/yes/y/on/1 // false/f/no/n/off/0,
        # case-insensitive — no CASE mapping needed.
        expr = sqlalchemy.func.import_cast('Column1', 'boolean', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_boolean(CAST(%(import_cast_1)s AS VARCHAR))', str(compiled))

    def test_import_cast_date(self):
        expr = sqlalchemy.func.import_cast('Column1', 'date', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'to_date(nullif(trim(CAST(CAST(%(import_cast_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))',
            str(compiled))
        self.assertEqual('YYYY-MM-DD', compiled.params['param_1'])

    def test_import_cast_time(self):
        expr = sqlalchemy.func.import_cast('Column1', 'time', 'YYYY-MM-DD', False)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_timestamp(CAST(%(import_cast_1)s AS TEXT), CAST(%(param_1)s AS TEXT))', str(compiled))
        self.assertEqual('HH24:MI:SS', compiled.params['param_1'])

    def test_import_cast_interval_raises(self):
        # Snowflake has interval constants but no INTERVAL data type.
        expr = sqlalchemy.func.import_cast('Column1', 'interval', 'YYYY-MM-DD', False)
        with self.assertRaises(sqlalchemy.exc.CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})


class TestSafeToDateSnowflake(SnowflakeTest):
    def test_to_date(self):
        expr = sqlalchemy.func.to_date('2019-01-05')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s))', str(compiled))
        self.assertEqual('2019-01-05', compiled.params['to_date_1'])

    def test_to_date_specifier(self):
        expr = sqlalchemy.func.to_date('2019-01-05', 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))',
            str(compiled))
        self.assertEqual('YYYY-MM-DD', compiled.params['param_1'])

    def test_to_date_specifier_python(self):
        expr = sqlalchemy.func.to_date('2019-01-05', '%Y-%m-%d')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'to_date(nullif(trim(CAST(CAST(%(to_date_1)s AS TEXT) AS TEXT)), %(nullif_1)s), CAST(%(param_1)s AS TEXT))',
            str(compiled))
        self.assertEqual('YYYY-MM-DD', compiled.params['param_1'])

    def test_to_date_unsupported_token_raises(self):
        expr = sqlalchemy.func.to_date('Monday 2019-01-05', 'Day YYYY-MM-DD')
        with self.assertRaises(sqlalchemy.exc.CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})


class TestSafeToTimestampSnowflake(SnowflakeTest):
    def test_to_timestamp_single_arg(self):
        expr = sqlalchemy.func.to_timestamp(sqlalchemy.column('t'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_timestamp(CAST(t AS TEXT), CAST(%(param_1)s AS TEXT))', str(compiled))
        self.assertEqual('YYYY-MM-DD HH24:MI:SS', compiled.params['param_1'])

    def test_to_timestamp_translates_bare_hh(self):
        # Postgres HH means HH12; bare HH on Snowflake would mean HH24.
        expr = sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), 'YYYY-MM-DD HH:MI:SS')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_timestamp(CAST(t AS TEXT), CAST(%(param_1)s AS TEXT))', str(compiled))
        self.assertEqual('YYYY-MM-DD HH12:MI:SS', compiled.params['param_1'])

    def test_to_timestamp_python_format(self):
        expr = sqlalchemy.func.to_timestamp(sqlalchemy.column('t'), '%Y-%m-%dT%H:%M:%S')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('YYYY-MM-DD"T"HH24:MI:SS', compiled.params['param_1'])


class TestDateAddSnowflake(SnowflakeTest):
    def test_date_add(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt, years=1, months=2, weeks=3, days=4, hours=5, minutes=6, seconds=7)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'dateadd(second, %(dateadd_1)s, dateadd(minute, %(dateadd_2)s, dateadd(hour, %(dateadd_3)s, '
            'dateadd(day, %(dateadd_4)s, dateadd(week, %(dateadd_5)s, dateadd(month, %(dateadd_6)s, '
            'dateadd(year, %(dateadd_7)s, CAST(%(date_add_1)s AS datetime))))))))',
            str(compiled),
        )
        self.assertEqual(dt, compiled.params['date_add_1'])
        self.assertEqual(7, compiled.params['dateadd_1'])
        self.assertEqual(6, compiled.params['dateadd_2'])
        self.assertEqual(5, compiled.params['dateadd_3'])
        self.assertEqual(4, compiled.params['dateadd_4'])
        self.assertEqual(3, compiled.params['dateadd_5'])
        self.assertEqual(2, compiled.params['dateadd_6'])
        self.assertEqual(1, compiled.params['dateadd_7'])

    def test_date_add_weeks_and_days(self):
        expr = sqlalchemy.func.date_add(sqlalchemy.func.date_trunc('WEEK', sqlalchemy.func.now()), weeks=6, days=7)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})
        self.assertEqual(
            "dateadd(day, 7, dateadd(week, 6, CAST(date_trunc('WEEK', CURRENT_TIMESTAMP) AS datetime)))",
            str(compiled),
        )

    def test_date_add_no_params(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.date_add(dt)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CAST(%(date_add_1)s AS datetime)', str(compiled))


class TestDateDiffSnowflake(SnowflakeTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_date_diff_same_direction_no_swap(self):
        # Snowflake DATEDIFF(part, a, b) = b - a, the same direction as
        # Databend's date_diff — arguments pass through unswapped.
        self.assertEqual("datediff(day, 'd2', 'd1')",
                         self._sql(sqlalchemy.func.date_diff('day', 'd2', 'd1')))
        self.assertEqual("datediff(month, 'd2', 'd1')",
                         self._sql(sqlalchemy.func.date_diff('month', 'd2', 'd1')))
        self.assertEqual("datediff(week, 'd2', 'd1')",
                         self._sql(sqlalchemy.func.date_diff('week', 'd2', 'd1')))
        self.assertEqual("datediff(quarter, 'd2', 'd1')",
                         self._sql(sqlalchemy.func.date_diff('quarter', 'd2', 'd1')))

    def test_date_diff_unknown_unit_falls_through(self):
        # Renders the nonexistent date_diff → loud server error, never a
        # silently mis-scaled count (same fallback contract as StarRocks).
        expr = sqlalchemy.func.date_diff('millennium', 'd2', 'd1')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('date_diff(%(date_diff_1)s, %(date_diff_2)s, %(date_diff_3)s)', str(compiled))


class NumericizeContract:
    """What every dialect's numericize carries: a sign read from the text as a whole (a leading sign, a trailing
    minus, or one pair of brackets around a number, the last two padded with Unicode's White_Space characters), in
    front of the first number in scientific notation or else every digit and point. U+2212 MINUS SIGN, U+2013 EN DASH
    and U+FF0D FULLWIDTH HYPHEN-MINUS are a minus too."""

    first_match = 'regexp_substr'
    padding = ('[\t\n\x0b\x0c\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a'
               '\u2028\u2029\u202f\u205f\u3000]*')
    minuses = '\u2212\u2013\uff0d'
    sign_pattern = (f'^{padding}[(][^()0-9A-DF-Za-df-z]*[0-9][^()A-DF-Za-df-z]*[)]{padding}$'
                    f'|^[^0-9A-Za-z()+{minuses}-]*[+{minuses}-][^0-9A-Za-z]*[0-9.]'
                    f'|^[^0-9A-Za-z()+{minuses}-]*[0-9][^A-Za-z()+{minuses}-]*[{minuses}-]{padding}$')
    sign_cases = (' '.join(f'WHEN %(param_{n})s THEN %(param_{n + 1})s' for n in range(1, 13, 2))
                  + ' ELSE %(param_13)s END')

    def compile_numericize(self):
        expr = sqlalchemy.func.numericize(sqlalchemy.column('t'))
        return expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})

    @staticmethod
    def hyphenated(scientific: str) -> str:
        """The scientific match with each Unicode minus replaced by `-`."""
        return (f'replace(replace(replace({scientific}, %(replace_1)s, %(replace_2)s), %(replace_3)s, %(replace_4)s), '
                '%(replace_5)s, %(replace_6)s)')

    def test_the_sign_is_the_first_bracket_or_sign_mark_of_one_of_three_shapes(self):
        params = self.compile_numericize().params
        self.assertEqual(self.sign_pattern, params[f'{self.first_match}_1'])
        self.assertEqual(f'[^(+{self.minuses}-]', params['regexp_replace_1'])
        self.assertEqual(['(', '-', '-', '-', '+', '+', '\u2212', '-', '\u2013', '-', '\uff0d', '-', ''],
                         [params[f'param_{n}'] for n in range(1, 14)])

    def test_the_number_is_scientific_notation_else_every_digit_and_point(self):
        params = self.compile_numericize().params
        self.assertEqual(f'([0-9]+([.][0-9]*)?[Ee][+{self.minuses}-]?[0-9]+)', params[f'{self.first_match}_2'])
        self.assertEqual(['\u2212', '-', '\u2013', '-', '\uff0d', '-'], [params[f'replace_{n}'] for n in range(1, 7)])
        self.assertIn('[^0-9.]+', params.values())

    def test_no_pattern_holds_a_backslash(self):
        r"""Snowflake reads a backslash inside a POSIX bracket expression as itself, so `[^0-9\.]+` would keep one in
        the number there, where Python's re, and so TestNumericizeReadings, reads it as `[^0-9.]+`. Only the patterns
        themselves can show it."""
        params = self.compile_numericize().params
        self.assertEqual([], [value for value in params.values() if isinstance(value, str) and '\\' in value])

    def test_literal_binds_reach_a_literal_argument(self):
        """View DDL compiles with literal_binds, which every function under numericize, the concat() that adds the
        sign among them, has to pass on."""
        expr = sqlalchemy.func.numericize(sqlalchemy.literal('(1,234.50)'))
        sql = str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))
        self.assertEqual(3, sql.count("'(1,234.50)'"))
        self.assertNotIn('%(', sql)
        self.assertNotIn(':`', sql)


class TestNumericizeReadings(BaseTest):
    """numericize's patterns are the same on every dialect, and plain enough that Python's re reads them as the
    warehouses do, so the readings are checked value by value against the patterns the compiler emits. The SQL
    around them is pinned per dialect below."""

    def read(self, text: str) -> str | None:
        params = sqlalchemy.func.numericize(sqlalchemy.column('t')).compile(dialect=self.eng.dialect).params
        span = re.search(params['substring_1'], text)
        marks = re.sub(params['regexp_replace_1'], '', span.group(0)) if span else ''
        sign = {'': '', '+': '+'}.get(marks[:1], '-')
        scientific = re.search(params['substring_2'], text)
        if scientific:
            number = scientific.group(0)
            for n in range(1, 7, 2):
                number = number.replace(params[f'replace_{n}'], params[f'replace_{n + 1}'])
        else:
            number = re.sub(params['regexp_replace_4'], '', text)
        return (sign + number) or None

    def test_readings(self):
        cases = {
            '999': '999', '-999': '-999', '+5': '+5', '-.5': '-.5', '-0999': '-0999', '1.5E3': '1.5E3',
            '-1.5E3': '-1.5E3', '-1,234.50': '-1234.50', '+1,234': '+1234', '-$1,234.50': '-1234.50', '- 5': '-5',
            '-12abc34': '-1234', '-ABC123': '123', 'x-1.5E3': '1.5E3', 'USD -5': '5', '-': None,
            '$-1,234': '-1234', '$-1,234.50': '-1234.50', '€ -5': '-5', '$-1.5E3': '-1.5E3', '\t-5': '-5',
            '\xa0-5': '-5', '-5-': '-5',
            '1,234.50-': '-1234.50', '1234-': '-1234', '$1,234.50-': '-1234.50', '1,234.50 -': '-1234.50',
            '12-34-': '1234', '2024-01-05': '20240105', '1.5E3-': '1.5E3', '(5)-': '5',
            '(999)': '-999', '  (999)  ': '-999', '(1,234.50)': '-1234.50', '( $1,234.50 )': '-1234.50',
            '(-999)': '-999', '(1.5E3)': '-1.5E3', '(-1.5E3)': '-1.5E3',
            '(1.5e3)': '-1.5e3', '(€1,234)': '-1234', '-(5)': '-5', '+(5)': '+5',
            '(999': '999', '999)': '999', '(.)': '.', '(...)': '...', '(5) (6)': '56', '(approx) 12 (est)': '12',
            '(see note 2)': '2', '(1 of 3)': '13', '(1,234 CR)': '1234', '(A12)': '12',
            '()': None, '(abc)': None, 'abc': None, '': None,
            '(5)\t': '-5', '\t(5)': '-5', '\xa0(5)': '-5', '(5)\xa0': '-5', '\x0b(5)\x0c': '-5',
            '\u2007(5)\u202f': '-5', '\r\n(1,234.50)\r\n': '-1234.50', '1,234-\t': '-1234', '1,234-\xa0': '-1234',
            '1,234 -\t ': '-1234', '\t1,234-\u202f': '-1234', '(5)\t(6)': '56', '(5)\tx': '5', '1,234-\tx': '1234',
            '\t(abc)\t': None, '\t': None,
            '(5)\n': '-5', '(5)\r': '-5', '(5)\r\n': '-5', '(5)\x85': '-5', '(5)\u2028': '-5', '(5)\u2029': '-5',
            '(5)\n\n': '-5', '1,234-\n': '-1234', '1,234-\u2028': '-1234', '(5)\n(6)': '56', '(5)\nx': '5',
            '12-34-\n': '1234',
            '\u22125': '-5', '\u2212 5': '-5', '\u2212.5': '-.5', '\u22121.5E3': '-1.5E3', '$\u22121,234': '-1234',
            '\u2212$1,234.50': '-1234.50', '(\u22125)': '-5', '(\u2212999)': '-999', '1,234\u2212': '-1234',
            '1,234.50 \u2212': '-1234.50', '\u22125\u2212': '-5', '\u2212ABC123': '123', 'USD \u22125': '5',
            '12\u221234\u2212': '1234', '12-34\u2212': '1234', '12\u221234-': '1234', '+5\u2212': '+5', '\u2212': None,
            '\xa0(\u22121,234.50)\t': '-1234.50', '1,234\u2212\r\n': '-1234',
            '1.5E\u22123': '1.5E-3', '1.5e\u22123': '1.5e-3', '(1.5E\u22123)': '-1.5E-3',
            '\u22121.5E\u22123': '-1.5E-3',
            '1.5E\u22123\u2212': '1.5E-3', '12E\u221234\u2212': '12E-34', '1.5E-3': '1.5E-3', '1.5E+3': '1.5E+3',
            '1\\2': '12', '(1\\234)': '-1234', '1.5E\\3': '1.53',
            '(5)\u2009': '-5', '\u3000(5)\u3000': '-5', '\u1680(5)': '-5', '(5)\u205f': '-5', '\u2000(5)\u200a': '-5',
            '(5)\u2003': '-5', '1,234-\u2009': '-1234', '1,234-\u3000': '-1234', '1,234-\u1680': '-1234',
            '1,234-\u205f': '-1234', '(5)\u200b': '5', '(5)\ufeff': '5', '(5)\x1c': '5',
            '\u0663e5': '5', '2\u0660e3': '23', '\u0661\u0662\u0663': None,
            '(' + '1' * 3000 + ')': '-' + '1' * 3000, '1' * 3000 + '-': '-' + '1' * 3000,
            '1' * 3000 + 'x': '1' * 3000, '1' * 3000 + 'E5': '1' * 3000 + 'E5',
            '\u20135': '-5', '5\u2013': '-5', '(\u20135)': '-5', '$\u20131,234': '-1234', '1.5E\u20133': '1.5E-3',
            '\uff0d5': '-5', '5\uff0d': '-5', '(\uff0d5)': '-5', '$\uff0d1,234': '-1234', '1.5E\uff0d3': '1.5E-3',
            '5\u201310': '510', '2020\u20132021': '20202021', '5\uff0d10': '510', '\u2013ABC123': '123',
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(expected, self.read(text))


class TestNumericize(NumericizeContract, BaseTest):
    first_match = 'substring'

    def test_numericize(self):
        as_text = 'CAST(t AS TEXT)'
        scientific = self.hyphenated(f'SUBSTRING({as_text} FROM %(substring_2)s)')
        self.assertEqual(
            f'nullif(concat(CASE substr(regexp_replace(SUBSTRING({as_text} FROM %(substring_1)s), '
            '%(regexp_replace_1)s, %(regexp_replace_2)s, %(regexp_replace_3)s), %(substr_1)s, %(substr_2)s) '
            f'{self.sign_cases}, coalesce({scientific}, '
            f'regexp_replace({as_text}, %(regexp_replace_4)s, %(regexp_replace_5)s, %(regexp_replace_6)s))), '
            '%(nullif_1)s)',
            str(self.compile_numericize()))
        params = self.compile_numericize().params
        self.assertEqual(('g', 'g'), (params['regexp_replace_3'], params['regexp_replace_6']))


class TestNumericizeDatabend(NumericizeContract, DatabendTest):
    def test_numericize(self):
        as_text = 'CAST(t AS TEXT)'
        scientific = self.hyphenated(f'regexp_substr({as_text}, %(regexp_substr_2)s)')
        self.assertEqual(
            f'nullif(concat(CASE substr(regexp_replace(regexp_substr({as_text}, %(regexp_substr_1)s), '
            '%(regexp_replace_1)s, %(regexp_replace_2)s, %(regexp_replace_3)s, %(regexp_replace_4)s), '
            f'%(substr_1)s, %(substr_2)s) {self.sign_cases}, coalesce({scientific}, '
            f'regexp_replace({as_text}, %(regexp_replace_5)s, %(regexp_replace_6)s, %(regexp_replace_7)s, '
            '%(regexp_replace_8)s))), %(nullif_1)s)',
            str(self.compile_numericize()))
        params = self.compile_numericize().params
        self.assertEqual((1, 0, 1, 0), tuple(params[f'regexp_replace_{n}'] for n in (3, 4, 7, 8)))


class TestNumericizeStarrocks(NumericizeContract, StarrocksTest):
    def test_numericize(self):
        as_text = 'CAST(t AS STRING)'
        scientific = self.hyphenated(
            f'nullif(regexp_extract({as_text}, %(regexp_substr_2)s, %(regexp_extract_2)s), %(nullif_2)s)')
        self.assertEqual(
            f'nullif(concat(CASE substr(regexp_replace(nullif(regexp_extract({as_text}, %(regexp_substr_1)s, '
            '%(regexp_extract_1)s), %(nullif_1)s), %(regexp_replace_1)s, %(regexp_replace_2)s), %(substr_1)s, '
            f'%(substr_2)s) {self.sign_cases}, '
            f'coalesce({scientific}, '
            f'regexp_replace({as_text}, %(regexp_replace_3)s, %(regexp_replace_4)s))), %(nullif_3)s)',
            str(self.compile_numericize()))


class TestNumericizeSnowflake(NumericizeContract, SnowflakeTest):
    def test_numericize(self):
        """REGEXP_SUBSTR(subject, pattern) is the first whole match or NULL; three-argument REGEXP_REPLACE replaces
        every match (occurrence defaults to 0)."""
        as_text = 'CAST(t AS TEXT)'
        scientific = self.hyphenated(f'regexp_substr({as_text}, %(regexp_substr_2)s)')
        self.assertEqual(
            f'nullif(concat(CASE substr(regexp_replace(regexp_substr({as_text}, %(regexp_substr_1)s), '
            '%(regexp_replace_1)s, %(regexp_replace_2)s), %(substr_1)s, %(substr_2)s) '
            f'{self.sign_cases}, coalesce({scientific}, '
            f'regexp_replace({as_text}, %(regexp_replace_3)s, %(regexp_replace_4)s))), %(nullif_1)s)',
            str(self.compile_numericize()))


class TestNumericizeDatabricks(NumericizeContract, DatabricksTest):
    def test_numericize(self):
        """The Postgres default it used to fall through to passed a pattern as substring()'s position, and 'g' as
        regexp_replace's."""
        as_text = 'try_cast(t AS STRING)'
        expr = sqlalchemy.func.numericize(sqlalchemy.column('t'))
        self.assertEqual(
            f"nullif(concat(CASE substr(regexp_replace(regexp_substr({as_text}, '{self.sign_pattern}'), "
            f"'[^(+{self.minuses}-]', ''), 1, 1) "
            "WHEN '(' THEN '-' WHEN '-' THEN '-' WHEN '+' THEN '+' "
            "WHEN '\u2212' THEN '-' WHEN '\u2013' THEN '-' WHEN '\uff0d' THEN '-' ELSE '' END, "
            f"coalesce(replace(replace(replace(regexp_substr({as_text}, "
            f"'([0-9]+([.][0-9]*)?[Ee][+{self.minuses}-]?[0-9]+)'), "
            "'\u2212', '-'), '\u2013', '-'), '\uff0d', '-'), "
            f"regexp_replace({as_text}, '[^0-9.]+', ''))), '')",
            str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))


class TestOnlyAsciiSnowflake(SnowflakeTest):
    def test_only_ascii_literal_range_class(self):
        # [[:ascii:]] is a PCRE extension Snowflake's documented POSIX-ERE
        # engine doesn't list, and \x{…} escapes don't exist — the class is
        # spelled with literal characters.
        expr = sqlalchemy.func.ascii('abc')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'regexp_replace(CAST(%(ascii_1)s AS TEXT), %(regexp_replace_1)s, %(regexp_replace_2)s)',
            str(compiled))
        self.assertEqual('[^\x01-\x7f]+', compiled.params['regexp_replace_1'])
        self.assertEqual('', compiled.params['regexp_replace_2'])


class TestNormalizeWhitespaceSnowflake(SnowflakeTest):
    def test_normalize_whitespace_literal_char_class(self):
        expr = sqlalchemy.func.normalize_whitespace('foobar')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'regexp_replace(CAST(%(normalize_whitespace_1)s AS TEXT), %(regexp_replace_1)s, %(regexp_replace_2)s)',
            str(compiled))
        self.assertEqual(sf.SNOWFLAKE_WW_RE, compiled.params['regexp_replace_1'])
        self.assertEqual('[\n\r\f\x0b\x85\u2028\u2029\xa0]+', compiled.params['regexp_replace_1'])
        self.assertEqual(' ', compiled.params['regexp_replace_2'])


class TestTrimFamilySnowflake(SnowflakeTest):
    """Defaults confirmed valid: LTRIM/RTRIM/TRIM(<expr> [, <characters>])."""

    def test_ltrim_plain(self):
        expr = sqlalchemy.func.ltrim('12345', '')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('ltrim(CAST(%(ltrim_1)s AS TEXT))', str(compiled))

    def test_ltrim_specific(self):
        expr = sqlalchemy.func.ltrim('12345', '1')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('ltrim(CAST(%(ltrim_2)s AS TEXT), %(ltrim_1)s)', str(compiled))

    def test_rtrim_specific(self):
        expr = sqlalchemy.func.rtrim('12345', '5')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('rtrim(CAST(%(rtrim_2)s AS TEXT), %(rtrim_1)s)', str(compiled))

    def test_trim_specific(self):
        expr = sqlalchemy.func.trim('12345', '5')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('trim(CAST(%(trim_2)s AS TEXT), %(trim_1)s)', str(compiled))


class TestTrimFamilyLiteralBinds(unittest.TestCase):
    """View DDL compiles with literal_binds, so the trim family has to pass it on to the text and the characters."""

    def test_every_argument_renders_inline(self):
        for dialect_name in ('greenplum', 'databend', 'starrocks', 'snowflake', 'databricks'):
            dialect = sqlalchemy.create_engine(f'{dialect_name}://127.0.0.1/').dialect
            for trim in ('ltrim', 'rtrim', 'trim'):
                for chars in ((), ('0',)):
                    with self.subTest(dialect=dialect_name, trim=trim, chars=chars):
                        expr = getattr(sqlalchemy.func, trim)(sqlalchemy.literal('00x00'), *chars)
                        sql = str(expr.compile(dialect=dialect, compile_kwargs={"literal_binds": True}))
                        self.assertIn("'00x00'", sql)
                        self.assertNotIn('%(', sql)
                        self.assertNotIn(':`', sql)


class TestStrposSnowflake(SnowflakeTest):
    def test_strpos_becomes_charindex(self):
        expr = sqlalchemy.func.strpos('haystack', 'needle')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('charindex(%(strpos_1)s, %(strpos_2)s)', str(compiled))
        self.assertEqual('needle', compiled.params['strpos_1'])
        self.assertEqual('haystack', compiled.params['strpos_2'])


class TestStringToArraySnowflake(SnowflakeTest):
    def test_string_to_array_split(self):
        expr = sqlalchemy.func.string_to_array('1,2,3,4', ',')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'split(%(string_to_array_1)s, CASE WHEN (%(string_to_array_2)s = %(param_1)s OR '
            '%(string_to_array_2)s IS NULL) THEN %(param_2)s ELSE %(string_to_array_2)s END)',
            str(compiled))


class TestSafeDivideSnowflake(SnowflakeTest):
    def test_safe_divide(self):
        # Hand-rendered division: SQLAlchemy's truediv rendering under
        # snowflake-sqlalchemy's div_is_floordiv default would wrap the divisor
        # in CAST(... AS NUMERIC) — NUMBER(38, 0) — rounding it to an integer.
        expr = sqlalchemy.func.safe_divide(123.45, 987.65, 100)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            'coalesce(CAST(%(safe_divide_1)s AS NUMERIC(38, 10)) / '
            'nullif(CAST(%(safe_divide_2)s AS NUMERIC(38, 10)), %(nullif_1)s), %(safe_divide_3)s)',
            str(compiled))
        self.assertEqual(123.45, compiled.params['safe_divide_1'])
        self.assertEqual(987.65, compiled.params['safe_divide_2'])
        self.assertEqual(100, compiled.params['safe_divide_3'])
        self.assertEqual(0, compiled.params['nullif_1'])


class TestIntegerizeTruncate(BaseTest):
    def test_integerize_truncate(self):
        expr = sqlalchemy.func.integerize_truncate(sqlalchemy.column('a'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertTrue(str(compiled).startswith('CAST(trunc(CAST(nullif('))
        self.assertTrue(str(compiled).endswith('AS NUMERIC)) AS INTEGER)'))


class TestIntegerizeTruncateDatabend(DatabendTest):
    def test_integerize_truncate(self):
        expr = sqlalchemy.func.integerize_truncate(sqlalchemy.column('a'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertTrue(str(compiled).startswith('CAST(truncate(CAST(nullif('))
        self.assertTrue(str(compiled).endswith('AS DECIMAL(38, 10))) AS INTEGER)'))


class TestIntegerizeTruncateStarrocks(StarrocksTest):
    def test_integerize_truncate_keeps_decimals_for_truncate(self):
        # sc-30414. StarRocks used to share the Databend rendering, whose
        # _squash_to_numeric casts through a BARE Numeric — DECIMAL(18, 3) on
        # Databend but DECIMAL(10, 0) on StarRocks, which ROUNDS before
        # truncate() runs: '2.7' answered 3 on StarRocks and 2 on Databend.
        expr = sqlalchemy.func.integerize_truncate(sqlalchemy.column('a'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertTrue(str(compiled).startswith('CAST(truncate(CAST(nullif('))
        self.assertIn('AS DECIMAL(38, 10))', str(compiled))
        self.assertNotIn('AS DECIMAL))', str(compiled))


class TestIntegerizeTruncateSnowflake(SnowflakeTest):
    def test_integerize_truncate_keeps_decimals_for_trunc(self):
        # Bare NUMERIC is NUMBER(38, 0) on Snowflake and casts round half away
        # from zero — the squash cast must keep scale so trunc sees decimals.
        expr = sqlalchemy.func.integerize_truncate(sqlalchemy.column('a'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertTrue(str(compiled).startswith('CAST(trunc(CAST(nullif('))
        self.assertTrue(str(compiled).endswith('AS NUMERIC(38, 10))) AS INTEGER)'))


class TestToNumberSnowflake(SnowflakeTest):
    def test_to_number_pins_precision_and_scale(self):
        # Without explicit precision/scale Snowflake TO_NUMBER returns
        # NUMBER(38, 0), rounding every fractional digit away.
        expr = sqlalchemy.func.to_number('12345', '999999')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_number(%(to_number_1)s, %(to_number_2)s, 38, 10)', str(compiled))
        self.assertEqual('12345', compiled.params['to_number_1'])
        self.assertEqual('999999', compiled.params['to_number_2'])


class TestToCharSnowflake(SnowflakeTest):
    def test_to_char_number(self):
        # Snowflake's numeric format models cover 9/0/,/./D/G/$/S/MI/B/X/TM and
        # the FM modifier; only the locale currency element L translates (→ $).
        expr = sqlalchemy.func.to_char(123456.789, 'LFM999,999,999,999D00')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_varchar(%(to_char_1)s, %(to_varchar_1)s)', str(compiled))
        self.assertEqual(123456.789, compiled.params['to_char_1'])
        self.assertEqual('$FM999,999,999,999D00', compiled.params['to_varchar_1'])

    def test_to_char_date(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'YYYY-MM-DD')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_varchar(%(to_char_1)s, %(to_varchar_1)s)', str(compiled))
        self.assertEqual('YYYY-MM-DD', compiled.params['to_varchar_1'])

    def test_to_char_time(self):
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'HH24:MI:SS')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('HH24:MI:SS', compiled.params['to_varchar_1'])

    def test_to_char_iso_week_raises(self):
        # 'IYYY-IW' has no Snowflake ISO-week element — loud failure, not
        # literal-text output.
        dt = datetime.datetime(2023, 11, 20, 9, 30, 0, 0)
        expr = sqlalchemy.func.to_char(dt, 'IYYY-IW')
        with self.assertRaises(sqlalchemy.exc.CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})

    def test_to_char_no_format(self):
        expr = sqlalchemy.func.to_char(sqlalchemy.column('c'))
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('to_varchar(c)', str(compiled))


class TestToStringSnowflake(SnowflakeTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_to_string_becomes_to_varchar(self):
        self.assertEqual('to_varchar(123)', self._sql(sqlalchemy.func.to_string(123)))

    def test_to_string_with_decimals_rounds_under_literal_binds(self):
        self.assertEqual('to_varchar(round(c, 2))',
                         self._sql(sqlalchemy.func.to_string(sqlalchemy.column('c'), 2)))


class TestTryToFloat64Snowflake(SnowflakeTest):
    def test_try_to_float64_becomes_try_to_double(self):
        expr = sqlalchemy.func.try_to_float64('1.5')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})
        self.assertEqual("try_to_double('1.5')", str(compiled))


class TestTransactionTimestampSnowflake(SnowflakeTest):
    def test_transaction_timestamp_is_current_timestamp(self):
        expr = sqlalchemy.func.transaction_timestamp()
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('CURRENT_TIMESTAMP', str(compiled))


class TestQuantiles(BaseTest):
    """Default (ClickHouse-style parameterized-aggregate) renderings pinned."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_default_renderings(self):
        x = sqlalchemy.column('x')
        self.assertEqual('QUANTILE_TDIGEST(0.5)(x)', self._sql(sqlalchemy.func.quantile_tdigest(0.5, x)))
        self.assertEqual('QUANTILE_CONT(0.5)(x)', self._sql(sqlalchemy.func.quantile_cont(0.5, x)))
        self.assertEqual('QUANTILE_DISC(0.5)(x)', self._sql(sqlalchemy.func.quantile_disc(0.5, x)))
        self.assertEqual('QUANTILE_TDIGEST_WEIGHTED(0.5)(x, w)',
                         self._sql(sqlalchemy.func.quantile_tdigest_weighted(0.5, x, sqlalchemy.column('w'))))


class TestQuantilesDatabend(TestQuantiles, DatabendTest):
    pass


class TestQuantilesSnowflake(SnowflakeTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_quantile_tdigest_becomes_approx_percentile(self):
        # Snowflake's APPROX_PERCENTILE is itself t-digest-based; args reverse.
        self.assertEqual('APPROX_PERCENTILE(x, 0.5)',
                         self._sql(sqlalchemy.func.quantile_tdigest(0.5, sqlalchemy.column('x'))))

    def test_quantile_cont_within_group(self):
        self.assertEqual('PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x)',
                         self._sql(sqlalchemy.func.quantile_cont(0.5, sqlalchemy.column('x'))))

    def test_quantile_disc_within_group(self):
        self.assertEqual('PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY x)',
                         self._sql(sqlalchemy.func.quantile_disc(0.5, sqlalchemy.column('x'))))

    def test_quantile_tdigest_weighted_raises(self):
        # No weighted percentile aggregate on Snowflake — fail loud rather than
        # silently drop the weight.
        with self.assertRaises(sqlalchemy.exc.CompileError):
            self._sql(sqlalchemy.func.quantile_tdigest_weighted(0.5, sqlalchemy.column('x'), sqlalchemy.column('w')))


class TestMetricMultiplySnowflake(SnowflakeTest):
    def test_metric_multiply_raises(self):
        # The default's bare-NUMERIC squash is NUMBER(38, 0) on Snowflake, so
        # '1.5K' would round to 2 before the multiplier (→ 2000) — loud beats
        # silently wrong.
        expr = sqlalchemy.func.metric_multiply(sqlalchemy.column('t'))
        with self.assertRaises(sqlalchemy.exc.CompileError):
            expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})


class TestMetricMultiplyDatabend(DatabendTest):
    def test_literal_binds_reach_the_unit_patterns(self):
        """databend-sqlalchemy renders endswith()'s `'%' || unit` through a concat() that drops literal_binds."""
        expr = sqlalchemy.func.metric_multiply(sqlalchemy.column('t'))
        sql = str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))
        self.assertNotIn('%(', sql)
        self.assertIn("LIKE '%%K'", sql)


class TestSnowflakeDefaultOk(unittest.TestCase):
    """The parity harness keys known-gap skips on snowflake-variant absence;
    _SNOWFLAKE_DEFAULT_OK is the explicit per-function confirmation that the
    default rendering is valid Snowflake SQL."""

    def test_members_have_no_snowflake_variant(self):
        for cls in sf._SNOWFLAKE_DEFAULT_OK:
            with self.subTest(cls=cls.__name__):
                specs = cls._compiler_dispatcher.specs
                self.assertNotIn('snowflake', specs)

    def test_safe_extract_default_on_snowflake(self):
        eng = sqlalchemy.create_engine('snowflake://127.0.0.1/')
        c = sqlalchemy.column('d', eng.dialect.type_descriptor(sqlalchemy.types.DateTime))
        expr = sqlalchemy.func.extract('year', c)
        compiled = expr.compile(dialect=eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('EXTRACT(year FROM d)', str(compiled))

    def test_regexp_substr_default_on_snowflake(self):
        eng = sqlalchemy.create_engine('snowflake://127.0.0.1/')
        expr = sqlalchemy.func.regexp_substr('s', 'p')
        compiled = expr.compile(dialect=eng.dialect, compile_kwargs={"literal_binds": True})
        self.assertEqual("regexp_substr('s', 'p')", str(compiled))


class TestAlteryxDialectAdditions(StarrocksTest):
    """array_tail / array_to_string / string_agg / titlecase / median / any."""
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))


    def test_array_tail_becomes_array_slice(self):
        # Text To Columns overflow-to-last-field: array_to_string(array_tail(split(...), i), d)
        self.assertEqual("array_slice(split('a-b', '-'), 2)",
                         self._sql(sqlalchemy.func.array_tail(
                             sqlalchemy.func.split('a-b', '-'), 2)))

    def test_array_to_string_becomes_array_join(self):
        self.assertEqual("array_join(split('a-b', '-'), '-')",
                         self._sql(sqlalchemy.func.array_to_string(
                             sqlalchemy.func.split('a-b', '-'), '-')))

    def test_string_agg_becomes_group_concat_with_separator_clause(self):
        # Passing the delimiter as a second argument concatenates it onto every
        # value on StarRocks; it has to be a SEPARATOR clause.
        self.assertEqual("group_concat(c SEPARATOR '-')",
                         self._sql(sqlalchemy.func.string_agg(sqlalchemy.column('c'), '-')))

    def test_string_agg_without_separator(self):
        self.assertEqual('group_concat(c)',
                         self._sql(sqlalchemy.func.string_agg(sqlalchemy.column('c'))))

    def test_titlecase_becomes_initcap(self):
        self.assertEqual("initcap('a b')", self._sql(sqlalchemy.func.titlecase('a b')))

    def test_median_becomes_percentile_cont(self):
        # StarRocks has no median(); percentile_cont(col, 0.5) is the exact
        # equivalent and interpolates the two middle values on an even count,
        # matching Alteryx's Median and Databend's median().
        self.assertEqual('percentile_cont(c, 0.5)',
                         self._sql(sqlalchemy.func.median(sqlalchemy.column('c'))))

    def test_mode_becomes_approx_top_k(self):
        # StarRocks has no mode(); approx_top_k is the single-expression stand-in.
        # k=2 + the IS NOT NULL filter drops the NULL item approx_top_k counts
        # (Databend/Alteryx ignore nulls); counter_num=100000 keeps the counts
        # exact for any group with fewer than 100000 distinct values. Rendered
        # by hand so literal_binds leaves no bind placeholders (view DDL).
        self.assertEqual(
            'array_filter(array_map(sr_mode_e -> sr_mode_e.item, '
            'approx_top_k(c, 2, 100000)), sr_mode_i -> sr_mode_i IS NOT NULL)[1]',
            self._sql(sqlalchemy.func.mode(sqlalchemy.column('c'))))

    def test_mode_within_group_form_raises_on_starrocks(self):
        # The ordered-set spelling arrives with no clauses -- nothing to count.
        with self.assertRaises(CompileError):
            self._sql(sqlalchemy.func.mode().within_group(sqlalchemy.column('c')))

    def test_any_becomes_any_value(self):
        self.assertEqual('any_value(c)', self._sql(sqlalchemy.func.any(sqlalchemy.column('c'))))

    def test_string_cast_renders_string_not_char(self):
        # StarRocks inherits MySQL's CAST rules (string types -> CHAR), but CHAR
        # maxes at 255 so CHAR(4000) is rejected by the strict INSERT ... UNION
        # type check against a STRING/varchar column. Render string casts as STRING.
        from plaidcloud.rpc.type_conversion import sqlalchemy_from_dtype
        self.assertEqual('CAST(x AS STRING)',
                         self._sql(sqlalchemy.cast(sqlalchemy.column('x'),
                                                   sqlalchemy_from_dtype('String'))))
        self.assertEqual('CAST(NULL AS STRING)',
                         self._sql(sqlalchemy.cast(sqlalchemy.null(),
                                                   sqlalchemy_from_dtype('String'))))

    def test_non_string_casts_are_unchanged(self):
        # Only string-target casts are rewritten; numeric/decimal casts keep the
        # MySQL-inherited rendering.
        self.assertEqual('CAST(n AS SIGNED INTEGER)',
                         self._sql(sqlalchemy.cast(sqlalchemy.column('n'), sqlalchemy.Integer())))
        self.assertEqual('CAST(d AS DECIMAL(38, 10))',
                         self._sql(sqlalchemy.cast(sqlalchemy.column('d'), sqlalchemy.Numeric(38, 10))))

    def test_fixed_char_and_uuid_casts_are_unchanged(self):
        # A fixed CHAR is ≤255 and valid on StarRocks; the uuid type (GUIDHyphens)
        # is a CHAR(36) decorator. Neither is rewritten to STRING.
        from plaidcloud.rpc.database import GUIDHyphens
        self.assertIn('CHAR', self._sql(sqlalchemy.cast(sqlalchemy.column('u'), GUIDHyphens())))
        self.assertNotIn('STRING', self._sql(sqlalchemy.cast(sqlalchemy.column('c'),
                                                             sqlalchemy.CHAR(36))))


class TestStringCastOtherDialects(DatabendTest):
    """The STRING cast rewrite is StarRocks-only; other dialects are untouched."""
    def test_databend_string_cast_unchanged(self):
        from plaidcloud.rpc.type_conversion import sqlalchemy_from_dtype
        rendered = str(sqlalchemy.cast(sqlalchemy.column('x'), sqlalchemy_from_dtype('String'))
                       .compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))
        self.assertNotIn('AS STRING', rendered)


class TestAlteryxDialectAdditionsDatabend(DatabendTest):
    """Default/Databend path -- notably titlecase, which Databend has no builtin for
    and so renders by marking word starts and casing each one."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_titlecase_renders_by_words_on_databend(self):
        # Databend has no initcap under any alias. Verified against a live server:
        # 'o''brien-smith 3rd' -> "O'Brien-Smith 3rd", matching StarRocks.
        self.assertEqual(
            "array_to_string(array_transform(split(regexp_replace('a b', "
            r"'([\\p{L}\\p{N}]+)', concat(char(1), '$1')), char(1)), "
            "tc_word -> concat(upper(substr(tc_word, 1, 1)), "
            "lower(substr(tc_word, 2)))), '')",
            self._sql(sqlalchemy.func.titlecase('a b')))

    def test_titlecase_rejects_a_second_argument(self):
        # A stray clause would land inside regexp_replace's argument list and fail
        # out at the warehouse rather than here.
        with self.assertRaises(CompileError):
            self._sql(sqlalchemy.func.titlecase('a b', 'x'))

    def test_string_agg_without_separator_databend(self):
        # Default/Databend path is a pure passthrough to the native string_agg.
        self.assertEqual('string_agg(c)',
                         self._sql(sqlalchemy.func.string_agg(sqlalchemy.column('c'))))

    def test_mode_renders_native_on_databend(self):
        # Databend has a native mode() aggregate; attaching a StarRocks-only
        # compiler leaves the Databend/default rendering byte-identical.
        self.assertEqual('mode(c)',
                         self._sql(sqlalchemy.func.mode(sqlalchemy.column('c'))))

    def test_median_renders_native_on_databend(self):
        # The StarRocks percentile_cont rewrite must not leak into Databend,
        # which has a native median().
        self.assertEqual('median(c)',
                         self._sql(sqlalchemy.func.median(sqlalchemy.column('c'))))

    def test_mode_within_group_renders_native_on_databend(self):
        # The StarRocks arity guard is StarRocks-only: the ordered-set form still
        # compiles unchanged everywhere else.
        self.assertEqual('mode() WITHIN GROUP (ORDER BY c)',
                         self._sql(sqlalchemy.func.mode().within_group(sqlalchemy.column('c'))))

    def test_array_tail_renders_slice_on_databend(self):
        self.assertEqual("slice(split('a-b', '-'), 2)",
                         self._sql(sqlalchemy.func.array_tail(sqlalchemy.func.split('a-b', '-'), 2)))



class TestAnyValueDialectContract(unittest.TestCase):
    """any() (Alteryx Summarize First/Last) must reach every warehouse in a spelling
    it can run. Databend is the only target with a native any(); everywhere else the
    aggregate is any_value(). Snowflake has no ANY aggregate and DuckDB -- the
    isolation harness engine -- raises a parser error on any(), so a missing override
    is a run-time failure at the customer, not a compile-time one here. This locks the
    spelling per dialect so a regression fails by name.

    The DuckDB and Databricks drivers are not pip-installed in this image (only
    databend/snowflake/starrocks are, though Databricks is in REQUIRED_DIALECTS), so
    their spelling is checked by spoofing DefaultDialect.name, which is exactly the
    key @compiles(fn, '<dialect>') dispatches on -- a real engine reaches the same
    string match. DuckDB's real spelling is additionally proven by execution in the
    plaid isolation harness (sc-24413)."""

    def _spell(self, dialect_name):
        d = DefaultDialect()
        d.name = dialect_name
        expr = sqlalchemy.func.any(sqlalchemy.column('c'))
        return str(expr.compile(dialect=d, compile_kwargs={"literal_binds": True}))

    def test_databend_keeps_native_any(self):
        self.assertEqual('any(c)', self._spell('databend'))

    def test_starrocks_is_any_value(self):
        self.assertEqual('any_value(c)', self._spell('starrocks'))

    def test_snowflake_is_any_value(self):
        self.assertEqual('any_value(c)', self._spell('snowflake'))

    def test_databricks_is_any_value(self):
        self.assertEqual('any_value(c)', self._spell('databricks'))

    def test_duckdb_is_any_value(self):
        self.assertEqual('any_value(c)', self._spell('duckdb'))


class TestTitlecaseUnspecializedDialect(unittest.TestCase):
    """Every warehouse PlaidCloud targets has a titlecase render; the bare default
    must still fail loud everywhere else, so a fifth dialect cannot reach a customer
    on a rendering that was never checked against it."""

    def test_raises_on_a_dialect_without_a_specialization(self):
        import sqlalchemy
        import sqlalchemy.exc
        from sqlalchemy.dialects import postgresql
        with self.assertRaises(sqlalchemy.exc.CompileError):
            str(sqlalchemy.func.titlecase('a b').compile(
                dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))


def _starrocks_initcap(value):
    """StarRocks initcap_impl: any non-alphanumeric resets the word flag."""
    out, word_start = [], True
    for char in value:
        out.append((char.upper() if word_start else char.lower()) if char.isalnum() else char)
        word_start = not char.isalnum()
    return ''.join(out)


class TestTitlecaseDialectContract(unittest.TestCase):
    """titlecase must reach every warehouse in a spelling it can run *and* agree on.

    StarRocks' initcap is the reference: a word is a run of alphanumerics and every
    other character delimits, so `o'brien` titles to `O'Brien`. Snowflake's initcap
    only matches once handed the delimiters explicitly -- its default set omits the
    apostrophe. Databricks' initcap splits on whitespace alone, which is why it is
    rendered by hand rather than called: it would disagree silently.

    Spoofing DefaultDialect.name is exactly the key @compiles(fn, '<dialect>')
    dispatches on, so a real engine reaches the same match. The Databend and DuckDB
    renders were additionally executed -- Databend against a live 1.2.790 server,
    DuckDB by test_matches_starrocks_semantics below.
    """

    def _spell(self, dialect_name):
        d = DefaultDialect()
        d.name = dialect_name
        return str(sqlalchemy.func.titlecase(sqlalchemy.column('c'))
                   .compile(dialect=d, compile_kwargs={"literal_binds": True}))

    def test_starrocks_is_native_initcap(self):
        self.assertEqual('initcap(c)', self._spell('starrocks'))

    def test_snowflake_passes_delimiters_explicitly(self):
        # Without the second argument Snowflake returns O'brien for o'brien. The
        # backslash is doubled and the apostrophe escaped for a Snowflake literal.
        rendered = self._spell('snowflake')
        self.assertTrue(rendered.startswith('initcap(c, '), rendered)
        for delimiter in ("''", '`', '=', '\\\\', '\\t'):
            self.assertIn(delimiter, rendered)

    def test_databricks_does_not_call_its_own_initcap(self):
        # Spark's initcap is whitespace-delimited; calling it would be a silently
        # wrong answer rather than a loud failure.
        rendered = self._spell('databricks')
        self.assertNotIn('initcap', rendered)
        self.assertTrue(rendered.startswith('array_join(transform(split('), rendered)

    def test_databend_and_databricks_differ_only_in_function_names(self):
        # One construction, two vocabularies -- so the two cannot drift apart.
        self.assertEqual(
            self._spell('databend'),
            self._spell('databricks')
            .replace('array_join(', 'array_to_string(', 1)
            .replace('transform(split(', 'array_transform(split(', 1))

    def test_duckdb_needs_the_global_flag_and_a_backslash_backreference(self):
        # DuckDB replaces only the first match without 'g', and spells the capture
        # \1 rather than $1; either slip title-cases the first word alone.
        rendered = self._spell('duckdb')
        self.assertIn(", 'g')", rendered)
        self.assertIn(r"'\1'", rendered)
        # DuckDB 2.0 rejects the `x -> expr` arrow; the Python-style lambda parses on every DuckDB since 1.3.
        self.assertIn('lambda tc_word: ', rendered)
        self.assertNotIn('->', rendered)

    @unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
    def test_matches_starrocks_semantics(self):
        """Execute the DuckDB render and compare against StarRocks' algorithm.

        The only target whose engine is importable here, so the only place the
        rendered SQL can be run rather than merely matched. The same expected
        values were confirmed against a live Databend.
        """
        import duckdb
        con = duckdb.connect()
        for value in ("john van  der berg", "o'brien-smith 3rd", 'café ñino',
                      'MIXED cAsE', '', '*~~//*~~//male'):
            d = DefaultDialect()
            d.name = 'duckdb'
            sql = str(sqlalchemy.func.titlecase(sqlalchemy.literal(value))
                      .compile(dialect=d, compile_kwargs={"literal_binds": True}))
            with self.subTest(value=value):
                self.assertEqual(_starrocks_initcap(value),
                                 con.execute(f'select {sql}').fetchone()[0])


class TestStarrocksUnterminatedLiteral(unittest.TestCase):
    def test_unterminated_quote_raises_rather_than_dropping_the_tail(self):
        with self.assertRaises(CompileError):
            sf.postgres_to_starrocks_date_format('YYYY-MM-DD"oops HH24:MI:SS')


# ---------------------------------------------------------------------------
# sc-30376: close the StarRocks @compiles gap
# ---------------------------------------------------------------------------
# Each class below either had NO 'starrocks' @compiles variant at all (fell
# through to a default that reaches a nonexistent function or a wrong value,
# e.g. sql_strpos, safe_unix_to_timestamp, safe_extract's dow/week/doy, the
# trim family's multi-char chars form) or is explicitly refused because a
# candidate mapping was found to disagree with Databend on real values (e.g.
# quantile_disc's even-count tie-break). Expected strings were confirmed
# against a live StarRocks warehouse (paul-dev), not read off documentation.


class TestStrposStarrocks(StarrocksTest):
    def test_strpos_becomes_locate(self):
        expr = sqlalchemy.func.strpos('haystack', 'lo')
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual('locate(%(strpos_1)s, %(strpos_2)s)', str(compiled))
        self.assertEqual('lo', compiled.params['strpos_1'])
        self.assertEqual('haystack', compiled.params['strpos_2'])


class TestSafeUnixToTimestampStarrocks(StarrocksTest):
    def test_becomes_from_unixtime_pinned_to_utc(self):
        # Bare FROM_UNIXTIME resolves in the SESSION time zone, not UTC, so a
        # non-UTC session silently shifts the result -- verified live (paul-dev
        # StarRocks, SET_VAR(time_zone='America/New_York')):
        # FROM_UNIXTIME(1767620730) = '2026-01-05 08:45:30' there, vs
        # '2026-01-05 13:45:30' under the default UTC session -- a 5-hour
        # drift with no change to the input. CONVERT_TZ(..., @@session.
        # time_zone, 'UTC') pins the result to UTC under both sessions
        # (re-verified live under the New York session: stays '13:45:30'),
        # matching Databend's to_timestamp(int), which is always UTC.
        expr = sqlalchemy.func.unix_to_timestamp(1767620730)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        self.assertEqual(
            "convert_tz(from_unixtime(CAST(%(unix_to_timestamp_1)s AS SIGNED INTEGER)), @@session.time_zone, 'UTC')",
            str(compiled))
        self.assertEqual(1767620730, compiled.params['unix_to_timestamp_1'])


class TestSafeExtractStarrocks(StarrocksTest):
    def _sql(self, field):
        ts = sqlalchemy.column('ts', sqlalchemy.DateTime)
        expr = sqlalchemy.func.extract(field, ts)
        compiled = expr.compile(dialect=self.eng.dialect, compile_kwargs={"render_postcompile": True})
        return str(compiled), compiled.params

    def test_common_fields_stay_plain_extract(self):
        # year/quarter/month/day/hour/minute/second are plain EXTRACT() on
        # both StarRocks and Databend -- no dialect-specific rendering needed.
        sql, params = self._sql('year')
        self.assertEqual('EXTRACT(year FROM ts)', sql)
        self.assertEqual({}, params)

    def test_week_uses_iso_mode(self):
        # WEEK's default mode (0, Sunday-first) is one off from Databend's
        # ISO week -- mode 3 is required to match.
        sql, params = self._sql('week')
        self.assertEqual('week(ts, %(week_1)s)', sql)
        self.assertEqual(3, params['week_1'])

    def test_dow_matches_databends_sunday_zero_convention(self):
        # DAYOFWEEK() is documented 1(Sun)-7(Sat); Databend's EXTRACT(dow) is
        # documented 0(Sun)-6(Sat) -- DAYOFWEEK()-1 converts one convention to
        # the other by the two functions' own documented contracts.
        sql, params = self._sql('dow')
        self.assertEqual('dayofweek(ts) - %(dayofweek_1)s', sql)
        self.assertEqual(1, params['dayofweek_1'])

    def test_dow_formula_matches_databend_across_a_full_week_including_sunday(self):
        # A compile-only test can't execute SQL, so this pins the FORMULA
        # against the actual live-measured truth table (paul-dev StarRocks 3
        # vs a Databend tenant, both queried for 2026-01-04 (Sun) ..
        # 2026-01-10 (Sat)) rather than trusting the documented contracts
        # alone -- the whole point of this story is not trusting docs. Sunday
        # is the one day a Mon=1..Sun=7 convention (StarRocks also has
        # to_day_of_week, NOT used here) would disagree with DAYOFWEEK()-1 on,
        # and it's covered explicitly.
        databend_dow_live = {
            '2026-01-04': 0,  # Sunday
            '2026-01-05': 1,  # Monday
            '2026-01-06': 2,  # Tuesday
            '2026-01-07': 3,  # Wednesday
            '2026-01-08': 4,  # Thursday
            '2026-01-09': 5,  # Friday
            '2026-01-10': 6,  # Saturday
        }
        starrocks_dayofweek_live = {
            '2026-01-04': 1,
            '2026-01-05': 2,
            '2026-01-06': 3,
            '2026-01-07': 4,
            '2026-01-08': 5,
            '2026-01-09': 6,
            '2026-01-10': 7,
        }
        for date_str, expected in databend_dow_live.items():
            with self.subTest(date=date_str):
                self.assertEqual(expected, starrocks_dayofweek_live[date_str] - 1)
        # Cross-check both tables against Python's own calendar, independent
        # of either live measurement: datetime.weekday() is Mon=0..Sun=6.
        for date_str in databend_dow_live:
            with self.subTest(date=date_str):
                py_weekday = datetime.datetime.strptime(date_str, '%Y-%m-%d').weekday()
                self.assertEqual(databend_dow_live[date_str], (py_weekday + 1) % 7)

    def test_doy_becomes_dayofyear(self):
        sql, params = self._sql('doy')
        self.assertEqual('dayofyear(ts)', sql)

    def test_epoch_has_no_verified_equivalent(self):
        # StarRocks has no epoch(<datetime>) function (verified live) and the
        # generic EXTRACT(epoch FROM ...) MySQLCompiler renders reaches it
        # directly -- fail loud instead of emitting SQL StarRocks will reject.
        with self.assertRaises(CompileError):
            self._sql('epoch')

    def test_epoch_second_has_no_verified_equivalent(self):
        with self.assertRaises(CompileError):
            self._sql('epoch_second')

    def test_unsupported_fields_are_enumerated_for_static_discovery(self):
        # Not just an `else: raise` -- a static scan (the epic's Tier-3
        # compatibility derivation, plan §6) needs these importable.
        self.assertEqual(
            {'epoch', 'epoch_second'},
            set(sf.SAFE_EXTRACT_STARROCKS_UNSUPPORTED_FIELDS))


class TestTrimFamilyCharsStarrocks(StarrocksTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_ltrim_no_chars_stays_bare(self):
        # StarRocks' bare LTRIM(str) is whitespace-only, matching the default.
        self.assertEqual('ltrim(CAST(c AS STRING))', self._sql(sqlalchemy.func.ltrim(sqlalchemy.column('c'))))

    def test_ltrim_chars_strips_the_literal_prefix_not_a_character_set(self):
        # StarRocks' 2-arg LTRIM(str, chars) strips a CHARACTER SET (verified
        # live: LTRIM('454312', '54') -> '312', stripping any leading '5' or
        # '4'), but Databend's TRIM(LEADING chars FROM str) strips the
        # literal repeated substring, unchanged here since '454312' doesn't
        # start with "54". An anchored REGEXP_REPLACE reproduces that.
        self.assertEqual(
            "regexp_replace(CAST(c AS STRING), '^(54)+', '')",
            self._sql(sqlalchemy.func.ltrim(sqlalchemy.column('c'), '54')))

    def test_rtrim_chars_anchors_at_the_end(self):
        self.assertEqual(
            "regexp_replace(CAST(c AS STRING), '(0)+$', '')",
            self._sql(sqlalchemy.func.rtrim(sqlalchemy.column('c'), '0')))

    def test_trim_chars_strips_both_ends_in_two_passes(self):
        # A single alternated pattern only strips whichever anchor matches
        # first scanning left-to-right (verified live: '^(0)+|(0)+$' against
        # '0012300' stripped only the leading zeros) -- two passes instead.
        self.assertEqual(
            "regexp_replace(regexp_replace(CAST(c AS STRING), '^(0)+', ''), '(0)+$', '')",
            self._sql(sqlalchemy.func.trim(sqlalchemy.column('c'), '0')))

    def test_chars_are_regex_escaped(self):
        # A regex metacharacter in the chars argument must be escaped, or it
        # changes what gets stripped instead of raising or misbehaving.
        self.assertEqual(
            "regexp_replace(CAST(c AS STRING), '^(\\\\.)+', '')",
            self._sql(sqlalchemy.func.ltrim(sqlalchemy.column('c'), '.')))

    def test_more_than_one_extra_argument_is_refused(self):
        with self.assertRaises(CompileError):
            self._sql(sqlalchemy.func.ltrim(sqlalchemy.column('c'), '0', 'extra'))


class TestMetricMultiplyStarrocks(StarrocksTest):
    def test_has_no_verified_variant(self):
        # Bare CAST(x AS DECIMAL) rounds to scale 0 on StarRocks regardless
        # of precision (verified live: CAST(1.5 AS DECIMAL) = 2, CAST(2.5 AS
        # DECIMAL) = 3), so the default rendering would round '1.5K' to 2
        # before the multiplier applies (-> 2000, not 1500) -- confirmed end
        # to end live: CAST(CAST('1.5' AS DECIMAL) * 1000 AS CHAR) = '2000'.
        # Same defect the Snowflake variant already refuses.
        with self.assertRaises(CompileError):
            sf.sql_metric_multiply(sqlalchemy.column('c')).compile(dialect=self.eng.dialect)


class TestQuantileStarrocks(StarrocksTest):
    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_quantile_cont_becomes_percentile_cont(self):
        # Verified live against a matching Databend fixture, including the
        # even-count interpolated-midpoint case (StarRocks and Databend agree).
        self.assertEqual('percentile_cont(c, 0.5)', self._sql(sf.quantile_cont(0.5, sqlalchemy.column('c'))))

    def test_quantile_disc_has_no_verified_variant(self):
        # PERCENTILE_DISC disagrees with Databend's QUANTILE_DISC on an
        # even-count exact-half tie: quantile_disc(0.5) over [1,2,3,4] on
        # Databend = 2 (lower middle); percentile_disc(x, 0.5) over the same
        # rows on StarRocks = 3 (upper middle) -- verified live. Odd-count
        # fixtures have no tie and matched on both, which is what makes this
        # easy to miss without checking an even-sized group.
        with self.assertRaises(CompileError):
            self._sql(sf.quantile_disc(0.5, sqlalchemy.column('c')))

    def test_quantile_tdigest_has_no_verified_variant(self):
        # PERCENTILE_APPROX is an approximate quantile like QUANTILE_TDIGEST,
        # but StarRocks' docs don't say which sketch algorithm backs it
        # (unlike Snowflake's APPROX_PERCENTILE, documented as t-digest-based)
        # -- two different approximate algorithms are not guaranteed to agree.
        with self.assertRaises(CompileError):
            self._sql(sf.quantile_tdigest(0.5, sqlalchemy.column('c')))

    def test_quantile_tdigest_weighted_has_no_verified_variant(self):
        with self.assertRaises(CompileError):
            self._sql(sf.quantile_tdigest_weighted(0.5, sqlalchemy.column('c'), sqlalchemy.column('w')))


class TestStarrocksUnsupportedRegistry(unittest.TestCase):
    """_STARROCKS_UNSUPPORTED is the importable, machine-readable interface
    the epic's Tier-3 compatibility derivation reads (plan §6) -- keep it
    honest: every member's 'starrocks' @compiles variant must actually raise
    CompileError with the recorded message, and this story's four whole-class
    refusals must all be present (the geom starrocks_unsupported=... members
    are covered by TestGeomFunctionsStarrocks elsewhere in this file)."""

    def test_this_storys_refusals_are_registered(self):
        for cls in (sf.sql_metric_multiply, sf.quantile_disc, sf.quantile_tdigest, sf.quantile_tdigest_weighted):
            with self.subTest(cls=cls.__name__):
                self.assertIn(cls, sf._STARROCKS_UNSUPPORTED)

    def test_every_member_actually_raises_the_recorded_message(self):
        dialect = sqlalchemy.dialects.registry.load('starrocks')()
        args_by_class = {
            sf.sql_metric_multiply: (sqlalchemy.column('c'),),
            sf.quantile_disc: (0.5, sqlalchemy.column('c')),
            sf.quantile_tdigest: (0.5, sqlalchemy.column('c')),
            sf.quantile_tdigest_weighted: (0.5, sqlalchemy.column('c'), sqlalchemy.column('w')),
        }
        for cls, args in args_by_class.items():
            with self.subTest(cls=cls.__name__):
                msg = sf._STARROCKS_UNSUPPORTED[cls]
                with self.assertRaises(CompileError) as ctx:
                    cls(*args).compile(dialect=dialect)
                self.assertIn(msg, str(ctx.exception))


class TestSqlIntegerizeRoundStarrocksBoundary(StarrocksTest):
    """Pins the two engines' overflow ceilings for sql_integerize_round,
    which shares _squash_to_numeric's bare-CAST-to-scale-0 rendering with
    sql_metric_multiply (unsupported above) but is safe here -- see the
    _STARROCKS_DEFAULT_OK docstring. Compile-only (this file executes no SQL
    live), so this pins the RENDERED SHAPE; the boundary numbers themselves
    are cited from a live probe (paul-dev StarRocks, a Databend tenant) in
    the sqlalchemy_functions.py docstring next to sql_integerize_round's
    _STARROCKS_DEFAULT_OK entry -- verified there:
      StarRocks bare CAST(x AS DECIMAL): 19-digit values succeed, 20-digit
        values return NULL (CAST('1234567890123456789' AS DECIMAL) succeeds;
        CAST('12345678901234567890' AS DECIMAL) is NULL).
      Databend's OWN CAST(..., Integer) step maps to Int32 and hard-errors
        above ~10 digits (CAST(CAST('123456789012345.4' AS NUMERIC) AS
        INTEGER) raises "decimal cast to int overflow ... to_int32(...)").
      So Databend's ceiling is always the lower one hit first: nothing that
      succeeds on Databend (< ~2.1e9) can overflow on StarRocks (< ~1e19).
    """

    def test_compiles_to_the_bare_cast_chain_with_no_starrocks_override(self):
        # No 'starrocks' @compiles variant is registered for this class at
        # all -- the default IS what runs, on every dialect including
        # StarRocks, which is the entire premise the boundary comment above
        # depends on.
        cls = sf.sql_integerize_round
        disp = cls.__dict__.get('_compiler_dispatcher')
        specs = disp.specs if disp else {}
        self.assertNotIn('starrocks', specs)
        expr = cls(sqlalchemy.column('c'))
        compiled = str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))
        self.assertIn('CAST(', compiled)
        self.assertIn('AS SIGNED', compiled)


class TestStarrocksDefaultOkSweepMembership(unittest.TestCase):
    """Every class in _STARROCKS_DEFAULT_OK must actually compile clean on
    StarRocks with no explicit 'starrocks' @compiles variant -- membership
    documents "verified", not "untested"."""

    def test_every_member_compiles_without_a_starrocks_variant(self):
        dialect = sqlalchemy.dialects.registry.load('starrocks')()
        args_by_class = {
            sf.avg: (sqlalchemy.column('n'),),
            sf.variance: (sqlalchemy.column('n'),),
            sf.import_col: (sqlalchemy.column('s'), 'numeric', '', False),
            sf.safe_round: (sqlalchemy.column('n'), 2),
            sf.safe_upper: (sqlalchemy.column('s'),),
            sf.safe_lower: (sqlalchemy.column('s'),),
            sf.sql_set_null: (sqlalchemy.column('s'), 'x', 'y'),
            sf.sql_slice_string: (sqlalchemy.column('s'), 0, 3),
            sf.sql_zfill: (sqlalchemy.column('s'), 5),
            sf.sql_integerize_round: (sqlalchemy.column('s'),),
            sf.round_half_even: (sqlalchemy.column('n'), 2),
            sf.natural_sort_key: (sqlalchemy.column('s'),),
            sf.starts_with: (sqlalchemy.column('s'), 'a'),
            sf.ends_with: (sqlalchemy.column('s'), 'a'),
            sf.date_format: (sqlalchemy.column('d'), '%Y-%m-%d'),
            sf.regexp_extract: (sqlalchemy.column('s'), 'p', 1),
            sf.json_pretty: (sqlalchemy.func.parse_json(sqlalchemy.column('s')),),
        }
        self.assertEqual(set(args_by_class), sf._STARROCKS_DEFAULT_OK)
        for cls, args in args_by_class.items():
            with self.subTest(cls=cls.__name__):
                disp = cls.__dict__.get('_compiler_dispatcher')
                specs = disp.specs if disp else {}
                self.assertNotIn('starrocks', specs, f'{cls.__name__} has a starrocks variant; drop it from _STARROCKS_DEFAULT_OK')
                cls(*args).compile(dialect=dialect)  # must not raise


# ---------------------------------------------------------------------------
# sc-30364: the vector_distance contract, Tier 1 (compile conformance)
# ---------------------------------------------------------------------------
# What this tier is and is not: a regression net over the string the author
# wrote, not a correctness proof. It cannot falsify a formula that was wrong
# when written -- only Tier 2 (test_vector_distance_conformance.py, executed
# against a real StarRocks warehouse) can. So there are deliberately NO
# entries here for dialects that are not shipping: a permanently green badge
# over unverified formulas is worse than no badge.

class TestVectorDistanceStarrocks(StarrocksTest):
    COSINE = 'CASE WHEN ((1 - cosine_similarity(a, b)) BETWEEN -1e+300 AND 1e+300) THEN (1 - cosine_similarity(a, b)) END'
    L2 = 'CASE WHEN (sqrt(l2_distance(a, b)) BETWEEN -1e+300 AND 1e+300) THEN sqrt(l2_distance(a, b)) END'

    def _sql(self, metric):
        expr = sqlalchemy.func.vector_distance(metric, sqlalchemy.column('a'), sqlalchemy.column('b'))
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_cosine_is_one_minus_similarity(self):
        self.assertEqual(self.COSINE, self._sql('cosine'))

    def test_the_cosine_group_survives_enclosing_arithmetic(self):
        # The grouping is the whole point: SQLAlchemy sees the outer element as a
        # Function (maximum precedence) and, un-grouped, declines to parenthesize, so
        # the subtraction mis-associates inside any enclosing expression. Measured live
        # on StarRocks 4.1.3 with the un-grouped rendering: `vd * 2` returned -0.94926
        # where 0.050736 is correct, and the `1 - vd` similarity round trip returned
        # -0.97463 -- the sign flipped. That is this story's own defect class (thresholds
        # and displayed scores wrong while ranking survives), so pin the composition
        # rather than only the bare string.
        vd = sqlalchemy.func.vector_distance('cosine', sqlalchemy.column('a'), sqlalchemy.column('b'))
        inner = self.COSINE
        for label, expr, expected in (
            ('scaled', vd * 2, f'{inner} * 2'),
            ('similarity round trip', 1 - vd, f'1 - {inner}'),
            ('negated', -vd, f'-{inner}'),
            ('halved', vd / 2, f'{inner} / 2'),
            ('squared', vd * vd, f'{inner} * {inner}'),
        ):
            with self.subTest(composition=label):
                self.assertEqual(expected, str(expr.compile(
                    dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))

    def test_l2_needs_no_group_being_a_bare_call(self):
        vd = sqlalchemy.func.vector_distance('l2', sqlalchemy.column('a'), sqlalchemy.column('b'))
        self.assertEqual(self.L2 + ' * 2', str((vd * 2).compile(
            dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))

    def test_l2_wraps_starrocks_squared_distance_in_sqrt(self):
        # StarRocks' l2_distance returns SQUARED L2 under a name that says
        # distance -- measured live on 4.1.3 (sc-30350): l2_distance([1,2,3],
        # [4,5,6]) = 27, not 5.196152, while Databend's same-named function
        # returns the true distance. Dropping the sqrt() would keep every
        # ranking test passing and silently break every threshold. This is ONE pin --
        # a string assertion on today's output. The semantic pin is Tier 2's
        # test_squared_l2_is_caught plus the live diff, which is the only thing that
        # can tell a distance from its square.
        self.assertEqual(self.L2, self._sql('l2'))

    def test_non_finite_distance_maps_to_null_not_a_sentinel(self):
        # float32 accumulator overflow returns nan (cosine) / inf (l2) on 4.1.3 where
        # the cross-engine contract says NULL. StarRocks has no is_nan/is_inf, so the
        # finite test is BETWEEN (false for nan and inf) with no ELSE, hence NULL. No
        # sentinel value may stand in for it.
        for metric, distance in (
            ('cosine', '(1 - cosine_similarity(a, b))'),
            ('l2', 'sqrt(l2_distance(a, b))'),
        ):
            with self.subTest(metric=metric):
                self.assertEqual(
                    f'CASE WHEN ({distance} BETWEEN -1e+300 AND 1e+300) THEN {distance} END',
                    self._sql(metric))
                sql = self._sql(metric).upper()
                for masker in ('COALESCE', 'IFNULL', 'ISNULL(', 'NVL', 'ELSE'):
                    self.assertNotIn(masker, sql)

    def test_an_unknown_metric_is_refused_by_name(self):
        with self.assertRaises(CompileError) as ctx:
            self._sql('inner_product')
        self.assertIn('inner_product', str(ctx.exception))

    def test_metrics_are_cosine_and_l2_only(self):
        self.assertEqual(('cosine', 'l2'), sf.VECTOR_DISTANCE_METRICS)


class TestVectorDistanceRefusesOtherDialects(unittest.TestCase):
    """StarRocks, Snowflake and Databricks are wired (epic 30343 D3, sc-30898, sc-30921).
    Every other dialect must refuse
    by name rather than emit an unverified formula -- including 'default', which
    is what a bare str(query) compiles against.

    CompileError, not the UnsupportedDtype that PlaidVector.load_dialect_impl
    raises for the column type: this is a compile failure of an expression, the
    established shape for "this dialect cannot do this" in this module
    (compile_import_cast_snowflake's interval branch), and callers already
    handle CompileError from a dozen sites here.

    (An earlier version of this docstring claimed NotImplementedError would have
    been coverage-excluded. It would not: this repo's [tool.coverage.report] has
    no exclude_lines at all. PlaidGeometry's refusal went unpinned because of a
    class-level `# pragma: no cover - requires databend` in plaid-rpc, which is a
    different mechanism in a different repo. The choice above stands on
    module-idiom grounds alone.)"""

    def _refusal(self, dialect_name):
        d = DefaultDialect()
        d.name = dialect_name
        expr = sqlalchemy.func.vector_distance('cosine', sqlalchemy.column('a'), sqlalchemy.column('b'))
        with self.assertRaises(CompileError) as ctx:
            str(expr.compile(dialect=d))
        return str(ctx.exception)

    def test_every_other_dialect_names_itself_in_the_refusal(self):
        # 'snowflake' and 'databricks' are deliberately absent: each has its own variant
        # (sc-30898, sc-30921). A DefaultDialect with its `name` set to one of them
        # dispatches to that variant, so leaving it here would pin the opposite of what
        # ships.
        for dialect_name in ('databend', 'duckdb', 'greenplum', 'default'):
            with self.subTest(dialect=dialect_name):
                self.assertIn(repr(dialect_name), self._refusal(dialect_name))

    def test_the_refusal_says_why(self):
        self.assertIn('StarRocks, Snowflake and Databricks only', self._refusal('databend'))


class TestVectorDistanceSnowflake(SnowflakeTest):
    """sc-30898. Tier 1 only: these pin the string this author wrote against
    Snowflake's published function reference. They cannot tell a distance from its
    square -- only Tier 2, run against a live Snowflake account, can, and there is no
    Snowflake connection on any tenant yet
    (test_vector_distance_conformance.SnowflakeVectorDistanceConformance)."""

    def _sql(self, metric):
        expr = sqlalchemy.func.vector_distance(metric, sqlalchemy.column('a'), sqlalchemy.column('b'))
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_cosine_is_one_minus_snowflakes_similarity(self):
        self.assertEqual('(1 - vector_cosine_similarity(a, b))', self._sql('cosine'))

    def test_the_cosine_group_survives_enclosing_arithmetic(self):
        vd = sqlalchemy.func.vector_distance('cosine', sqlalchemy.column('a'), sqlalchemy.column('b'))
        inner = '(1 - vector_cosine_similarity(a, b))'
        for label, expr, expected in (
            ('scaled', vd * 2, f'{inner} * 2'),
            ('similarity round trip', 1 - vd, f'1 - {inner}'),
            ('negated', -vd, f'-{inner}'),
        ):
            with self.subTest(composition=label):
                self.assertEqual(expected, str(expr.compile(
                    dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))

    def test_l2_is_not_wrapped_in_sqrt(self):
        # The mirror of the StarRocks pin, and the reason the two branches cannot share
        # a rendering: VECTOR_L2_DISTANCE is already a true Euclidean distance, so a
        # sqrt() here would make every threshold wrong by a square root while leaving
        # every ranking test green.
        self.assertEqual('vector_l2_distance(a, b)', self._sql('l2'))
        self.assertNotIn('sqrt', self._sql('l2'))


class TestVectorDistanceDatabricks(DatabricksTest):
    """sc-30921. Tier 1 only: these pin the string this author wrote against the
    Databricks SQL function reference. They cannot tell a distance from its square --
    only Tier 2, run against a live Databricks warehouse, can, and there is none:
    `databricks-test` on paul-dev answers `auth_failed` and no tenant runs a Databricks
    lakehouse (test_vector_distance_conformance.TestDatabricksVectorDistanceLive)."""

    def _sql(self, metric):
        expr = sqlalchemy.func.vector_distance(metric, sqlalchemy.column('a'), sqlalchemy.column('b'))
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={"literal_binds": True}))

    def test_cosine_is_one_minus_databricks_own_similarity(self):
        self.assertEqual('(1 - vector_cosine_similarity(a, b))', self._sql('cosine'))

    def test_the_cosine_group_survives_enclosing_arithmetic(self):
        vd = sqlalchemy.func.vector_distance('cosine', sqlalchemy.column('a'), sqlalchemy.column('b'))
        inner = '(1 - vector_cosine_similarity(a, b))'
        for label, expr, expected in (
            ('scaled', vd * 2, f'{inner} * 2'),
            ('similarity round trip', 1 - vd, f'1 - {inner}'),
            ('negated', -vd, f'-{inner}'),
        ):
            with self.subTest(composition=label):
                self.assertEqual(expected, str(expr.compile(
                    dialect=self.eng.dialect, compile_kwargs={"literal_binds": True})))

    def test_l2_is_not_wrapped_in_sqrt(self):
        # Databricks' vector_l2_distance is a true Euclidean distance, like Snowflake's
        # and unlike StarRocks' squared l2_distance. A sqrt() here would leave every
        # ranking test green and every threshold wrong by a square root.
        self.assertEqual('vector_l2_distance(a, b)', self._sql('l2'))
        self.assertNotIn('sqrt', self._sql('l2'))

    def test_neither_metric_masks_a_null_distance(self):
        # NULL input, a NULL element, an empty vector or a zero-magnitude vector all
        # return NULL from these builtins. Masking that here would turn a visible NULL
        # into an invisible wrong answer; the ORDER BY guard belongs to the search step.
        for metric in sf.VECTOR_DISTANCE_METRICS:
            with self.subTest(metric=metric):
                sql = self._sql(metric).upper()
                for masker in ('COALESCE', 'IFNULL', 'ISNULL(', 'NVL', 'NULLIF',
                               'IS NULL', 'IF(', 'CASE WHEN'):
                    self.assertNotIn(masker, sql)

    def test_an_unknown_metric_is_refused_by_name(self):
        with self.assertRaises(CompileError) as ctx:
            self._sql('inner_product')
        self.assertIn('inner_product', str(ctx.exception))

    def test_neither_metric_masks_a_null_distance(self):
        for metric in sf.VECTOR_DISTANCE_METRICS:
            with self.subTest(metric=metric):
                sql = self._sql(metric).upper()
                for masker in ('COALESCE', 'IFNULL', 'ISNULL(', 'NVL', 'NULLIF',
                               'IS NULL', 'IF(', 'CASE WHEN'):
                    self.assertNotIn(masker, sql)

    def test_an_unknown_metric_is_refused_by_name(self):
        with self.assertRaises(CompileError) as ctx:
            self._sql('inner_product')
        self.assertIn('inner_product', str(ctx.exception))


class TestDatabricksBareDecimal(DatabricksTest):
    """A bare DECIMAL is DECIMAL(10, 0) on Spark: it rounds 10.5 to 11 and NULLs 10+ digit values."""

    def _sql(self, expr):
        return str(expr.compile(dialect=self.eng.dialect, compile_kwargs={'literal_binds': True}))

    def test_bare_numeric_cast_is_38_10(self):
        for numeric in (sqlalchemy.Numeric(), sqlalchemy.NUMERIC):
            self.assertEqual("try_cast(x AS DECIMAL(38, 10))", self._sql(sqlalchemy.cast(sqlalchemy.column('x'), numeric)))

    def test_sized_numeric_cast_is_unchanged(self):
        self.assertEqual("try_cast(x AS DECIMAL(18, 4))", self._sql(sqlalchemy.cast(sqlalchemy.column('x'), sqlalchemy.Numeric(18, 4))))

    def test_float_cast_is_double(self):
        self.assertEqual("try_cast(x AS DOUBLE)", self._sql(sqlalchemy.cast(sqlalchemy.column('x'), sqlalchemy.Float())))

    def test_integer_cast_is_unchanged(self):
        self.assertEqual("try_cast(x AS INT)", self._sql(sqlalchemy.cast(sqlalchemy.column('x'), sqlalchemy.Integer())))
        self.assertEqual("try_cast(x AS BIGINT)", self._sql(sqlalchemy.cast(sqlalchemy.column('x'), sqlalchemy.BigInteger())))

    def test_import_cast_numeric_and_integer_are_38_10(self):
        for dtype in ('numeric', 'integer', 'bigint'):
            sql = self._sql(sqlalchemy.func.import_cast('Column1', dtype, 'YYYY-MM-DD', False))
            self.assertIn('AS DECIMAL(38, 10))', sql, dtype)
            self.assertNotIn('AS DECIMAL)', sql, dtype)

    def test_import_col_numeric_is_38_10(self):
        sql = self._sql(sqlalchemy.func.import_col('Column1', 'numeric', 'YYYY-MM-DD', False))
        self.assertIn('AS DECIMAL(38, 10))', sql)
        self.assertNotIn('AS DECIMAL)', sql)

    def test_safe_divide_operands_are_38_10(self):
        sql = self._sql(sqlalchemy.func.safe_divide(123.45, 987.65, 100))
        self.assertEqual(2, sql.count('AS DECIMAL(38, 10))'), sql)
        self.assertNotIn('AS DECIMAL)', sql)

    def test_import_cast_integer_rounds_and_numeric_does_not(self):
        # Spark truncates a DECIMAL stored into an INT column; integer imports round like Postgres.
        for dtype in ('integer', 'bigint', 'smallint'):
            sql = self._sql(sqlalchemy.func.import_cast(sqlalchemy.column('c'), dtype, 'YYYY-MM-DD', False))
            self.assertTrue(sql.startswith('round('), f'{dtype}: {sql}')
            self.assertIn('try_cast(c AS DECIMAL(38, 10))', sql, dtype)
        self.assertEqual(
            "try_cast(c AS DECIMAL(38, 10))",
            self._sql(sqlalchemy.func.import_cast(sqlalchemy.column('c'), 'numeric', 'YYYY-MM-DD', False)),
        )

    def test_import_cast_integer_is_unchanged_on_postgres(self):
        from sqlalchemy.dialects import postgresql
        sql = str(sqlalchemy.func.import_cast('Column1', 'integer', 'YYYY-MM-DD', False).compile(
            dialect=postgresql.dialect(), compile_kwargs={'literal_binds': True}))
        self.assertNotIn('round', sql)

    def test_integerize_round_rounds_before_the_int_cast(self):
        sql = self._sql(sqlalchemy.func.integerize_round(sqlalchemy.column('x')))
        self.assertTrue(sql.startswith('try_cast(round('), sql)
        self.assertTrue(sql.endswith(') AS INT)'), sql)
        self.assertIn('AS DECIMAL(38, 10))', sql)

    def test_rounding_keeps_literal_binds(self):
        # View DDL compiles with literal_binds; a dropped **kw leaves :param placeholders.
        for expr in (
            sqlalchemy.func.integerize_round(sqlalchemy.column('x')),
            sqlalchemy.func.import_cast(sqlalchemy.literal('10.5'), 'integer', 'YYYY-MM-DD', False),
        ):
            sql = self._sql(expr)
            self.assertNotIn(':', sql.replace('::', ''), sql)

    def test_import_cast_integer_rounds_once(self):
        sql = self._sql(sqlalchemy.func.import_cast(sqlalchemy.column('c'), 'integer', 'YYYY-MM-DD', False))
        self.assertEqual('round(try_cast(c AS DECIMAL(38, 10)))', sql)

    def test_integerize_truncate_is_the_int_cast_alone(self):
        """Spark's trunc() takes a date and a unit; its DECIMAL to INT cast truncates toward zero by itself."""
        sql = self._sql(sqlalchemy.func.integerize_truncate(sqlalchemy.column('x')))
        self.assertTrue(sql.startswith('try_cast(try_cast(nullif('), sql)
        self.assertTrue(sql.endswith(" AS DECIMAL(38, 10)) AS INT)"), sql)
        self.assertNotIn('trunc(', sql)
        self.assertNotIn('round(', sql)


def _compile_as(expr, dialect_name):
    d = DefaultDialect()
    d.name = dialect_name
    return str(expr.compile(dialect=d, compile_kwargs={"literal_binds": True}))


class TestArrayTailAcrossDialects(unittest.TestCase):
    def test_array_tail_snowflake_is_array_slice(self):
        self.assertEqual('ARRAY_SLICE(a, 2 - 1, ARRAY_SIZE(a))',
                         _compile_as(sqlalchemy.func.array_tail(sqlalchemy.column('a'), 2), 'snowflake'))

    def test_array_tail_databricks_is_slice_with_size(self):
        self.assertEqual('slice(a, 2, size(a))',
                         _compile_as(sqlalchemy.func.array_tail(sqlalchemy.column('a'), 2), 'databricks'))

    @unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
    def test_array_tail_duckdb_executes(self):
        import duckdb
        sql = _compile_as(sqlalchemy.func.array_tail(sqlalchemy.literal_column('[1, 2, 3]'), 2), 'duckdb')
        self.assertEqual([2, 3], duckdb.connect().execute(f'select {sql}').fetchone()[0])

    def test_array_tail_past_the_end_is_empty_on_duckdb(self):
        if not importlib.util.find_spec('duckdb'):
            self.skipTest('duckdb not installed')
        import duckdb
        sql = _compile_as(sqlalchemy.func.array_tail(sqlalchemy.literal_column('[1, 2, 3]'), 4), 'duckdb')
        self.assertEqual([], duckdb.connect().execute(f'select {sql}').fetchone()[0])


class TestAlteryxFunctionsAcrossDialects(unittest.TestCase):
    def test_string_agg_snowflake_is_listagg(self):
        self.assertEqual("LISTAGG(a, ',')",
                         _compile_as(sqlalchemy.func.string_agg(sqlalchemy.column('a'), ','), 'snowflake'))

    def test_array_to_string_databricks_is_array_join(self):
        self.assertEqual("array_join(a, '-')",
                         _compile_as(sqlalchemy.func.array_to_string(sqlalchemy.column('a'), '-'), 'databricks'))

    @unittest.skipUnless(importlib.util.find_spec('duckdb'), 'duckdb not installed')
    def test_regexp_substr_duckdb_executes_and_is_null_on_no_match(self):
        import duckdb
        con = duckdb.connect()
        for text, expected in (('ab123', '123'), ('abc', None)):
            sql = _compile_as(sqlalchemy.func.regexp_substr(sqlalchemy.literal(text), '[0-9]+'), 'duckdb')
            self.assertEqual(expected, con.execute(f'select {sql}').fetchone()[0])
