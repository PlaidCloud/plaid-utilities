# coding=utf-8
"""`compiled` keeps the text of a statement as SQLAlchemy renders it.

sc-23700: it must also refuse to guess a datastore dialect.

It used to fall back to 'greenplum' — an engine no tenant runs — so a caller
that lost the dialect got SQL for an engine that cannot exist instead of an
error.
"""

import unittest

import sqlalchemy

from plaidcloud.utilities.analyze_table import compiled

__author__ = 'Paul Morel <paul@plaidcloud.com>'
__copyright__ = '© Copyright 2026, PlaidCloud, Inc.'
__license__ = 'Apache 2.0'


class TestCompiledText(unittest.TestCase):

    def test_a_line_break_inside_a_value_is_kept(self):
        region = sqlalchemy.column('region')
        granted = sqlalchemy.literal_column("region IN ('North\nEast')")
        query, _params = compiled(sqlalchemy.select(region).where(granted), 'starrocks')
        self.assertIn("region IN ('North\nEast')", query)


class TestCompiledRequiresDialect(unittest.TestCase):

    def setUp(self):
        self.query = sqlalchemy.select(sqlalchemy.literal(1))

    def test_blank_dialect_raises(self):
        with self.assertRaisesRegex(ValueError, 'dialect'):
            compiled(self.query, '')

    def test_omitted_dialect_raises(self):
        # The shape `send_query` uses, and the one an external caller relying on
        # the old 'greenplum' default hits.
        with self.assertRaisesRegex(ValueError, 'dialect'):
            compiled(self.query)
