#!/usr/bin/env python
# coding=utf-8

import os
import tempfile
import unittest
from io import StringIO
from types import MappingProxyType
from unittest import mock

import numpy as np
import pandas as pd
import pytest
import sqlalchemy
from plaidcloud.rpc import type_conversion
from plaidcloud.rpc.type_conversion import DTYPES, UnsupportedDtype

from plaidcloud.utilities import frame_manager
from plaidcloud.utilities.frame_manager import coalesce
from plaidcloud.utilities.sql_expression import SQLExpressionError
from plaidcloud.utilities.tests.pandas_3 import dtype_name
from plaidcloud.utilities.tests.test_query import make_connection, make_mock_rpc

__author__ = "Andrew Hodgson"
__copyright__ = "© Copyright 2009-2014, Tartan Solutions, Inc"
__credits__ = ["Paul Morel", "Adams Tower"]
__license__ = "Apache 2.0"
__maintainer__ = "Andrew Hodgson"
__email__ = "andrew.hodgson@tartansolutions.com"

nan = np.nan


# Test to see that 2 data frames are equal
# http://stackoverflow.com/questions/14224172/equality-in-pandas-dataframes-column-order-matters
def assertFrameEqual(df1, df2, **kwargs):
    """ Assert that two dataframes are equal, ignoring ordering of columns

    Args:
        df1 (`pandas.DataFrame`): The DataFrame to compare against `df2`
        df2 (`pandas.DataFrame`): The DataFrame to compare against `df1`
        **kwargs (dict): A dict to pass to `pandas.util.testing.assert_frame_equal`
    """
    from pandas.testing import assert_frame_equal
    return assert_frame_equal(df1, df2, check_names=True, check_like=True, **kwargs)


class TestFrameManager(unittest.TestCase):

    """These tests validate the data model methods"""

    def setUp(self):
        "Constructs a test environment if necessary"
        self.df = frame_manager.pd.DataFrame([('Andrew', 31, 500), ('Optimus', 30, 1000), ('Iron Man', 51, 1250), ('Batman', 75, 50), ('Andrew', 31, 2500)], columns=['Name', 'Age', 'Points'])

        # duplicate
        self.df2 = frame_manager.pd.DataFrame([('Andrew', 31, 500), ('Optimus', 30, 1000), ('Iron Man', 51, 1250), ('Batman', 75, 50), ('Andrew', 31, 2500)], columns=['Name', 'Age', 'Points'])

        self.df9 = frame_manager.pd.DataFrame([('Andrew', 31, 5), ('Optimus', 30, 10), ('Iron Man', 51, 12), ('Batman', 75, 11)], columns=['Name', 'age', 'Level'])

        # Deadpool is villain aged 23... not listed
        self.df3 = frame_manager.pd.DataFrame([(30, 'Autobot'), (51, 'Superhero'), (75, 'Superhero'), (23, 'Villain')], columns=['Age', 'Title'])

        self.df_blank = frame_manager.pd.DataFrame()

        self.df_mon_val = frame_manager.pd.DataFrame([('Jan', 5), ('Feb', 10), ('Mar', 15), ('Jan', 20), ('Feb', 25), ('Mar', 30)], columns = ['mon', 'val'])

        self.df6 = frame_manager.pd.DataFrame([(30, 'Autobot', 2354, 0), (30, 'Decepticon', 18, 0), (51, 'Superhero', 234, 0), (75, 'Superhero', 897, 0), (23, 'Villain', 46546, 0)], columns=['Age', 'Title', 'DropMe', 'Points'])

#    def test_get_frame_model_path(self):
#        pass

#    def test_get_frame_zone_path(self):
#        pass

#    def test_load_frame(self):
#        pass

#    def test_load_frame_meta(self):
#        pass

#    def test_clear_frame(self):
#        pass

#    def test_clear_zone_frame(self):
#        pass

#    def test_load_zone_frame(self):
#        pass

#    def test_load_zone_frame_meta(self):
#        pass

#    def test_save_frame(self):
#        pass

#    def test_get_tmp_frame_path(self):
#        pass

#    def test_compress_frame(self):
#        pass

#    def test_uncompress_frame(self):
#        pass

#    def test_append_frame(self):
#        #x = frame_manager.append_frame(
#        pass

    def test_describe(self):
        """Tests to verify descriptive statistics about data frame"""
        x = frame_manager.describe(self.df)
        self.assertEqual(x['Age']['max'], max(self.df['Age']))
        self.assertEqual(x['Points']['min'], min(self.df['Points']))
        self.assertEqual(x['Age']['mean'], np.mean(self.df['Age']))
        self.assertEqual(x['Points']['mean'], np.mean(self.df['Points']))

    def test_count_unique(self):
        """Tests to verify count of distinct records in data frame"""
        x = frame_manager.count_unique('Name', 'Points', self.df)
        y = self.df.groupby('Name').count()['Age']['Andrew']
        z = self.df.groupby('Name').count()['Age']['Iron Man']
        self.assertEqual(x['Andrew'], y)
        self.assertEqual(x['Iron Man'], z)

    def test_sum(self):
        """Tests to verify sum of records in data frame"""
        x = frame_manager.sum('Name', self.df)
        y = self.df.groupby('Name').sum()
        self.assertEqual(x['Points']['Andrew'], y['Points']['Andrew'])
        self.assertEqual(x['Age']['Batman'], y['Age']['Batman'])

    def test_std(self):
        """Tests to verify standard deviation of records in data frame"""
        x = frame_manager.std('mon', self.df_mon_val)
        y = self.df_mon_val.groupby('mon').std()
        assertFrameEqual(x, y)

    def test_mean(self):
        """Tests to verify mean of records in data frame"""
        x = frame_manager.mean('Name', self.df)
        y = self.df.groupby(['Name']).mean()
        self.assertEqual(x['Points'].iloc[1], y['Points'].iloc[1])

    def test_count(self):
        """Tests to verify count of records in data frame"""
        x = frame_manager.count('Name', self.df)
        y = self.df.groupby('Name').count()
        self.assertEqual(x['Points'].iloc[1], y['Points'].iloc[1])

    def test_inner_join(self):
        """Tests to verify inner join capability"""
        x = frame_manager.inner_join(self.df, self.df3, ['Age'])
        y = frame_manager.pd.merge(self.df, self.df3, 'inner', ['Age'])
        assertFrameEqual(x, y)

    def test_outer_join(self):
        """Tests to verify outer join capability"""
        x = frame_manager.outer_join(self.df, self.df3, ['Age'])
        y = frame_manager.pd.merge(self.df, self.df3, 'outer', ['Age'])
        assertFrameEqual(x, y)

    def test_left_join(self):
        """Tests to verify left join capability"""
        x = frame_manager.left_join(self.df, self.df3, ['Age'])
        y = frame_manager.pd.merge(self.df, self.df3, 'left', ['Age'])
        assertFrameEqual(x, y)

    def test_right_join(self):
        """Tests to verify right join capability"""
        x = frame_manager.right_join(self.df, self.df3, ['Age'])
        y = frame_manager.pd.merge(self.df, self.df3, 'right', ['Age'])
        assertFrameEqual(x, y)

#    def test_memoize(self):
#        pass

#    def test_geo_distance(self):
#        pass

#    def test_geo_location(self):
#        pass

#    def test_trailing_negative(self):
#        pass

    def test_now(self):
        """Tests to verify current time"""
        x = frame_manager.now()
        y = frame_manager.utc.timestamp()
        self.assertEqual(x, y)

#    def test_concat(self):
#        df2 = self.df
#        x = frame_manager.concat([self.df, df2], [self.df])
#        print x

#    def test_covariance(self):
#        pass

#    def test_correlation(self):
#        pass

#    def test_apply_agg(self):
#        pass

#    def test_distinct(self):
#        pass

#    def test_find_duplicates(self):
#        pass

#    def test_sort(self):
#        pass

#    def test_replace_column(self):
#        pass

    def test_replace(self):
        """Tests to verify replacement using dictionary key/value combinations"""
        replace_dict = {'Optimus': 'Optimus Prime', 50: 5000}
        x = frame_manager.replace(self.df, replace_dict)
        y = self.df.replace(replace_dict)
        assertFrameEqual(x, y)

#    def test_reindex(self):
#        pass

    def test_rename_columns(self):
        """Tests to verify renamed columns using dictionary key/value combinations"""
        rename_dict = {'Name': 'Title', 'Points': 'Salary'}
        x = frame_manager.rename_columns(self.df, rename_dict)
        y = self.df.rename(columns=rename_dict)
        assertFrameEqual(x, y)

#    def test_column_info(self):
#        pass

    def test_set_column_types(self):
        """Tests to verify data type conversion for columns"""
        type_dict = {'Name': 's32', 'Points': 'float16', 'Age': 'int8'}
        self.assertNotEqual('int8', self.df['Age'].dtypes)
        self.assertNotEqual('float16', self.df['Points'].dtypes)

        x = frame_manager.set_column_types(self.df, type_dict)
        self.assertEqual('float32', x['Points'].dtypes)
        self.assertEqual('int64', x['Age'].dtypes)
        self.assertEqual('object', dtype_name(x['Name']))

    def test_avro_from_sql_currency(self):
        self.assertEqual('double', frame_manager.avro_from_sql('currency'))

    def test_dtype_from_sql_currency(self):
        self.assertEqual('float64', frame_manager.dtype_from_sql('currency'))

    def test_dtype_from_sql_resolves_dtypes_the_local_map_missed(self):
        """The map this replaced held 11 keys and answered None for the rest — a None that
        reached set_column_types' error message and load_typed_psv's `.lower()`."""
        for dtype, pandas_dtype in (
            ('serial', 'Int64'), ('bigserial', 'Int64'), ('tinyint', 'Int8'),
            ('double', 'float64'), ('json', 'object'), ('largebinary', 'object'),
        ):
            with self.subTest(dtype=dtype):
                self.assertEqual(pandas_dtype, frame_manager.dtype_from_sql(dtype))

    def test_dtype_from_sql_refuses_an_undeclared_dtype(self):
        with self.assertRaises(UnsupportedDtype) as ctx:
            frame_manager.dtype_from_sql('bogus')
        self.assertIn('bogus', str(ctx.exception))

    def test_dtype_from_sql_refuses_a_dtype_with_no_pandas_representation(self):
        """uuid gained a pandas form (`object`) in plaid-rpc 1.16.1 and moved to DTYPE_SAMPLES —
        it is no longer refused here."""
        for dtype in ('geometry', 'geography', 'bitmap'):
            with self.subTest(dtype=dtype):
                with self.assertRaises(UnsupportedDtype):
                    frame_manager.dtype_from_sql(dtype)

    def test_sql_from_dtype_refuses_by_name_not_by_key_error(self):
        """A KeyError is swallowed by every `except KeyError` upstream and names nothing."""
        with self.assertRaises(UnsupportedDtype) as ctx:
            frame_manager.sql_from_dtype('bogus')
        self.assertNotIsInstance(ctx.exception, KeyError)
        self.assertIn('bogus', str(ctx.exception))

    def test_set_column_types_lets_the_refusal_reach_the_caller(self):
        """The bare `except:` caught the exception the function itself raised and re-raised a
        different one reading `to None`, because dtype_from_sql had answered None two frames up.
        """
        df = pd.DataFrame({'a': ['x']})
        with self.assertRaises(UnsupportedDtype) as ctx:
            frame_manager.set_column_types(df, {'a': 'geometry'})
        self.assertIn('geometry', str(ctx.exception))
        self.assertNotIn('FAILED', str(ctx.exception))

    def test_set_column_types_still_reports_a_failed_conversion(self):
        df = pd.DataFrame({'a': ['not a number']})
        with self.assertRaises(RuntimeError) as ctx:
            frame_manager.set_column_types(df, {'a': 'numeric'})
        self.assertIn('FAILED', str(ctx.exception))

    def test_set_column_types_converts_dtypes_the_local_map_missed(self):
        df = pd.DataFrame({'n': ['1'], 'j': ['{}'], 'd': ['1.5'], 'b': ['True']})
        out = frame_manager.set_column_types(
            df, {'n': 'serial', 'j': 'json', 'd': 'double', 'b': 'boolean'}
        )
        self.assertEqual('int64', str(out['n'].dtype))
        self.assertEqual('object', dtype_name(out['j']))
        self.assertEqual('float32', str(out['d'].dtype))  # downcast='float', as for numeric
        self.assertEqual('bool', str(out['b'].dtype))

    def test_converter_from_sql_returns_a_callable_for_a_date(self):
        """pd.datetime went away in pandas 2.0, so every call raised AttributeError."""
        self.assertEqual(
            pd.Timestamp('2020-01-02'), frame_manager.converter_from_sql('date')('2020-01-02')
        )

    def test_converter_from_sql_reads_an_interval_as_a_timedelta(self):
        """dtype_from_sql calls interval timedelta64[s]; a converter parsing it as a datetime
        would disagree with the dtype declared beside it."""
        self.assertEqual(
            pd.Timedelta('1 days'), frame_manager.converter_from_sql('interval')('1 days')
        )

    def test_every_declared_dtype_has_a_converter(self):
        """converter_from_sql and dtype_from_sql are consumed together in load_typed_psv, so
        they must agree across the whole vocabulary -- the hand-kept map this replaced held 11
        analyze dtypes against dtype_from_sql's 20."""
        for dtype, declared in sorted(DTYPES.items()):
            with self.subTest(dtype=dtype):
                if declared.pandas is None:
                    with self.assertRaises(UnsupportedDtype):
                        frame_manager.converter_from_sql(dtype)
                else:
                    self.assertTrue(callable(frame_manager.converter_from_sql(dtype)))

    def test_converter_from_sql_refuses_an_undeclared_dtype(self):
        with self.assertRaises(UnsupportedDtype):
            frame_manager.converter_from_sql('bogus')

    def test_typed_psv_round_trips(self):
        df = pd.DataFrame({'Name': ['a', 'b'], 'Points': [1.5, 2.5], 'Age': [30, 40]})
        buf = StringIO()
        frame_manager.save_typed_psv(df, buf)
        buf.seek(0)
        out = frame_manager.load_typed_psv(buf)
        self.assertEqual(['Name', 'Points', 'Age'], list(out.columns))
        self.assertEqual(['a', 'b'], list(out['Name']))
        self.assertEqual([1.5, 2.5], list(out['Points']))

    #: dtype -> (value to write, dtype load_typed_psv must return, dtype set_column_types must
    #: return). The row count alone is not enough: an interval loaded as the *string* '1 days'
    #: passes a length assertion, which is how that went unnoticed. The two paths differ where
    #: they legitimately differ -- read_csv honours the declared integer width, while
    #: set_column_types runs pd.to_numeric (int64) with downcast='float' on the float branch.
    DTYPE_SAMPLES = {
        'text': ('a', 'object', 'object'),
        'varchar': ('a', 'object', 'object'),
        'boolean': ('True', 'bool', 'bool'),
        'tinyint': ('1', 'int8', 'int64'),
        'smallint': ('2', 'int16', 'int64'),
        'integer': ('3', 'int64', 'int64'),
        'bigint': ('4', 'int64', 'int64'),
        'serial': ('5', 'int64', 'int64'),
        'bigserial': ('6', 'int64', 'int64'),
        'numeric': ('1.5', 'float64', 'float32'),
        'decimal': ('2.5', 'float64', 'float32'),
        'float': ('3.5', 'float64', 'float32'),
        'double': ('4.5', 'float64', 'float32'),
        'currency': ('5.5', 'float64', 'float32'),
        'date': ('2020-01-02', 'datetime64[ns]', 'datetime64[ns]'),
        'time': ('2020-01-02', 'datetime64[ns]', 'datetime64[ns]'),
        'timestamp': ('2020-01-02 03:04:05', 'datetime64[ns]', 'datetime64[ns]'),
        'interval': ('1 days', 'timedelta64[ns]', 'timedelta64[ns]'),
        'json': ('{}', 'object', 'object'),
        'largebinary': ('abc', 'object', 'object'),
        'vector': ('[0.1, 0.2]', 'object', 'object'),
        'uuid': ('12345678-1234-5678-1234-567812345678', 'object', 'object'),
    }

    def test_a_typed_psv_loads_every_dtype_that_has_a_pandas_representation(self):
        """The hand-kept converter map loaded 10 of the declared dtypes and refused the rest,
        including every one this change widened dtype_from_sql to answer for."""
        for dtype, (value, psv_dtype, _) in sorted(self.DTYPE_SAMPLES.items()):
            with self.subTest(dtype=dtype):
                out = frame_manager.load_typed_psv(StringIO(f'Col::{dtype}\n{value}\n'))
                self.assertEqual(1, len(out))
                self.assertEqual(psv_dtype, dtype_name(out['Col']))

    def test_a_typed_psv_returns_real_temporal_values_not_the_text_of_them(self):
        """An interval reached read_csv as `dtype='object'` and was never parsed, because
        converters reach only the ValueError retry path. A date/time/timestamp had the same
        outcome for a different reason: an explicit dtype DEFEATS parse_dates."""
        out = frame_manager.load_typed_psv(
            StringIO('D::interval|T::timestamp\n1 days|2020-01-02 03:04:05\n')
        )
        self.assertEqual(pd.Timedelta('1 days'), out['D'][0])
        self.assertEqual(pd.Timestamp('2020-01-02 03:04:05'), out['T'][0])

    def test_every_declared_dtype_is_covered_by_the_psv_samples_or_has_no_pandas_form(self):
        """So a newly declared dtype cannot slip past the loader test above."""
        no_pandas = {k for k, v in DTYPES.items() if v.pandas is None}
        self.assertEqual(set(DTYPES), set(self.DTYPE_SAMPLES) | no_pandas)

    def test_set_column_types_converts_every_declared_dtype(self):
        """The enumeration this was missing. Deleting the unreachable `else` had left
        set_column_types silently no-opping instead of reporting, and asserting only that the
        call returned would not have caught it -- so assert the resulting dtype."""
        for dtype, (value, _, expected) in sorted(self.DTYPE_SAMPLES.items()):
            with self.subTest(dtype=dtype):
                out = frame_manager.set_column_types(pd.DataFrame({'c': [value]}), {'c': dtype})
                self.assertEqual(expected, dtype_name(out['c']))

    def test_a_declared_dtype_this_module_cannot_convert_fails_by_name(self):
        """Reachable the moment a new analyze dtype declares a pandas spelling outside the eight
        dtype_from_sql can emit. It must not silently no-op, and must not raise a bare KeyError."""
        patched = MappingProxyType(
            {**DTYPES, 'futuredtype': DTYPES['text']._replace(pandas='float128')}
        )
        with mock.patch.object(type_conversion, 'DTYPES', patched):
            with self.assertRaises(NotImplementedError) as ctx:
                frame_manager.set_column_types(pd.DataFrame({'c': ['x']}), {'c': 'futuredtype'})
            self.assertIn('futuredtype', str(ctx.exception))
            self.assertIn('float128', str(ctx.exception))
            with self.assertRaises(NotImplementedError):
                frame_manager.converter_from_sql('futuredtype')

    def test_a_missing_file_returns_false(self):
        """Documented by exercise rather than by reading: this returns False, it does not raise."""
        self.assertIs(False, frame_manager.load_typed_psv('/nonexistent/path/does-not-exist.psv'))

    def test_an_untyped_csv_still_loads(self):
        out = frame_manager.load_typed_psv(StringIO('Name|Age\na|30\n'))
        self.assertEqual(['Name', 'Age'], list(out.columns))

    def test_a_typed_psv_refusal_is_not_read_as_an_untyped_csv(self):
        """`except ValueError` guarded the tuple unpack of an untyped header, and
        UnsupportedDtype is a ValueError -- so a refused dtype silently loaded untyped."""
        with self.assertRaises(UnsupportedDtype) as ctx:
            frame_manager.load_typed_psv(StringIO('Name::text|Shape::geometry\na|x\n'))
        self.assertIn('geometry', str(ctx.exception))

    def test_table_result_to_df_currency(self):
        result = {'meta': [{'id': 'amount', 'dtype': 'currency'}], 'data': [(1.5,), (2.25,)]}
        df = frame_manager.table_result_to_df(result)
        self.assertEqual('float64', str(df['amount'].dtype))

    def test_drop_column(self):
        """Tests to verify columns dropped appropriately"""
        x = frame_manager.drop_column(self.df, ['Age'])
        y = self.df2
        del y['Age']
        assertFrameEqual(x, y)

    def test_has_data(self):
        """Tests to verify a data frame does/doesn't have data"""
        x = frame_manager.has_data(self.df_blank)
        y = frame_manager.has_data(self.df)
        self.assertFalse(x)
        self.assertTrue(y)

#    def test_in_column(self):
#        pass

#    def test_frame_source_reduce(self):
#        """Tests to verify that data is filtered as expected (aka SQL Where)"""
#        x = frame_manager.frame_source_reduce(self.df)
#        assertFrameEqual(x, self.df2)

#    def test_apply_variables(self):
#        pass

#    def test_frame_map_update(self):
#        pass

#    def test_get_entity_frame(self):
#        pass

#    def test_save_entity_frame(self):
#        pass

    def test_json_to_csv_handles_embedded_quotes(self):
        """csv.DictWriter path (json/avro): dropping escapechar (== quotechar)
        avoids the ValueError and doubles embedded quotes, so values round-trip."""
        import json as json_mod
        import os
        import tempfile

        records = [{"name": 'say "hi"', "n": 1}, {"name": "a\tb", "n": 2}]
        with tempfile.TemporaryDirectory() as tmp:
            jpath = os.path.join(tmp, "in.json")
            cpath = os.path.join(tmp, "out.csv")
            with open(jpath, "w") as fh:
                json_mod.dump(records, fh)
            frame_manager.json_to_csv(jpath, cpath)
            df = pd.read_csv(cpath, sep="\t")
        assert df["name"].tolist() == ['say "hi"', "a\tb"]
        assert df["n"].tolist() == [1, 2]

    def test_lookup(self):
        """Tests to verify lookup capability"""
        # x = frame_manager.lookup(self.df, self.df6, ['Age'], None, ['Age', 'Title'])
        orig_lookup = self.df6.copy()
        w = frame_manager.lookup(self.df, self.df9, left_on=['Name', 'Age'], right_on=['Name', 'age'])
        print(w)
        x = frame_manager.lookup(self.df, self.df6, ['Age'])
        y = frame_manager.distinct(self.df6, ['Age'])
        z = frame_manager.left_join(self.df, y, ['Age'])
        print(x)
        print(z)
        assertFrameEqual(x, z)
        # ensure lookup frame integrity
        assertFrameEqual(orig_lookup, self.df6)

    def tearDown(self):
        "Clean up any test structure or records generated during the testing"
        del self.df
        del self.df2
        del self.df_blank
        del self.df_mon_val
        del self.df6


class TestCoalesce(unittest.TestCase):
    def setUp(self):
        self.reference_data = {
            'A': [nan, 'aa', nan, nan, nan],
            'B': ['b', 'bb', None, nan, 'bbbbb'],
            'C': ['c', 'cc', 'ccc', 'cccc', 'ccccc'],
            'D': ['d', '', nan, nan, nan],
            'E': ['e', 'ee', nan, None, 7],
            'one': [1, nan, nan, nan, nan],  # float64
            'two': [2, 2, 2.2, nan, 0],  # float64
            'three': [nan, nan, nan, 3, 3]
        }

    def test_string_columns(self):
        """Test the basic case with strings."""

        df = pd.DataFrame(data=self.reference_data)

        # Two columns
        result = coalesce(df['A'], df['C'])
        self.assertTrue(
            (result == pd.Series(['c', 'aa', 'ccc', 'cccc', 'ccccc']))
            .all()
        )

        # Three columns
        result = coalesce(df['A'], df['D'], df['C'])
        self.assertTrue(
            (result == pd.Series(['d', 'aa', 'ccc', 'cccc', 'ccccc']))
            .all()
        )

        # None is equivalent to NaN
        result = coalesce(df['B'], df['C'])
        self.assertTrue(
            (result == pd.Series(['b', 'bb', 'ccc', 'cccc', 'bbbbb']))
            .all()
        )

    def test_one_column(self):
        """Test that using one column is a no-op, returning no changes."""

        df = pd.DataFrame(data=self.reference_data)

        for c in df.columns:
            col = df.loc[:, c]
            result = coalesce(col)
            self.assertTrue((result.fillna('nan') == col.fillna('nan')).all())
            self.assertTrue((result.index == col.index).all())

    def test_value_preservation(self):
        """Make sure valid values aren't overwritten by nulls."""

        df = pd.DataFrame(data=self.reference_data)

        result = coalesce(df['C'], df['A'])
        self.assertTrue((result == df['C']).all())

    def test_numeric_columns(self):
        """Test the basic case with numbers."""

        df = pd.DataFrame(data=self.reference_data)

        # Two columns
        result = coalesce(df['one'], df['two'])
        result = result.fillna('nan')
        self.assertTrue(
            (result == pd.Series([1., 2., 2.2, 'nan', 0.]))
            .all()
        )

        # Three columns
        result = coalesce(df['one'], df['two'], df['three'])
        self.assertTrue(
            (result == pd.Series([1., 2., 2.2, 3., 0.]))
            .all()
        )

    def test_index_mismatch(self):
        """Indexes can be different as long as they're the same length.
        The returned Series will have an index matching the first column's."""

        df = pd.DataFrame(data=self.reference_data)

        # Same-length columns with mismatched indexes compare just fine.
        a = df.loc[:, 'A']
        a.index = test_index = ['v', 'w', 'x', 'y', 'z']

        result = coalesce(a, df['C'])
        self.assertTrue(
            (result.index == test_index)
            .all()
        )
        self.assertTrue(
            (result.index != df['C'].index)
            .all()
        )
        self.assertTrue(
            (result.values == pd.Series(['c', 'aa', 'ccc', 'cccc', 'ccccc']).values)
            .all()
        )

        # Columns must be the same length, however.
        too_short = pd.Series(['foo', 'bar'])
        too_long = pd.Series(['foo', 'bar', 'baz', 'qux', 'quux', 'corge'])

        with self.assertRaises(Exception):
            result = coalesce(a, too_short)

        with self.assertRaises(Exception):
            result = coalesce(a, too_long)

    def test_cross_type_comparison(self):
        """Cross type comparison is allowed in the standard use case."""

        df = pd.DataFrame(data=self.reference_data)

        result = coalesce(df['A'], df['one'], df['E'])
        result = result.fillna('nan')
        self.assertTrue(
            (result == pd.Series([1, 'aa', 'nan', 'nan', 7]))
            .all()
        )

    def test_consider_null(self):
        """Test the optional keyword argument test_consider_null."""

        df = pd.DataFrame(data=self.reference_data)

        # Maybe zero is a bad number. Consider it null.
        result = coalesce(df['two'], df['three'], consider_null=[0])
        self.assertTrue(
            (result == pd.Series([2, 2, 2.2, 3, 3]))
            .all()
        )

        # consider_nulls takes multiple values.
        result = coalesce(df['D'], df['C'], consider_null=['d', ''])
        self.assertTrue(
            (result == pd.Series(['c', 'cc', 'ccc', 'cccc', 'ccccc']))
            .all()
        )

    def test_what_is_not_a_number_is_kept_as_it_is(self):
        early, late = pd.Timestamp('2025-01-01'), pd.Timestamp('2026-01-01')
        for first, second, expected in (
            ([early, None], [late, late], [early, late]),
            ([True, False], [False, False], [True, False]),
            (['a', None], [3, 4], ['a', 4]),
        ):
            with self.subTest(expected=expected):
                result = coalesce(pd.Series(first), pd.Series(second))
                self.assertEqual(expected, list(result))
                self.assertEqual(object, result.dtype)

    def test_nothing_but_missing_values_stays_missing(self):
        result = coalesce(pd.Series([None, None]), pd.Series([None, None]))
        self.assertEqual([True, True], list(result.isna()))

    @pytest.mark.skipif(pd.__version__ >= '0.24', reason='Pandas v0.24+ allows this comparison')
    def test_consider_null_cross_type(self):
        """Test the optional keyword argument test_consider_null."""
        df = pd.DataFrame(data=self.reference_data)

        # Don't allow cross-type comparison with mixed types...
        # ...for now.
        with self.assertRaises(TypeError):
            coalesce(df['two'], df['C'], consider_null=['cccc'])


class TestDownload(unittest.TestCase):

    def test_an_unloadable_dialect_raises_rather_than_returning_an_empty_frame(self):
        """`download` swallows each failed query attempt and falls back to an empty frame of the
        table's shape. A missing driver is no transient fault: it must raise (sc-23700)."""
        rpc = make_mock_rpc(dialect_name='nonexistent-dialect-xyz')
        conn = make_connection(rpc=rpc)
        tbl = sqlalchemy.Table('tab', sqlalchemy.MetaData(), sqlalchemy.Column('a', sqlalchemy.Integer))
        table_obj = mock.MagicMock()
        table_obj.cols.return_value = [{'id': 'a'}]
        with self.assertRaisesRegex(RuntimeError, 'nonexistent-dialect-xyz'):
            frame_manager.download(
                [{'table_name': 'tab', 'query': sqlalchemy.select(tbl.c.a), 'table_object': table_obj}],
                configuration={'project_id': 'proj-id-123'}, conn=conn, retries=2,
            )
        rpc.analyze.query.download_csv.assert_not_called()

    def test_clean_keeps_the_text_of_a_query(self):
        conn = make_connection()
        tbl = sqlalchemy.Table(
            'tab', sqlalchemy.MetaData(), sqlalchemy.Column('city', sqlalchemy.Text), sqlalchemy.Column('n', sqlalchemy.Integer)
        )
        table_obj = mock.MagicMock()
        table_obj.cols.return_value = [{'id': 'city'}, {'id': 'n'}]
        for query in ('SELECT city, n FROM tab', sqlalchemy.select(tbl.c.city, tbl.c.n)):
            with self.subTest(query=type(query).__name__), tempfile.TemporaryDirectory() as folder:
                csv_path = os.path.join(folder, 'download.csv')
                with open(csv_path, 'w', encoding='utf-8') as csv_file:
                    csv_file.write('city,n\nEast,1\nZürich,2\n')
                conn.rpc.analyze.query.download_csv.return_value = csv_path
                [download] = frame_manager.download(
                    [{'table_name': 'tab', 'query': query, 'table_object': table_obj}],
                    configuration={'project_id': 'proj-id-123'}, conn=conn, clean=True,
                )
                self.assertEqual(
                    download['df'].to_dict('records'), [{'city': 'East', 'n': 1}, {'city': 'Zürich', 'n': 2}]
                )


def rule_source() -> pd.DataFrame:
    return pd.DataFrame({
        'region': ['north', 'south', 'South ', ''],
        'other': ['north', 'x', 'South ', 'y'],
        'account': ['4000', '4100', '5000', '0099'],
        'Cost Center': ['a', 'b', 'c', 'd'],
        'R&D (net)': ['a', 'b', 'c', 'd'],
        'amount': [1.5, -2.0, 3.0, 0.0],
        'qty': [1, 2, 3, 4],
        'flag': [True, False, True, False],
        'day': pd.to_datetime(['2026-01-01', '2026-02-01', '2025-01-01', None]),
    })


def rows_matched_by_apply_rules(*rules: str) -> list[int]:
    mapped, _ = frame_manager.apply_rules(
        rule_source(), pd.DataFrame({'condition': rules, 'value': 'hit'}), verbose=False, raise_exceptions=True)
    return mapped.index[mapped['value'] == 'hit'].tolist()


def rows_matched_by_apply_rule(*rules: str) -> list[int]:
    return sorted(frame_manager.apply_rule(rule_source(), [{'condition': rule, 'value': 'hit'} for rule in rules]).index)


both_ways_to_apply = pytest.mark.parametrize('rows_matched', [rows_matched_by_apply_rules, rows_matched_by_apply_rule])


@both_ways_to_apply
@pytest.mark.parametrize('rule, rows', [
    ('region == "north"', [0]),
    ('`Cost Center` == "a"', [0]),
    ('`R&D (net)` in ["a", "d"]', [0, 3]),
    ('region != "north" and amount > 1', [2]),
    ('(amount > 1) & (region == "north") | qty == 4', [0, 3]),
    ('not flag', [1, 3]),
    ('~flag', [1, 3]),
    ('flag == True', [0, 2]),
    ('region == None', []),
    ('1 < amount <= 3', [0, 2]),
    ('amount == -2', [1]),
    ('region in ("north", "south")', [0, 1]),
    ('region not in ["north", "south"]', [2, 3]),
    ('region == other', [0, 2]),
    ('region in other', [0, 2]),
    ('amount * 2 + qty > 3', [0, 2, 3]),
    ('qty // 2 == 1 or qty % 4 == 0 or qty ** 2 == 1', [0, 1, 2, 3]),
    ('day > "2026-01-15"', [1]),
    ('index > 1', [2, 3]),
    ('region == "@north `x` | &"', []),
    ('\u00a0region == "north"  # the north\n', [0]),
    ('\u2028region == "north"\x1c', [0]),
    ('region.isin(["north", "south"])', [0, 1]),
    ('~region.isin(other)', [1, 3]),
    ('amount.between(0, qty)', [2, 3]),
    ('amount.between(0, 3, inclusive="neither")', [0]),
    ('day.isnull()', [3]),
    ('flag.duplicated()', [2, 3]),
    ('day.notna() and amount.gt(-1)', [0, 2]),
    ('region.str.startswith("s")', [1]),
    ('`Cost Center`.str.contains("a|b")', [0, 1]),
    ('region.str.contains("S", case=False, na=False, regex=False)', [1, 2]),
    ('region.str.strip().str.lower() == "south"', [1, 2]),
    ('region.str.upper().isin(["SOUTH"])', [1]),
    ('account.str.slice(0, 2) == "40"', [0]),
    ('account.str.replace("0", "").str.zfill(3) == "004"', [0]),
])
def test_a_rule_of_columns_values_comparisons_and_listed_tests_is_applied(rows_matched, rule, rows):
    assert rows_matched(rule) == rows


@both_ways_to_apply
@pytest.mark.parametrize('rule, part', [
    ('region != "" and @limit == 3', '@limit'),
    ('region != "" and @region.isnull()', '@region'),
    ('region != "" and __pd_eval_local_limit == 3', '@limit'),
    ('account.str.len() == 4', 'account.str.len()'),
    ('`Cost Center`.str.len() == 1', 'Cost_Center.str.len()'),
    ('account.astype("int") > 4000', "account.astype('int')"),
    ('amount > amount.mean()', 'amount.mean()'),
    ('region.contains("n")', "region.contains('n')"),
    ('region.str.isin(["north"])', 'region.str'),
    ('abs(amount) > 1', 'abs(amount)'),
    ('day.dt.year == 2026', 'day.dt.year'),
    ('account.str[0] == "4"', 'account.str[0]'),
    ('region if flag else other', 'region if flag else other'),
    ('region == [r for r in other]', '[r for r in other]'),
    ('region.isin(["north"], values=other)', 'values=other'),
    ('region.str.contains("n", **{"na": False})', "**{'na': False}"),
    ('region.isin(*["north"])', "*['north']"),
    ('region == b"north"', "b'north'"),
    ('qty ^ 1 == 0', 'qty ^ 1'),
])
def test_a_rule_that_uses_anything_else_is_refused(rows_matched, rule, part):
    with pytest.raises(SQLExpressionError) as refused:
        rows_matched(rule)
    assert f'It uses {part}. A rule may use columns, ' in str(refused.value)


@both_ways_to_apply
@pytest.mark.parametrize('rule', [
    'region ==', 'region = "north"', 'region == "north', '(region == "north"', '`region == "north"', ' ',
    'region == "\0"',
], ids=ascii)
def test_a_rule_that_cannot_be_read_is_refused(rows_matched, rule):
    with pytest.raises(SQLExpressionError, match=r'It cannot be read \('):
        rows_matched(rule)


def test_a_rule_holding_half_a_character_is_refused():
    """In a list of rules only: pandas 3 cannot hold it in a table."""
    with pytest.raises(SQLExpressionError, match=r'It cannot be read \('):
        rows_matched_by_apply_rule('region == "\ud800"')


@both_ways_to_apply
@pytest.mark.parametrize('separator', [
    '\n', '\r', '\r\n', '\x0b', '\x0c', '\x1c', '\x1d', '\x1e', '\x85', '\u2028', '\u2029'])
def test_a_rule_of_more_than_one_line_is_refused(rows_matched, separator):
    """Each of these ends a line for pandas, and most of them do not for Python's parser."""
    for rule in (f'region != "a{separator}b"', f'region == "north"  # the{separator}north', f'(flag and{separator}qty == 1)'):
        with pytest.raises(SQLExpressionError, match=r'It cannot be read \(it has more than one line\)'):
            rows_matched(rule)


@both_ways_to_apply
@pytest.mark.parametrize('rule', [['region == "north"'], {'region': 'north'}, 5, pd.NA])
def test_a_rule_that_is_not_text_is_refused(rows_matched, rule):
    with pytest.raises(SQLExpressionError, match=r'^Rule \d cannot be applied: .*\nIt cannot be read \(it is not text\)'):
        rows_matched(rule)


@both_ways_to_apply
@pytest.mark.parametrize('rule', [
    ' + '.join(['qty'] * 3000) + ' > 0', 'not ' * 20000 + 'flag', 'abs(' + ' + '.join(['qty'] * 500) + ') > 1',
], ids=['parsed', 'nested', 'refused'])
def test_a_rule_too_long_or_nested_to_check_is_refused(rows_matched, rule):
    with pytest.raises(SQLExpressionError, match=r'It cannot be read \(it is too long or too deeply nested\)'):
        rows_matched(rule)


def test_a_rule_too_long_for_pandas_is_one_that_cannot_be_read():
    with pytest.raises(SQLExpressionError, match=r'^Rule 1 cannot be applied: qty(.*\n)It cannot be read \(it is too long'):
        rows_matched_by_apply_rules('flag', ' or '.join(['qty == 1'] * 3000))
    with mock.patch.object(pd.DataFrame, 'query', side_effect=SyntaxError('too many nested parentheses')), \
            pytest.raises(SQLExpressionError, match=r'It cannot be read \(too many nested parentheses\)'):
        rows_matched_by_apply_rules('flag')


@pytest.mark.parametrize('raise_exceptions', [True, False])
def test_a_refusal_names_the_rule_and_leaves_nothing_applied(raise_exceptions):
    source = rule_source()
    rules = pd.DataFrame({
        'id': ['A0001', 'B0002'], 'condition': ['region == "north"', 'account.str.len() == 4'], 'value': 'hit', 'iteration': [1, 2]})
    with pytest.raises(SQLExpressionError) as refused:
        frame_manager.apply_rules(source, rules, rule_id_column='id', verbose=False, raise_exceptions=raise_exceptions)
    assert str(refused.value).startswith('Rule B0002 cannot be applied: account.str.len() == 4\n')
    assert '.isin' in str(refused.value) and '.str.startswith' in str(refused.value)
    assert '`True` and `False`' in str(refused.value), 'a rule cannot write true and false'
    pd.testing.assert_frame_equal(source, rule_source())


def test_apply_rule_refuses_before_it_applies_the_rules_ahead():
    source = rule_source()
    with pytest.raises(SQLExpressionError, match='^Rule 2 cannot be applied: abs'):
        frame_manager.apply_rule(source, [{'condition': 'flag', 'value': 'a'}, {'condition': 'abs(amount) > 1', 'value': 'b'}])
    pd.testing.assert_frame_equal(source, rule_source())


def test_apply_rule_takes_its_rules_from_a_generator():
    matched = frame_manager.apply_rule(rule_source(), ({'condition': rule, 'value': 'hit'} for rule in ['flag']))
    assert matched.index.tolist() == [0, 2]


def test_a_rule_on_a_missing_column_still_matches_nothing_unless_exceptions_are_raised():
    rules = pd.DataFrame({'condition': ['missing == "north"', 'region == "north"'], 'value': ['a', 'b']})
    mapped, _ = frame_manager.apply_rules(rule_source(), rules, verbose=False)
    assert mapped['value'].tolist() == ['b', '', '', '']
    with pytest.raises(pd.errors.UndefinedVariableError, match='missing'):
        frame_manager.apply_rules(rule_source(), rules, verbose=False, raise_exceptions=True)


@pytest.mark.parametrize('blank', [None, '', 'nan', np.nan])
def test_a_blank_rule_still_matches_every_row(blank):
    mapped, _ = frame_manager.apply_rules(
        rule_source(), pd.DataFrame({'condition': [blank], 'value': 'hit'}), verbose=False, raise_exceptions=True)
    assert mapped['value'].tolist() == ['hit'] * 4


def test_every_listed_test_answers_for_each_row():
    """True or false, or the text of a column's own text."""
    column = rule_source()['region']
    arguments = {
        'between': ('a', 'z'), 'isin': (['north'],), 'replace': ('n', 's'), 'zfill': (9,),
        **dict.fromkeys(('eq', 'ge', 'gt', 'le', 'lt', 'ne', 'contains', 'endswith', 'fullmatch', 'match', 'startswith',
                         'removeprefix', 'removesuffix'), ('n',)),
    }
    for owner, names in ((column, frame_manager._RULE_TESTS), (column.str, frame_manager._RULE_TEXT_METHODS)):
        for name in names:
            answer = getattr(owner, name)(*arguments.get(name, ()))
            assert answer.index.equals(column.index), name
            assert answer.map(type).isin([bool] if owner is column else [bool, str]).all(), name


def test_an_empty_set_of_rules_needs_no_columns():
    mapped, _ = frame_manager.apply_rules(rule_source(), pd.DataFrame(), verbose=False)
    assert mapped['value'].tolist() == [''] * 4


@pytest.mark.parametrize('name', ['include_once', 'of_the_module'])
def test_a_rule_is_given_the_frame_and_nothing_else(name):
    """Not what the function that runs it holds, nor its module, whatever the check lets through."""
    rule = f'region != "" and @{name} == True'
    with mock.patch.object(frame_manager, '_check_rules'), mock.patch.object(frame_manager, 'of_the_module', True, create=True):
        assert rows_matched_by_apply_rule(rule) == []
        with pytest.raises(pd.errors.UndefinedVariableError, match=name):
            rows_matched_by_apply_rules(rule)


if __name__ == '__main__':
    unittest.TestProgram()

# verbose testing
# suite = unittest.TestLoader().loadTestsFromTestCase(TestFrameManager)
# unittest.TextTestRunner(verbosity=2).run(suite)
