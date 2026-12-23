"""What rules, lookups and saves give today, which must not depend on the pandas installed.

pandas 3 renames the dtype of a text column, reads a missing text value back as `nan`, and keeps times in microseconds.
So these compare values, nulls, the order of rows and what reaches the warehouse, and seldom a dtype or which null it is.
"""

from datetime import datetime
from io import BytesIO, StringIO
from unittest import mock

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from plaidcloud.utilities import frame_manager
from plaidcloud.utilities.tests.pandas_3 import ON_PANDAS_3, dtype_name
from plaidcloud.utilities.tests.test_query import make_connection, make_mock_rpc


def rows(frame):
    """Each row as a tuple of its index then its values, with None for every kind of null."""
    return [tuple(None if pd.isna(value) else value for value in row) for row in frame.itertuples(name=None)]


def sales_frame():
    return pd.DataFrame({'region': ['north', 'south', None, ''], 'amount': [1.5, -2.0, 3.0, 0.0]})


def rule_table(**columns):
    return pd.DataFrame({'condition': ['region == "north"', 'amount > 1'], 'value': ['N', 'big']} | columns)


def apply_rules_raising(source, rules, **options):
    return frame_manager.apply_rules(source, rules, raise_exceptions=True, **options)


@pytest.mark.parametrize('verbose', [True, False])
def test_a_record_takes_the_first_rule_it_matches(verbose):
    mapped, summary = apply_rules_raising(sales_frame(), rule_table(), verbose=verbose, unmatched_rule='NONE')
    assert list(mapped.columns) == ['region', 'amount', 'log', 'value']
    assert rows(mapped) == [
        (0, 'north', 1.5, '', 'N'),
        (1, 'south', -2.0, '', ''),
        (2, None, 3.0, '', 'big'),
        (3, '', 0.0, '', ''),
    ]
    assert list(summary.columns) == [
        'row_num', 'iteration', 'input_records', 'matched_records', 'condition', 'value', 'rule']
    assert rows(summary) == [
        (0, 0, 1, 4, 1, 'region == "north"', 'N', None),
        (1, 1, 1, 3, 1, 'amount > 1', 'big', None),
        (2, 2, 1, 2, 2, None, None, 'NONE'),
    ]


@pytest.mark.parametrize('verbose', [True, False])
def test_a_record_can_take_every_rule_it_matches(verbose):
    rules = rule_table(condition=['amount > 1', 'region == "north"'], value=['big', 'N'])
    mapped, summary = apply_rules_raising(sales_frame(), rules, include_once=False, verbose=verbose)
    assert rows(mapped) == [
        (0, 'north', 1.5, '', 'big'),
        (2, None, 3.0, '', 'big'),
        (0, 'north', 1.5, '', 'N'),
    ]
    assert rows(summary[['input_records', 'matched_records', 'rule']]) == [
        (0, 4, 2, None), (1, 4, 1, None), (2, 3, 3, 'UNMATCHED')]


@pytest.mark.parametrize('include_once, columns_left', [
    (True, ['region', 'amount', 'log', 'value']),
    (False, ['region', 'amount', 'include', 'log', 'value']),
])
def test_rules_change_the_frame_they_are_given(include_once, columns_left):
    source = sales_frame()
    mapped, _ = apply_rules_raising(source, rule_table(), include_once=include_once)
    assert (mapped is source) == include_once
    assert list(source.columns) == columns_left


def test_no_record_matching_any_rule_leaves_the_columns_and_no_rows():
    mapped, summary = apply_rules_raising(sales_frame(), rule_table(condition=['amount > 98', 'amount > 99']), include_once=False)
    assert list(mapped.columns) == ['region', 'amount', 'log', 'value']
    assert rows(mapped) == []
    assert rows(summary[['input_records', 'matched_records']]) == [(0, 4, 0), (1, 4, 0), (2, 0, 0)]


def test_rules_stop_once_every_record_is_taken():
    mapped, summary = apply_rules_raising(sales_frame(), rule_table(condition=['amount > -9', 'amount > 1']))
    assert list(mapped['value']) == ['N', 'N', 'N', 'N']
    assert rows(summary[['input_records', 'matched_records']]) == [(0, 4, 4), (1, 0, 0)]


def test_a_source_without_rows_stays_without_rows():
    mapped, _ = apply_rules_raising(sales_frame().iloc[:0], rule_table())
    assert list(mapped.columns) == ['region', 'amount', 'log', 'value']
    assert rows(mapped) == []


def test_each_iteration_offers_every_record_again_in_iteration_order():
    """Iterations 8 and 1, because a set of small numbers is already in order unless one is a multiple of its size."""
    rules = rule_table(id=['A', 'B'], iteration=[8, 1])
    mapped, summary = apply_rules_raising(sales_frame(), rules, show_rules=True, rule_id_column='id')
    assert rows(mapped[['rule_number', 'rule_id', 'value']]) == [
        (0, '1, 0', 'B, A', 'N'),
        (1, '', '', ''),
        (2, '1', 'B', 'big'),
        (3, '', '', ''),
    ]
    assert rows(summary[['row_num', 'iteration', 'input_records', 'matched_records']]) == [
        (0, 0, 1, 4, 2), (1, 1, 1, 2, 2), (2, 2, 8, 4, 1), (3, 3, 8, 3, 3)]


def test_rules_are_read_from_the_named_columns_and_numbered_by_position():
    rules = pd.DataFrame({'rule_text': ['region == "north"', 'amount > 1'], 'step': [8, 1], 'value': ['N', 'big']}, index=[7, 3])
    mapped, summary = apply_rules_raising(sales_frame(), rules, condition_column='rule_text', iteration_column='step', show_rules=True)
    assert rows(mapped[['rule_number', 'value']]) == [(0, '1, 0', 'N'), (1, '', ''), (2, '1', 'big'), (3, '', '')]
    assert rows(summary[['step', 'rule_text', 'rule']]) == [
        (0, 1, 'amount > 1', None), (1, 1, None, 'UNMATCHED'), (2, 8, 'region == "north"', None), (3, 8, None, 'UNMATCHED')]


def test_rule_details_name_the_rule_a_record_took():
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(id=['A', 'B']), show_rules=True, rule_id_column='id')
    assert list(mapped.columns) == ['region', 'amount', 'log', 'rule_number', 'rule', 'rule_id', 'value']
    assert rows(mapped[['rule_number', 'rule', 'rule_id']]) == [
        (0, '0', '', 'A'), (1, '', '', ''), (2, '1', '', 'B'), (3, '', '', '')]


def test_rule_details_without_a_rule_id_column_hold_the_index_of_the_record():
    """Not a rule's id, as the name suggests. This is what it does today."""
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(), show_rules=True)
    assert rows(mapped[['rule_number', 'rule_id']]) == [(0, '0', 0), (1, '', 1), (2, '1', 2), (3, '', 3)]


@pytest.mark.parametrize('ids, options, rule_ids', [
    (['A', 'B'], {'rule_id_column': 'id'}, ['A', 'B', 'B']),
    ([7, 8], {'rule_id_column': 'id'}, [7, 8, 8]),
    (['A', 'B'], {}, [0, 0, 2]),
])
def test_rule_details_when_a_record_can_take_every_rule(ids, options, rule_ids):
    """`rule_number` is then the index of the record, not of the rule. This is what it does today."""
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(id=ids), include_once=False, show_rules=True, **options)
    assert rows(mapped[['rule_number', 'rule', 'value']]) == [(0, 0, '', 'N'), (0, 0, '', 'big'), (2, 2, '', 'big')]
    assert list(mapped['rule_id']) == rule_ids


def test_every_target_column_is_written():
    rules = rule_table(value=['N', 'big'], account=['4000', '5000'])
    mapped, _ = apply_rules_raising(sales_frame(), rules, target_columns=['value', 'account'])
    assert rows(mapped[['value', 'account']]) == [(0, 'N', '4000'), (1, '', ''), (2, 'big', '5000'), (3, '', '')]


def test_a_target_column_the_source_has_keeps_its_values_where_no_rule_matches():
    mapped, _ = apply_rules_raising(sales_frame().assign(value=['a', None, 'c', 'd']), rule_table())
    assert list(mapped.columns) == ['region', 'amount', 'value', 'log']
    assert rows(mapped[['value']]) == [(0, 'N'), (1, None), (2, 'big'), (3, 'd')]


@pytest.mark.parametrize('blank', ['', 'None', 'nan', None])
def test_a_rule_without_a_value_leaves_the_target_blank(blank):
    mapped, summary = apply_rules_raising(sales_frame(), rule_table(value=['N', blank]))
    assert rows(mapped[['value']]) == [(0, 'N'), (1, ''), (2, ''), (3, '')]
    assert list(summary['matched_records']) == [1, 1, 2]


def test_a_rule_can_write_a_number():
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(value=[1, 2]))
    assert rows(mapped[['value']]) == [(0, 1), (1, ''), (2, 2), (3, '')]


def test_a_rule_missing_its_number_writes_a_null():
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(value=[1, None]))
    assert rows(mapped[['value']]) == [(0, 1), (1, ''), (2, None), (3, '')]


@pytest.mark.parametrize('include_once', [True, False])
@pytest.mark.parametrize('held, written, dtype', [
    ([1.5, 2.5, 3.5, 4.5], 'N', object),
    ([1, 2, 3, 4], 'N', object),
    ([1, 2, 3, 4], 2.5, float),
    ([1, 2, 3, 4], 9, int),
    ([True, False, True, False], 9, object),
    (['a', 'b', 'c', 'd'], 9, object),
])
def test_a_target_column_of_another_type_takes_what_a_rule_writes(held, written, dtype, include_once):
    rules = pd.DataFrame({'condition': ['region == "north"', 'region == "south"'], 'value': [written, written]})
    mapped, _ = apply_rules_raising(sales_frame().assign(value=held), rules, include_once=include_once)
    assert list(mapped['value'])[:2] == [written, written]
    assert list(mapped['value'])[2:] == (held[2:] if include_once else [])
    assert mapped['value'].dtype == dtype


@pytest.mark.parametrize('condition', ['region.str.startswith("n")', 'not region.str.startswith("n")'])
def test_a_text_condition_that_does_not_say_what_missing_text_is_cannot_run(condition):
    with pytest.raises((ValueError, TypeError)):
        apply_rules_raising(sales_frame(), pd.DataFrame({'condition': [condition], 'value': ['hit']}))


def test_a_condition_reads_categorical_text_as_it_reads_text():
    sales = pd.DataFrame({'region': pd.Categorical(['north', 'south', None])})
    mapped, _ = apply_rules_raising(sales, pd.DataFrame({'condition': ['region.str.isupper() == False'], 'value': ['hit']}))
    assert list(mapped['value']) == ['hit', 'hit', '']
    with pytest.raises(ValueError):
        apply_rules_raising(sales, pd.DataFrame({'condition': ['region.str.startswith("n")'], 'value': ['hit']}))


@pytest.mark.parametrize('condition, matched', [
    ('region.eq(area)', [0, 2]),
    ('region.ne(area)', [1, 3]),
    ('region.str.isupper() == False', [0, 1, 3]),
    ('region.str.startswith("n")', []),
    ('not region.str.startswith("n")', []),
])
def test_a_single_rule_tells_missing_text_from_blank_text(condition, matched):
    """The last two cannot run where text is missing, which `apply_rule` logs before it passes over the rule."""
    sales = sales_frame().assign(area=['north', 'x', None, 'y'])
    assert sorted(frame_manager.apply_rule(sales, [{'condition': condition, 'value': 'hit'}]).index) == matched


@pytest.mark.parametrize('held, written, dtype', [
    ('int8', 1000, 'int16'), ('int8', 1000.0, 'int16'), ('int8', 0.5, 'float64'), ('uint8', -1, 'int16'), ('int32', 2**40, 'int64'), ('int8', np.nan, 'float64'),
    ('int8', np.float32(0.5), 'float32'), ('int8', 1 + 2j, 'complex128'),
])
def test_a_small_number_column_grows_only_as_far_as_a_rule_needs(held, written, dtype):
    target = pd.Series([1, 2, 3, 4], dtype=held)
    rules = pd.DataFrame({'condition': ['region == "north"'], 'value': pd.Series([written], dtype=object)})
    mapped, _ = apply_rules_raising(sales_frame().assign(value=target), rules)
    assert mapped['value'].dtype == dtype
    assert rows(mapped[['value']]) == [(0, None if pd.isna(written) else written), (1, 2), (2, 3), (3, 4)]


@pytest.mark.parametrize('held, dtype', [(['a', 'b', 'a', 'b'], 'category'), ([1, 2, 3, 4], 'Int64'), ([True, False, True, False], 'boolean')])
def test_a_column_of_a_fixed_kind_refuses_what_it_cannot_hold(held, dtype):
    with pytest.raises(TypeError):
        apply_rules_raising(sales_frame().assign(value=pd.Series(held, dtype=dtype)), rule_table())


@pytest.mark.parametrize('blank', [None, '', np.nan, 'nan'])
def test_a_rule_without_a_condition_takes_every_record_left(blank):
    mapped, _ = apply_rules_raising(sales_frame(), rule_table(condition=['region == "north"', blank]))
    assert list(mapped['value']) == ['N', 'big', 'big', 'big']


@pytest.mark.parametrize('condition, matched', [
    ('region == ""', [3]),
    ('region != ""', [0, 1, 2]),
    ('region != "north"', [1, 2, 3]),
    ('region == None', []),
    ('region.isnull()', [2]),
    ('region.notnull()', [0, 1, 3]),
    ('region in ["north", ""]', [0, 3]),
    ('region not in ["north", ""]', [1, 2]),
    ('region.isin(["south", ""])', [1, 3]),
    ('region > "a"', [0, 1]),
    ('region < "p"', [0, 3]),
    ('region.str.upper() == "NORTH"', [0]),
    ('region.str.contains("o", na=False)', [0, 1]),
    ('region.str.isupper() == False', [0, 1, 3]),
    ('region.eq(area)', [0, 2]),
    ('region.ne(area)', [1, 3]),
])
def test_a_condition_tells_missing_text_from_blank_text(condition, matched):
    sales = sales_frame().assign(area=['north', 'x', None, 'y'])
    mapped, _ = apply_rules_raising(sales, pd.DataFrame({'condition': [condition], 'value': ['hit']}))
    assert mapped.index[mapped['value'] == 'hit'].tolist() == matched


def test_a_rule_that_cannot_run_is_raised():
    with pytest.raises(pd.errors.UndefinedVariableError, match="name 'missing' is not defined"):
        apply_rules_raising(sales_frame(), rule_table(condition=['missing == 1', 'amount > 1']))


@pytest.mark.parametrize('show_rules, logged', [(True, "<name 'missing' is not defined ::: >"), (False, '')])
def test_a_rule_that_cannot_run_is_logged_and_passed_over(show_rules, logged):
    logger = mock.Mock()
    mapped, summary = frame_manager.apply_rules(
        sales_frame(), rule_table(condition=['missing == 1', 'amount > 1']), show_rules=show_rules, logger=logger)
    assert rows(mapped[['value', 'log']]) == [(0, 'big', logged), (1, '', logged), (2, 'big', logged), (3, '', logged)]
    assert list(summary['matched_records']) == [0, 2, 2]
    logger.exception.assert_called_once_with(
        "EXCEPTION  (rule_num 0) missing == 1 error: name 'missing' is not defined")


def test_every_rule_that_cannot_run_is_logged():
    mapped, _ = frame_manager.apply_rules(
        sales_frame(), rule_table(condition=['missing == 1', 'absent == 1']), show_rules=True, logger=mock.Mock())
    assert set(mapped['log']) == {"<name 'absent' is not defined ::: <name 'missing' is not defined ::: >>"}


def orders_frame():
    return pd.DataFrame({'code': ['a', None, '', 'b', 'z'], 'n': [1, 2, 3, 4, 5]})


def names_frame():
    return pd.DataFrame({
        'code': ['a', None, '', 'b', 'b'],
        'name': ['A', 'missing', 'blank', 'first', None],
        'n': [10, 20, 30, 40, 50],
    })


@pytest.mark.parametrize('on', ['code', ['code']])
def test_lookup_keeps_every_record_and_matches_missing_and_blank_keys(on):
    assert rows(frame_manager.lookup(orders_frame(), names_frame().drop(columns='n'), on)) == [
        (0, 'a', 1, 'A'),
        (1, None, 2, 'missing'),
        (2, '', 3, 'blank'),
        (3, 'b', 4, 'first'),
        (4, 'z', 5, None),
    ]


def test_lookup_matches_a_missing_key_whichever_null_it_is():
    found = frame_manager.lookup(orders_frame().assign(code=['a', np.nan, '', 'b', 'z']), names_frame(), 'code', keep_columns=['name'])
    assert list(found['name'][:4]) == ['A', 'missing', 'blank', 'first']


def test_lookup_can_take_the_last_of_several_matches():
    found = frame_manager.lookup(orders_frame(), names_frame(), 'code', keep_columns=['name'], keep='last')
    assert rows(found[['name']]) == [(0, 'A'), (1, 'missing'), (2, 'blank'), (3, None), (4, None)]


def test_lookup_suffixes_a_column_both_frames_have():
    assert list(frame_manager.lookup(orders_frame(), names_frame(), 'code').columns) == ['code', 'n_x', 'name', 'n_y']


@pytest.mark.parametrize('options', [
    {'exclude_duplicate_columns': True},
    {'keep_columns': ['name']},
    {'keep_columns': ['name'], 'exclude_duplicate_columns': True},
    {'keep_columns': ['name', 'n'], 'exclude_duplicate_columns': True},
    {'keep_columns': ['code', 'name'], 'exclude_duplicate_columns': True},
])
def test_lookup_can_leave_out_columns_but_never_the_key(options):
    found = frame_manager.lookup(orders_frame().assign(year=2026), names_frame(), 'code', **options)
    assert list(found.columns) == ['code', 'n', 'year', 'name']
    assert rows(found)[:2] == [(0, 'a', 1, 2026, 'A'), (1, None, 2, 2026, 'missing')]


@pytest.mark.parametrize('left_on, right_on', [('code', 'key'), (['code'], ['key'])])
def test_lookup_drops_the_looked_up_key_when_it_has_another_name(left_on, right_on):
    found = frame_manager.lookup(orders_frame(), names_frame().rename(columns={'code': 'key'}), left_on, right_on, keep_columns=['name'])
    assert list(found.columns) == ['code', 'n', 'name']
    assert rows(found)[1:3] == [(1, None, 2, 'missing'), (2, '', 3, 'blank')]


def test_lookup_on_several_columns_matches_them_all():
    source = pd.DataFrame({'code': ['a', 'a', None], 'year': [2025, 2026, 2026]})
    lookup_frame = pd.DataFrame({'code': ['a', 'a', None], 'year': [2026, 2025, 2026], 'name': ['new', 'old', 'missing']})
    assert rows(frame_manager.lookup(source, lookup_frame, ['code', 'year'])) == [
        (0, 'a', 2025, 'old'), (1, 'a', 2026, 'new'), (2, None, 2026, 'missing')]


def test_lookup_drops_only_the_key_that_has_another_name():
    source = pd.DataFrame({'code': ['a', None], 'year': [2025, 2026]})
    lookup_frame = pd.DataFrame({'code': ['a', None], 'period': [2025, 2026], 'name': ['A', 'missing']})
    found = frame_manager.lookup(source, lookup_frame, ['code', 'year'], ['code', 'period'])
    assert list(found.columns) == ['code', 'year', 'name']
    assert rows(found) == [(0, 'a', 2025, 'A'), (1, None, 2026, 'missing')]


def test_lookup_keeps_the_column_of_the_source_when_the_key_shares_its_name():
    source = pd.DataFrame({'child': ['x', 'y'], 'parent': ['p', None]})
    lookup_frame = pd.DataFrame({'parent': ['x', 'y'], 'top': ['p', None], 'level': [1, 2]})
    found = frame_manager.lookup(source, lookup_frame, ['child', 'parent'], ['parent', 'top'])
    assert list(found.columns) == ['child', 'parent', 'level']
    assert rows(found) == [(0, 'x', 'p', 1), (1, 'y', None, 2)]


def test_lookup_can_match_two_columns_to_one_key():
    source = pd.DataFrame({'debit': ['a', 'a', None], 'credit': ['a', 'b', None]})
    found = frame_manager.lookup(source, names_frame().rename(columns={'code': 'key'}), ['debit', 'credit'], ['key', 'key'],
                                 keep_columns=['name'])
    assert list(found.columns) == ['debit', 'credit', 'name']
    assert rows(found) == [(0, 'a', 'a', 'A'), (1, 'a', 'b', None), (2, None, None, 'missing')]


def test_lookup_repeats_a_record_when_its_missing_key_is_looked_up_as_both_none_and_nan():
    """Only a column held as `object` can hold both. Text is held as `object` on pandas 2, unasked."""
    lookup_frame = pd.DataFrame({'code': pd.Series(['a', None, np.nan], dtype=object), 'name': ['A', 'none', 'nan']})
    found = frame_manager.lookup(orders_frame()[['code']][:2], lookup_frame, 'code')
    assert rows(found) == [(0, 'a', 'A'), (1, None, 'none'), (2, None, 'nan')]


def test_lookup_changes_neither_frame():
    source, lookup_frame = orders_frame(), names_frame().rename(columns={'code': 'key'})
    frame_manager.lookup(source, lookup_frame, 'code', 'key', keep_columns=['name'])
    pd.testing.assert_frame_equal(source, orders_frame())
    pd.testing.assert_frame_equal(lookup_frame, names_frame().rename(columns={'code': 'key'}))


def repeats_frame():
    return pd.DataFrame({'code': ['a', None, None, '', 'a', 'a'], 'n': [1, 2, 2, 2, 1, 3]})


@pytest.mark.parametrize('options, kept', [
    ({}, [0, 1, 3, 5]),
    ({'keep': 'last'}, [2, 3, 4, 5]),
    ({'keep': False}, [3, 5]),
    ({'columns': ['code']}, [0, 1, 3]),
    ({'columns': ['n'], 'keep': 'last'}, [3, 4, 5]),
])
def test_distinct_treats_missing_text_as_a_value_and_blank_text_as_another(options, kept):
    unique = frame_manager.distinct(repeats_frame(), **options)
    assert rows(unique) == [rows(repeats_frame())[position] for position in kept]


def test_distinct_on_several_columns_takes_none_and_nan_for_one_value():
    unique = frame_manager.distinct(pd.DataFrame({'code': [None, np.nan], 'n': [1, 1]}))
    assert rows(unique) == [(0, None, 1)]


def test_distinct_on_one_column_takes_none_and_nan_for_two_values():
    """Only a column held as `object` can hold both. Text is held as `object` on pandas 2, unasked."""
    unique = frame_manager.distinct(pd.DataFrame({'code': pd.Series(['a', None, np.nan], dtype=object)}))
    assert rows(unique) == [(0, 'a'), (1, None), (2, None)]


def test_distinct_in_place_changes_the_frame_and_returns_nothing():
    frame = repeats_frame()
    assert frame_manager.distinct(frame, inplace=True) is None
    assert list(frame.index) == [0, 1, 3, 5]


class Warehouse:
    """A connection that keeps what a save sends: the table it creates, and the Parquet file it loads."""

    def __init__(self):
        self.rpc = make_mock_rpc()
        self.rpc.analyze.table.table_meta.side_effect = lambda **_: self.created['columns']
        self.rpc.analyze.table.create_data_load.return_value = {'load_type': 'parquet', 'upload_path': 'staged'}
        self.connection = make_connection(rpc=self.rpc)
        self.connection._upload = self._keep_the_file

    def _keep_the_file(self, table_id, load_type, upload_path, file):
        self.parquet = BytesIO(file.read())

    @property
    def created(self):
        return self.rpc.analyze.table.create.call_args.kwargs

    @property
    def load(self):
        return self.rpc.analyze.table.execute_data_load.call_args.kwargs


COLUMN_DTYPES = [
    ('text', 'text'), ('no_text', 'text'), ('number', 'numeric'), ('whole', 'bigint'), ('whole_or_null', 'bigint'),
    ('flag', 'boolean'), ('moment', 'timestamp'),
]


def every_kind_of_column_a_save_takes():
    return pd.DataFrame({
        'text': ['a', None, '', 'nan'],
        'no_text': [None, None, None, None],
        'number': [1.5, None, 0.0, -2.0],
        'whole': [1, 2, 3, 4],
        'whole_or_null': pd.array([1, None, 3, 4], dtype='Int64'),
        'flag': [True, False, True, False],
        'moment': pd.to_datetime(['2026-01-01 10:20:30', None, '2025-01-01 00:00:00', '1999-12-31 23:59:59']),
    })


@pytest.mark.parametrize('append', [False, True])
def test_save_creates_the_table_and_loads_every_value_and_null(append):
    warehouse = Warehouse()
    frame_manager.save(every_kind_of_column_a_save_takes(), '/reports/monthly', conn=warehouse.connection, append=append)

    assert (warehouse.created['path'], warehouse.created['name']) == ('/reports', 'monthly')
    assert [(column['id'], column['dtype']) for column in warehouse.created['columns']] == COLUMN_DTYPES
    assert [(column['id'], column['dtype']) for column in warehouse.load['meta']] == COLUMN_DTYPES
    assert warehouse.load['append'] == append
    assert pq.read_table(warehouse.parquet).to_pydict() == {
        'text': ['a', None, '', 'nan'],
        'no_text': [None, None, None, None],
        'number': [1.5, None, 0.0, -2.0],
        'whole': [1, 2, 3, 4],
        'whole_or_null': [1, None, 3, 4],
        'flag': [True, False, True, False],
        'moment': [datetime(2026, 1, 1, 10, 20, 30), None, datetime(2025, 1, 1), datetime(1999, 12, 31, 23, 59, 59)],
    }


@pytest.mark.parametrize('options, passed_on', [
    ({}, {'append': False, 'chunk_size': 500000}),
    ({'append': True, 'chunk_size': 10}, {'append': True, 'chunk_size': 10}),
])
def test_save_replaces_the_table_unless_told_to_append(options, passed_on):
    connection = make_connection()
    frame = every_kind_of_column_a_save_takes()
    with mock.patch.object(connection, 'bulk_insert_dataframe') as bulk_insert:
        frame_manager.save(frame, 'monthly', conn=connection, **options)
    table, loaded = bulk_insert.call_args.args
    assert table.id == 'analyzetable_newid'
    assert loaded is frame
    assert bulk_insert.call_args.kwargs == passed_on


def test_save_without_a_connection_uses_the_configured_project():
    warehouse = Warehouse()
    with (
        mock.patch.object(frame_manager, 'Connect', return_value=mock.Mock(project_id='configured')),
        mock.patch.object(frame_manager, 'Connection', return_value=warehouse.connection) as connection,
    ):
        frame_manager.save(every_kind_of_column_a_save_takes(), 'monthly')
    connection.assert_called_once_with(project='configured')
    assert warehouse.created['name'] == 'monthly'


def test_save_without_a_connection_or_a_configuration_returns_false():
    with mock.patch.object(frame_manager, 'Connect', side_effect=FileNotFoundError('plaid.conf')):
        assert frame_manager.save(every_kind_of_column_a_save_takes(), 'monthly') is False


@pytest.mark.parametrize('values, written', [
    (pd.to_datetime(['2026-01-01 10:20:30', None]), ['c::timestamp', '2026-01-01 10:20:30', '""']),
    (pd.to_timedelta(['1 days', None]), ['c::interval', '1 days', '""']),
])
def test_a_typed_psv_keeps_times_and_durations(values, written):
    file = StringIO()
    frame_manager.save_typed_psv(pd.DataFrame({'c': values}), file)
    assert file.getvalue().splitlines() == written
    file.seek(0)
    assert rows(frame_manager.load_typed_psv(file)) == [(0, values[0]), (1, None)]


def test_summarize_counts_text_and_totals_numbers_with_missing_text_as_a_group():
    sales = pd.DataFrame({'region': ['n', 's', None, 'n'], 'code': ['1', '2', '3', '1'], 'amount': [1, 2, 3, 4]})
    assert rows(frame_manager.summarize(sales, 'region', ['code', 'amount'])) == [(0, '', 1, 3), (1, 'n', 1, 5), (2, 's', 1, 2)]


@pytest.mark.parametrize('keys, groups', [
    ([1.0, None, 1.0], ['1.0', 'nan']),
    (pd.to_datetime(['2026-01-01', None, '2026-01-01']), ['2026-01-01', 'NaT']),
    (pd.Series([1, None, 1], dtype='Int64'), ['1', '<NA>']),
])
def test_summarize_keeps_the_rows_whose_key_is_missing_in_a_group_of_their_own(keys, groups):
    summary = frame_manager.summarize(pd.DataFrame({'key': keys, 'amount': [1, 2, 3]}), 'key', 'amount')
    assert dict(zip(summary['key'], summary['amount'])) == dict(zip(groups, [4, 2]))


@pytest.mark.parametrize('keys, groups', [
    ([1, None, 1], {'1': 4, 'nan': 2}),
    ([True, None, True], {'True': 4, 'nan': 2}),
    (pd.to_datetime(['2026-01-01', None, '2026-01-01']), {'2026-01-01': 4}),
    (pd.to_timedelta(['1 days', None, '1 days']), {'1 days': 4}),
])
@pytest.mark.filterwarnings('ignore:The default of observed=False:FutureWarning')
def test_summarize_names_a_categorical_key_and_drops_a_missing_time(keys, groups):
    summary = frame_manager.summarize(pd.DataFrame({'key': pd.Categorical(keys), 'amount': [1, 2, 3]}), 'key', 'amount')
    assert dict(zip(summary['key'], summary['amount'])) == groups


@pytest.mark.parametrize('spans', [pd.to_timedelta(['1 days', '2 days']), pd.to_datetime(['1970-01-02', '1970-01-03'])])
def test_summarize_totals_times_in_nanoseconds_whatever_unit_they_are_held_in(spans):
    units = ['s', 'ms', 'us', 'ns']
    frame = pd.DataFrame({'key': ['a', 'a'], 'as_read': spans} | {unit: spans.as_unit(unit) for unit in units})
    summary = frame_manager.summarize(frame, 'key', ['as_read', *units])
    assert rows(summary) == [(0, 'a', *[3 * 24 * 60 * 60 * 10**9] * 5)]


def test_summarize_leaves_a_time_too_far_off_for_nanoseconds_in_its_own_unit():
    far_off = pd.Series(np.array(['3000-01-01'], dtype='datetime64[s]'))
    summary = frame_manager.summarize(pd.DataFrame({'key': ['a'], 'at': far_off}), 'key', 'at')
    assert rows(summary) == [(0, 'a', 32_503_680_000)]


def test_summarize_reads_a_date_too_far_off_for_nanoseconds():
    """pandas 2.3 holds it as a Python date, which is counted. pandas 3 holds it in microseconds, which are totalled."""
    summary = frame_manager.summarize(pd.DataFrame({'key': ['a'], 'at': [datetime(3000, 1, 1)]}), 'key', 'at')
    assert rows(summary) == [(0, 'a', 32_503_680_000_000_000 if ON_PANDAS_3 else 1)]


@pytest.mark.parametrize('new_values, dtype', [
    ({'bought': 1, 'sold': -1}, 'int64'),
    ({'bought': 1.5, 'sold': np.nan}, 'float64'),
    ({'bought': True, 'sold': False}, 'bool'),
    ({'bought': pd.Timestamp('2026-01-01'), 'sold': pd.NaT}, 'datetime64[ns]'),
    ({'bought': 1}, 'object'),
    ({'bought': 'b'}, 'object'),
    ({'bought': None}, 'object'),
])
def test_replace_gives_a_column_the_dtype_of_what_it_now_holds(new_values, dtype):
    trades = pd.DataFrame({'side': ['bought', 'sold'], 'note': ['bought', None]})
    one_column = frame_manager.replace_column(trades, 'side', new_values)
    every_column = frame_manager.replace(trades, new_values)

    expected = [None if pd.isna(new_values.get(side, side)) else new_values.get(side, side) for side in trades['side']]
    assert [side for _, side in rows(one_column[['side']])] == [side for _, side in rows(every_column[['side']])] == expected
    assert dtype_name(one_column['side']) == dtype_name(every_column['side']) == dtype
    assert list(one_column['note'])[:1] == ['bought']


def test_replace_reads_the_other_values_of_the_column_it_was_asked_about_only():
    held_as_objects = pd.DataFrame({'asked': [1, 2], 'not_asked': [1, 2], 'only_nones': [1, 2]}, dtype=object)
    replaced = frame_manager.replace(held_as_objects, {'asked': {'bought': 0}, 'only_nones': {'bought': None}})
    assert [dtype_name(replaced[name]) for name in replaced] == ['int64', 'object', 'object']


@pytest.mark.parametrize('counts', [[1, 2], [1, None]])
def test_a_table_result_holds_missing_text_as_none(counts):
    """With a missing whole number and without, because `table_result_to_df` has a second way to set the types."""
    result = {'meta': [{'id': 'city', 'dtype': 'text'}, {'id': 'n', 'dtype': 'integer'}], 'data': list(zip(['x', None], counts))}
    assert list(frame_manager.table_result_to_df(result)['city']) == ['x', None]


def allocated(**driver):
    drivers = pd.DataFrame({'cc': ['A', 'A', 'B'], 'prod': ['p', 'q', 'p'], 'drv': [1.0, 3.0, 2.0]} | driver)
    costs = pd.DataFrame({'cc': ['A', 'B', 'Z'], 'cost': [100.0, 50.0, 7.0]})
    result = frame_manager.allocate(mock.Mock(), costs, drivers, 'cost', ['cc'], 'drv', ['prod'], ['cc'])
    return rows(result[['cc', 'prod', 'cost', 'alloc_status']])


@pytest.mark.parametrize('driver', [[1.0, 3.0, 2.0], [1, 3, 2]])
def test_a_cost_is_split_by_its_drivers_and_one_without_a_driver_is_left_whole(driver):
    assert allocated(drv=driver) == [(0, 'A', 'q', 75.0, 1), (1, 'A', 'p', 25.0, 1), (2, 'B', 'p', 50.0, 1), (2, 'Z', None, 7.0, 0)]


def test_a_cost_missing_its_key_is_left_whole_and_its_key_is_none():
    drivers = pd.DataFrame({'cc': ['A'], 'prod': ['p'], 'drv': [1.0]})
    costs = pd.DataFrame({'cc': ['A', None], 'cost': [100.0, 50.0]})
    result = frame_manager.allocate(mock.Mock(), costs, drivers, 'cost', ['cc'], 'drv', ['prod'], ['cc'])
    assert list(zip(result['cc'], result['cost'])) == [('A', 100.0), (None, 50.0)]


def test_a_driver_missing_its_key_takes_no_share_of_a_cost():
    """This is what it does today. A driver whose key is blank text takes its share."""
    assert allocated(prod=['p', None, 'p'])[:2] == [(0, 'A', 'p', 100.0, 1), (1, 'B', 'p', 50.0, 1)]
    assert allocated(prod=['p', '', 'p'])[:2] == [(0, 'A', '', 75.0, 1), (1, 'A', 'p', 25.0, 1)]
