# coding=utf-8
"""Contract tests for data_helpers: the optional IPython import, and clean_frame."""

import datetime
import decimal
import importlib
import sys
from unittest import mock

import numpy as np
import pandas as pd
import pytest

from plaidcloud.utilities import data_helpers


def _block_ipython(monkeypatch):
    """Make `import IPython...` fail, as if the optional [jupyter] extra were not installed."""
    monkeypatch.setitem(sys.modules, 'IPython', None)
    monkeypatch.setitem(sys.modules, 'IPython.core', None)
    monkeypatch.setitem(sys.modules, 'IPython.core.display', None)


def test_data_helpers_imports_without_ipython(monkeypatch):
    """The module must import with IPython absent -- it is an optional extra, not a base dep."""
    _block_ipython(monkeypatch)
    monkeypatch.delitem(sys.modules, 'plaidcloud.utilities.data_helpers', raising=False)
    importlib.import_module('plaidcloud.utilities.data_helpers')


def test_jupyter_table_without_ipython_raises_actionable_error(monkeypatch):
    """Calling jupyter_table without IPython points the caller at the [jupyter] extra."""
    _block_ipython(monkeypatch)
    with pytest.raises(ImportError, match=r'plaidcloud-utilities\[jupyter\]'):
        data_helpers.jupyter_table('<b>hi</b>')


def test_clean_frame_returns_every_cell_that_is_not_bytes_as_it_is():
    cells = [
        'East', 'Zürich', '東京', 'a "quoted\n"', '', None, np.nan, pd.NaT, 7, 1.5, True,
        decimal.Decimal('1.10'), datetime.date(2026, 12, 23), pd.Timestamp('2026-12-23'), ['a', 'b'], b'\xff\xfe',
    ]
    df = pd.DataFrame({'mixed': pd.Series(cells, dtype=object), 'n': range(len(cells))})
    cleaned = data_helpers.clean_frame(df)
    assert all(after is before for after, before in zip(cleaned['mixed'], cells, strict=True))
    assert list(cleaned.dtypes) == [object, np.int64]


@pytest.mark.parametrize('cells', [[1, 2], [1, None], [datetime.datetime(2026, 12, 23), None]])
def test_clean_frame_keeps_an_object_column_an_object_column(cells):
    df = pd.DataFrame({'a': pd.Series(cells, dtype=object)})
    cleaned = data_helpers.clean_frame(df)
    assert cleaned['a'].dtype == object
    assert all(after is before for after, before in zip(cleaned['a'], cells, strict=True))


def test_clean_frame_decodes_utf8_bytes_in_the_frame_it_is_given():
    df = pd.DataFrame({'city': ['Zürich'.encode(), None, b'East']}, index=[5, 5, 6])
    assert data_helpers.clean_frame(df) is df
    assert list(df['city']) == ['Zürich', None, 'East']
    assert list(df.index) == [5, 5, 6]


def test_clean_frame_reads_columns_that_share_a_name_separately():
    df = pd.DataFrame([[b'left', 1, 'right']], columns=['x', 'n', 'x'])
    cleaned = data_helpers.clean_frame(df)
    assert list(cleaned.columns) == ['x', 'n', 'x']
    assert list(cleaned.iloc[0]) == ['left', 1, 'right']


@pytest.mark.parametrize('columns', [[], ['a', 'b'], ['a', 'a']])
def test_clean_frame_keeps_the_columns_of_an_empty_frame(columns):
    cleaned = data_helpers.clean_frame(pd.DataFrame(columns=columns))
    assert cleaned.empty
    assert list(cleaned.columns) == columns


def test_text_as_object_holds_missing_text_as_none_and_leaves_other_columns():
    df = pd.DataFrame([['a', 1.5, None], [None, None, 'b']], columns=['x', 'n', 'x'], index=[5, 5])
    held = data_helpers.text_as_object(df)
    assert list(held.columns) == ['x', 'n', 'x']
    assert list(held.dtypes) == [object, float, object]
    assert [list(held.iloc[:, position]) for position in (0, 2)] == [['a', None], [None, 'b']]
    assert list(held.index) == [5, 5]


def test_text_as_object_keeps_nan_in_a_column_that_is_already_object():
    df = pd.DataFrame({'mixed': pd.Series(['a', None, np.nan], dtype=object)})
    assert data_helpers.text_as_object(df) is df


def test_a_text_table_labels_and_prints_text_as_text():
    table = data_helpers.get_text_table(pd.DataFrame({'code': ['0004', None], 'n': [1, 2]}))
    assert 'code::str' in table
    assert '0004' in table
    assert 'None' in table and 'nan' not in table


def test_a_worksheet_takes_text_with_a_leading_quote_so_that_excel_keeps_its_zeros():
    sheet = mock.MagicMock()
    with mock.patch.object(data_helpers, '_get_wb'), mock.patch.object(data_helpers, '_set_wb_visibility'), \
            mock.patch.object(data_helpers, '_get_sheet', return_value=sheet):
        data_helpers.to_xl(pd.DataFrame({'code': ['0004', None]}), book='book.xlsx')
    assert list(sheet.range.return_value.options.return_value.value['code']) == ["'0004", "'None"]
