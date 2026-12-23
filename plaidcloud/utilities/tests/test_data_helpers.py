# coding=utf-8
"""Contract tests for data_helpers: the optional IPython import, and clean_frame."""

import datetime
import decimal
import importlib
import sys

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
