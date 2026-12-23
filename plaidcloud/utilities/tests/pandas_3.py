"""What the tests need to run on pandas 2.3 and on pandas 3."""

import pandas as pd
import pytest

ON_PANDAS_3 = int(pd.__version__.split('.')[0]) >= 3

_PANDAS_2_NAMES = {'str': 'object', 'datetime64[us]': 'datetime64[ns]', 'timedelta64[us]': 'timedelta64[ns]'}


def dtype_name(column: pd.Series) -> str:
    """The column's dtype as pandas 2 names it. pandas 3 calls text `str`, and keeps times in microseconds.

    For a test of which kind of column comes back. Whether the package accepts the new names is for other tests:
    `save_typed_psv` does not.
    """
    name = str(column.dtype)
    return _PANDAS_2_NAMES.get(name, name) if ON_PANDAS_3 else name


def fails_on_pandas_3(reason: str, raises: type[Exception]) -> pytest.MarkDecorator:
    """Marks a test of behaviour that pandas 3 changes and this package does not yet handle.

    Strict: on pandas 3 the test must fail, and with `raises`, so whoever fixes the code is made to remove the mark.
    """
    return pytest.mark.xfail(ON_PANDAS_3, reason=reason, raises=raises, strict=True)
