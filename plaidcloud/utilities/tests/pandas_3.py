"""What the tests need to run on pandas 2.3 and on pandas 3."""

import pandas as pd

ON_PANDAS_3 = int(pd.__version__.split('.')[0]) >= 3

_PANDAS_2_NAMES = {'str': 'object'} | ({'datetime64[us]': 'datetime64[ns]', 'timedelta64[us]': 'timedelta64[ns]'} if ON_PANDAS_3 else {})


def dtype_name(column: pd.Series) -> str:
    """The column's dtype as pandas 2 names it. pandas 3 calls text `str`, and keeps times in microseconds. pandas 2.3 calls
    text `str` too if its option `future.infer_string` is on.

    For a test of which kind of column comes back. Whether the package accepts the new names is for other tests.
    """
    name = str(column.dtype)
    return _PANDAS_2_NAMES.get(name, name)
