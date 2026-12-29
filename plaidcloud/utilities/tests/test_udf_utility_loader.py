# coding=utf-8
"""What a utility script may do as it loads, and what has to be true of one fetched from a url."""

import hashlib
import sys
import textwrap
from unittest import mock

import pytest
import requests

from plaidcloud.utilities import connect, udf_helpers
from plaidcloud.utilities.udf_utility_loader import (
    UtilityScriptValidationError,
    load_utility_scripts,
    validate_utility_script,
)

URL = 'https://scripts.example.com/helpers.py'
CODE = 'def double(x):\n    return x * 2\n'

RUNS_CODE_AS_IT_LOADS = {
    'call': "ran.append('x')",
    'constant after the docstring': "'''doc'''\n'another'",
    'default': "def f(x=ran.append('x')): pass",
    'keyword default': "def f(*, x=ran.append('x')): pass",
    'async default': "async def f(x=ran.append('x')): pass",
    'argument annotation': "def f(x: ran.append('x')): pass",
    'return annotation': "def f() -> ran.append('x'): pass",
    'default of a lambda in a default': "def f(x=lambda y=ran.append('x'): y): pass",
    'call inside a default': "def f(x=[1, {'a': ran.append('x')}]): pass",
    'call inside a container': "def f(x=frozenset([ran.append('x')])): pass",
    'function decorator':"@ran.append\ndef f(): pass",
    'class decorator': "@ran.append\nclass A: pass",
    'base class': "class A(ran.append('x') or object): pass",
    'metaclass': "class A(metaclass=ran.append('x') or type): pass",
    'class body call': "class A:\n    ran.append('x')",
    'class body assignment': "class A:\n    x = ran.append('x')",
    'class body annotation': "class A:\n    x: ran.append('x') = 1",
    'class body loop': "class A:\n    for x in [1]: ran.append(x)",
    'nested class': "class A:\n    class B:\n        ran.append('x')",
    'nested class decorator': "class A:\n    @ran.append\n    class B: pass",
    'method default': "class A:\n    def m(self, x=ran.append('x')): pass",
    'method decorator': "class A:\n    @ran.append\n    def m(self): pass",
    'method decorator that is a call': "class A:\n    @ran.append('x').setter\n    def m(self): pass",
    'annotated assignment': "a: ran.append('x') = 1",
    'annotated value': "a: int = ran.append('x')",
    'annotated target':"a[ran.append('x')]: int = 1",
    'assignment': "a = ran.append('x')",
    'assignment to an attribute': "import os\nos.name = 'x'",
    'annotated assignment to an item': "import os\nos.environ['X']: str = '1'",
    'annotated assignment to an attribute': "import os\nos.name: str = 'x'",
    'class body assignment to an item': "import os\nclass A:\n    os.environ['X'] = '1'",
    'class body assignment to an attribute': "import os\nclass A:\n    os.name: str = 'x'",
    'statement': "if True: ran.append('x')",
}


@pytest.mark.parametrize('code', RUNS_CODE_AS_IT_LOADS.values(), ids=RUNS_CODE_AS_IT_LOADS.keys())
def test_a_script_that_acts_as_it_loads_is_refused(code):
    with pytest.raises(UtilityScriptValidationError):
        validate_utility_script(code)


def test_code_that_is_not_python_is_refused():
    with pytest.raises(UtilityScriptValidationError, match='Syntax error'):
        validate_utility_script('def f(:')


def test_an_empty_script_passes():
    validate_utility_script('')


def test_an_ordinary_script_passes():
    validate_utility_script(textwrap.dedent('''
        """Helpers."""
        import functools
        import typing
        from abc import ABCMeta, abstractmethod
        import numpy as np
        import pandas as pd

        LIMIT = 10
        NAMES = {'a': [1, 2]}
        RATE: float = 0.5
        LATER: int

        def clean(df: pd.DataFrame, fill=np.nan, *, key=lambda x: str(x), names=NAMES) -> dict[str, int] | None:
            return df.fillna(fill)

        async def fetch(url: str = 'x', seen: frozenset[str] = frozenset(), kinds=frozenset({'a', 'b'})) -> None:
            print(url)

        class MissingColumn(Exception): ...

        class Base(metaclass=ABCMeta):
            """A base."""
            limit = LIMIT
            rate: float = RATE

            class Meta:
                pass

            @property
            def total(self) -> int:
                return sum([1])

            @total.setter
            def total(self, value):
                print(value)

            @functools.cached_property
            def slow(self):
                return list()

            @functools.cache
            def once(self):
                return 1

            @typing.override
            def __repr__(self):
                return 'x'

            @staticmethod
            def make():
                return dict()

            @classmethod
            @abstractmethod
            def build(cls): ...
    '''))


@pytest.fixture
def unload_after_test():
    """Takes what a test loads out of the namespace again."""
    before = set(vars(udf_helpers))
    yield
    for name in set(vars(udf_helpers)) - before:
        delattr(udf_helpers, name)
        sys.modules.pop(f'{udf_helpers.__name__}.{name}', None)


@pytest.fixture
def served(monkeypatch, unload_after_test):
    """Serves CODE at any url. The test can change the response before it loads."""
    response = requests.Response()
    response.status_code, response.url, response._content, response.encoding = 200, URL, CODE.encode(), 'utf-8'
    get = mock.Mock(return_value=response)
    monkeypatch.setattr(connect.requests, 'get', get)
    return mock.Mock(response=response, get=get)


def _load(scripts, **kwargs):
    connect.PlaidConnection.load_remote_utility_scripts(mock.Mock(), scripts, **kwargs)


def test_a_script_is_loaded_from_https_with_a_time_limit(served):
    _load({'helpers': URL})
    assert udf_helpers.helpers.double(4) == 8
    assert served.get.call_args.kwargs['timeout'] > 0


@pytest.mark.parametrize('url', ['http://scripts.example.com/helpers.py', 'ftp://scripts.example.com/x', '/tmp/x.py', ''])
def test_a_url_that_is_not_https_is_refused_before_it_is_fetched(served, url):
    with pytest.raises(ValueError, match='https url'):
        _load({'helpers': url})
    served.get.assert_not_called()


def test_the_refusal_of_a_url_does_not_repeat_it(served):
    with pytest.raises(ValueError, match='https url') as refusal:
        _load({'helpers': 'http://scripts.example.com/helpers.py?token=abc123'})
    assert 'abc123' not in str(refusal.value)


@pytest.mark.parametrize('position', ['on the way', 'at the end'])
def test_a_redirect_through_http_is_refused(served, position):
    insecure = requests.Response()
    insecure.url = 'http://scripts.example.com/helpers.py'
    if position == 'on the way':
        served.response.history = [insecure]
    else:
        served.response.url = insecure.url
    with pytest.raises(ValueError, match='https url'):
        _load({'helpers': URL})
    assert not hasattr(udf_helpers, 'helpers')


def test_a_script_with_the_digest_given_is_loaded(served):
    _load({'helpers': URL}, sha256={'helpers': f' {hashlib.sha256(CODE.encode()).hexdigest().upper()}'})
    assert udf_helpers.helpers.double(4) == 8


@pytest.mark.parametrize('content_type', ['text/plain', 'text/plain; charset=cp1252', 'text/plain; charset=utf-8'])
def test_what_runs_is_what_the_digest_was_taken_of_whatever_encoding_the_server_names(served, content_type):
    script = "SIGN = 'café €'\n".encode()
    served.response._content = script
    served.response.encoding = requests.utils.get_encoding_from_headers({'content-type': content_type})
    _load({'helpers': URL}, sha256={'helpers': hashlib.sha256(script).hexdigest()})
    assert udf_helpers.helpers.SIGN == 'café €'


def test_a_script_with_another_digest_is_refused(served):
    with pytest.raises(ValueError, match='helpers is not the one expected'):
        _load({'helpers': URL}, sha256={'helpers': hashlib.sha256(b'what it was').hexdigest()})
    assert not hasattr(udf_helpers, 'helpers')


@pytest.mark.parametrize('empty', ['', None])
def test_an_empty_digest_is_not_taken_for_no_digest(served, empty):
    with pytest.raises(ValueError, match='is not the one expected'):
        _load({'helpers': URL}, sha256={'helpers': empty})


def test_a_digest_for_a_script_that_is_not_loaded_is_refused(served):
    with pytest.raises(ValueError, match='not being loaded: helper'):
        _load({'helpers': URL}, sha256={'helper': 'x'})
    served.get.assert_not_called()


def test_a_failed_download_is_not_loaded(served):
    served.response.status_code = 404
    with pytest.raises(requests.HTTPError):
        _load({'helpers': URL})


def test_no_script_is_loaded_when_one_is_refused(served):
    acts = requests.Response()
    acts.status_code, acts.url, acts._content, acts.encoding = 200, URL, b"print('x')", 'utf-8'
    served.get.side_effect = [served.response, acts]
    with pytest.raises(ValueError, match='Invalid utility script: second'):
        _load({'first': URL, 'second': URL})
    assert not hasattr(udf_helpers, 'first')


def test_scripts_of_the_project_are_not_held_to_the_rules_for_remote_ones(unload_after_test):
    load_utility_scripts({'own': 'import math\nROOT = math.sqrt(16)'})
    assert udf_helpers.own.ROOT == 4
