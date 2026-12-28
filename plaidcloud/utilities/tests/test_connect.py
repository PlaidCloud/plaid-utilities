#!/usr/bin/env python
# coding=utf-8
"""PlaidConnection used to swallow every argument — it accepted *args/**kwargs and then
called Connect.__init__(self) with none of them. These cover what it forwards."""

import base64
import json
import time
from unittest import mock

import pytest
import requests

from plaidcloud.utilities import connect
from plaidcloud.utilities.connect import JupyterHubToken, PlaidConnection


@pytest.fixture
def captured_connect_kwargs(monkeypatch):
    """Stand in for Connect.__init__, recording what PlaidConnection passed it and setting
    the attributes the rest of PlaidConnection.__init__ reads."""
    captured = {}

    def fake_connect_init(self, *args, **kwargs):
        captured.update(kwargs)
        self.is_local = False
        self.debug = False
        self.hostname = 'test.plaid.cloud'
        self._project_id = kwargs.get('project_id', '')
        self._workflow_id = ''

    monkeypatch.setattr('plaidcloud.utilities.connect.Connect.__init__', fake_connect_init)
    monkeypatch.setattr('plaidcloud.utilities.connect.Connection.__init__',
                        lambda self, rpc=None: None)
    monkeypatch.setattr('plaidcloud.utilities.connect.Logger', lambda rpc=None: mock.MagicMock())
    return captured


class TestPlaidConnectionForwarding:

    def test_direct_config_reaches_connect(self, captured_connect_kwargs, monkeypatch):
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(
            rpc_uri='https://t.plaid.cloud/json-rpc/', auth_token='tok',
            workspace_uuid='ws', project_id='pid',
        )
        assert captured_connect_kwargs == {
            'rpc_uri': 'https://t.plaid.cloud/json-rpc/', 'auth_token': 'tok',
            'workspace_uuid': 'ws', 'project_id': 'pid',
        }

    def test_verify_ssl_reaches_connect_without_rpc_uri(self, captured_connect_kwargs, monkeypatch):
        """Unlike project_id/workspace_uuid, verify_ssl is applied after PlaidConfig picks a
        configuration source, so it is valid on the environment path too."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(verify_ssl=True)
        assert captured_connect_kwargs == {'verify_ssl': True}

    def test_verify_ssl_false_is_forwarded_not_dropped(self, captured_connect_kwargs, monkeypatch):
        """False is meaningful — it must not be swallowed as falsy."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(verify_ssl=False)
        assert captured_connect_kwargs == {'verify_ssl': False}

    def test_token_provider_reaches_connect(self, captured_connect_kwargs, monkeypatch):
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)

        def provider():
            return 'per-session'

        PlaidConnection(rpc_uri='https://t.plaid.cloud/json-rpc/', token_provider=provider)
        assert captured_connect_kwargs['token_provider'] is provider

    def test_bare_connection_forwards_nothing(self, captured_connect_kwargs, monkeypatch):
        """The generated UDF boilerplate calls PlaidConnection() with no arguments; it must
        still take the environment/plaid.conf path."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection()
        assert captured_connect_kwargs == {}

    def test_project_id_alone_is_not_forwarded(self, captured_connect_kwargs, monkeypatch):
        """Without rpc_uri another source supplies the project, and Connect rejects a bare
        project_id — so it must not be passed through."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(project_id='pid')
        assert captured_connect_kwargs == {}

    def test_workspace_uuid_alone_is_not_forwarded(self, captured_connect_kwargs, monkeypatch):
        """Same constraint as project_id — Connect raises on either without rpc_uri."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(workspace_uuid='ws')
        assert captured_connect_kwargs == {}

    def test_plaid_conf_shaped_blob_is_still_ignored(self, captured_connect_kwargs, monkeypatch):
        """Callers pass whole plaid.conf blobs as kwargs and have always had the extras
        ignored. Forwarding them off the direct path turns that into a ValueError."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(workspace_uuid='ws-123', project_id='p-1')
        assert captured_connect_kwargs == {}

    def test_xl_path_is_not_forwarded(self, captured_connect_kwargs, monkeypatch):
        """xl_path is consumed by PlaidConnection itself; forwarding it would TypeError."""
        monkeypatch.delenv('__PLAID_JUPYTER__', raising=False)
        PlaidConnection(rpc_uri='https://t.plaid.cloud/json-rpc/', auth_token='tok',
                        xl_path='book.xlsm')
        assert 'xl_path' not in captured_connect_kwargs

    def test_jupyter_path_still_seeds_environment(self, captured_connect_kwargs, monkeypatch):
        monkeypatch.setenv('__PLAID_JUPYTER__', 'True')
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', 'kc-token')
        monkeypatch.delenv('JUPYTERHUB_API_URL', raising=False)
        PlaidConnection(project_id='pid')
        import os
        assert os.environ['__PLAID_PROJECT_ID__'] == 'pid'
        assert os.environ['__PLAID_RPC_AUTH_TOKEN__'] == 'kc-token'
        assert captured_connect_kwargs == {}

    def test_jupyter_without_project_id_raises(self, captured_connect_kwargs, monkeypatch):
        monkeypatch.setenv('__PLAID_JUPYTER__', 'True')
        with pytest.raises(Exception, match='Set the Project ID'):
            PlaidConnection()

    def test_explicit_rpc_uri_skips_jupyter_env_seeding(self, captured_connect_kwargs, monkeypatch):
        """Explicit configuration wins. Seeding __PLAID_* anyway would leak into any later
        bare PlaidConnection() in the same interpreter."""
        monkeypatch.setenv('__PLAID_JUPYTER__', 'True')
        monkeypatch.delenv('__PLAID_PROJECT_ID__', raising=False)
        PlaidConnection(rpc_uri='https://t.plaid.cloud/json-rpc/', auth_token='tok',
                        project_id='pid')
        import os
        assert '__PLAID_PROJECT_ID__' not in os.environ
        assert captured_connect_kwargs['rpc_uri'] == 'https://t.plaid.cloud/json-rpc/'

    def test_jupyterhub_connection_renews_its_token(self, captured_connect_kwargs, hub):
        PlaidConnection(project_id='pid')
        assert isinstance(captured_connect_kwargs['token_provider'], JupyterHubToken)

    def test_a_callers_own_provider_wins_on_jupyterhub(self, captured_connect_kwargs, hub):
        def provider():
            return 'mine'

        PlaidConnection(project_id='pid', token_provider=provider)
        assert captured_connect_kwargs['token_provider'] is provider


def _jwt(expires_in):
    payload = base64.urlsafe_b64encode(json.dumps({'exp': time.time() + expires_in}).encode()).decode().rstrip('=')
    return f'header.{payload}.signature'


@pytest.fixture
def hub(monkeypatch):
    """A notebook server's environment, its token expired, and the hub's answer to it."""
    monkeypatch.setenv('__PLAID_JUPYTER__', 'True')
    monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', _jwt(-10))
    monkeypatch.setenv('JUPYTERHUB_API_URL', 'http://hub:8081/hub/api')
    monkeypatch.setenv('JUPYTERHUB_API_TOKEN', 'server-token')
    for name in ('__PLAID_RPC_AUTH_TOKEN__', '__PLAID_PROJECT_ID__', '__PLAID_WORKFLOW_ID__', '__PLAID_STEP_ID__'):
        monkeypatch.setenv(name, '')  # PlaidConnection sets these; have monkeypatch restore them
    get = mock.MagicMock()
    monkeypatch.setattr(connect.requests, 'get', get)
    return get


class TestJupyterHubToken:

    def test_an_expired_token_is_replaced_by_the_hubs(self, hub):
        fresh = _jwt(300)
        hub.return_value.json.return_value = {'access_token': fresh}
        provider = JupyterHubToken()
        assert [provider(), provider()] == [fresh, fresh]
        hub.assert_called_once()
        assert hub.call_args.args == ('http://hub:8081/hub/api/plaidcloud/token',)
        assert hub.call_args.kwargs['headers'] == {'Authorization': 'token server-token'}

    def test_a_token_with_time_left_is_used_without_asking(self, hub, monkeypatch):
        token = _jwt(300)
        monkeypatch.setenv('KEYCLOAK_ACCESS_TOKEN', token)
        assert JupyterHubToken()() == token
        hub.assert_not_called()

    def test_a_hub_without_the_route_leaves_the_old_one_and_says_so(self, hub):
        hub.return_value.raise_for_status.side_effect = requests.HTTPError('404')
        provider = JupyterHubToken()
        with mock.patch.object(connect, 'LOGGER') as logger:
            assert provider() == provider() == connect.os.environ['KEYCLOAK_ACCESS_TOKEN']
        hub.assert_called_once()  # not again on every request
        assert 'restart your server' in logger.warning.call_args.args[0]

    def test_a_hub_that_holds_no_token_leaves_the_old_one(self, hub):
        hub.return_value.json.return_value = {'access_token': None}
        assert JupyterHubToken()() == connect.os.environ['KEYCLOAK_ACCESS_TOKEN']

    def test_an_unreachable_hub_is_asked_again_later(self, hub, monkeypatch):
        monkeypatch.setattr(connect, '_TOKEN_ASK_INTERVAL_SECONDS', 0)
        fresh = _jwt(300)
        answer = mock.MagicMock(**{'json.return_value': {'access_token': fresh}})
        hub.side_effect = [requests.ConnectionError('http://hub:8081'), answer]
        provider = JupyterHubToken()
        with mock.patch.object(connect, 'LOGGER') as logger:
            assert provider() == connect.os.environ['KEYCLOAK_ACCESS_TOKEN']
            assert provider() == fresh
        assert logger.warning.call_args.args[1:] == ('ConnectionError',)  # the type alone, never the hub's address
