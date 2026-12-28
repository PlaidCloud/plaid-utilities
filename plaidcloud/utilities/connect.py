#!/usr/bin/env python
# coding=utf-8

"""Basic class that allows for a handler that wraps the plaid RPC API.
   Gracefully handles oauth token generation.

   Primarily used in UDFs
   """

import base64
import json
import logging
import os
import shutil
import threading
import time

import requests
from plaidcloud.rpc.logger import Logger
from plaidcloud.rpc.rpc_connect import Connect, PlaidXLConnect

import plaidcloud.utilities.data_helpers as dh
import plaidcloud.utilities.frame_manager as fm
from plaidcloud.utilities import load_utility_scripts, validate_utility_script
from plaidcloud.utilities.query import Connection, Table

try:
    import xlwings as xw  # pylint: disable=import-error
except Exception:
    xw = None

__author__ = 'Pat Buxton'
__maintainer__ = 'Pat Buxton <patrick.buxton@tartansolutions.com>'
__copyright__ = '© Copyright 2020, Tartan Solutions, Inc'
__license__ = 'Apache 2.0'

LOGGER = logging.getLogger(__name__)

#: Ask the hub for the next token this long before the current one expires.
_TOKEN_REFRESH_MARGIN_SECONDS = 60
#: The least time between two asks. The hub renews a token only once it has expired.
_TOKEN_ASK_INTERVAL_SECONDS = 10


def _token_expiry(token: str) -> float:
    """The token's `exp`, unverified: it only decides when to ask for the next. 0 for anything that is not a JWT."""
    try:
        payload = token.split('.')[1]
        return float(json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))['exp'])
    except (IndexError, KeyError, TypeError, ValueError):
        return 0


class JupyterHubToken:
    """A `token_provider` for a JupyterHub notebook, called once per request.

    The hub puts the user's access token in KEYCLOAK_ACCESS_TOKEN when it starts the server, and nothing updates it
    there. The hub can renew it, so ask for the current one as this one runs out, at the `plaidcloud/token` route that
    PlaidCloud's hub config adds. On a hub without that route, or an unreachable one, the last token stays in use, and
    PlaidCloud refuses it once it has expired."""

    def __init__(self) -> None:
        self._token = os.environ.get('KEYCLOAK_ACCESS_TOKEN', 'NOT SET')
        self._ask_after = 0.0
        self._lock = threading.Lock()

    def __call__(self) -> str:
        with self._lock:
            if (time.time() >= _token_expiry(self._token) - _TOKEN_REFRESH_MARGIN_SECONDS
                    and time.monotonic() >= self._ask_after):
                self._token = self._current_token() or self._token
                self._ask_after = time.monotonic() + _TOKEN_ASK_INTERVAL_SECONDS
            return self._token

    @staticmethod
    def _current_token() -> str | None:
        try:
            response = requests.get(
                f"{os.environ['JUPYTERHUB_API_URL']}/plaidcloud/token",
                headers={'Authorization': f"token {os.environ['JUPYTERHUB_API_TOKEN']}"},
                timeout=10,
            )
            response.raise_for_status()
            return response.json()['access_token']
        except (requests.RequestException, KeyError) as exc:
            LOGGER.warning('JupyterHub did not renew the PlaidCloud token (%s). If calls fail with a 401, sign in to '
                           'JupyterHub again and restart your server.', type(exc).__name__)
            return None


def create_connection(*args, **kwargs):
    """
    This function enables UDFs to autocomplete rpc methods from IDEs.
    """
    conn = PlaidConnection(*args, **kwargs)
    if False:
        from plaid import rpc_v1  # pylint: disable=import-error
        conn = rpc_v1

    conn._logger.debug('Workspace ID (UUID):   {0} ({1})'.format(conn.workspace_id, conn.workspace_uuid))
    # TODO: display the workspace name once it is feasible to do so.
    #conn._logger.debug('Workspace Name: {0}'.format(conn.analyze.something_unknown__what_goes_here))

    conn._logger.debug('Project ID:   {0}'.format(conn.project_id))
    conn._logger.debug('Project Name: {0}'.format(conn.analyze.project.project(project_id=conn.project_id)['name']))
    return conn


class PlaidConnection(Connect, Connection):
    """
    Establish connection.
    """
    def __init__(self, *args, **kwargs):
        # Check if Jupyter Connection and read kwargs into environment variables
        is_jupyter = os.environ.get('__PLAID_JUPYTER__', 'False') == 'True'
        project_id = kwargs.pop('project_id', '')
        workflow_id = kwargs.pop('workflow_id', 'workflow_id_not_set')
        step_id = kwargs.pop('step_id', 'step_id_not_set')
        workspace_uuid = kwargs.pop('workspace_uuid', '')
        # Named explicitly rather than forwarding **kwargs: xl_path is consumed by this class
        # below, and Connect would reject it. verify_ssl belongs in this unconditional set
        # rather than the rpc_uri-gated one below: PlaidConfig applies it after choosing a
        # configuration source, so it overrides whichever source supplied the rest.
        # (plaidcloud-rpc config.py: `if verify_ssl is not None: self.verify_ssl = ...`)
        rpc_config = {
            name: kwargs.pop(name)
            for name in ('rpc_uri', 'auth_token', 'token_provider', 'verify_ssl')
            if name in kwargs
        }
        if rpc_config.get('rpc_uri'):
            # Connect rejects workspace_uuid/project_id without rpc_uri, because then the
            # environment or plaid.conf is supplying them. Callers have long passed whole
            # plaid.conf-shaped blobs here and had the extras ignored, so forwarding either
            # off the direct path would turn a working call into a ValueError.
            rpc_config['workspace_uuid'] = workspace_uuid
            rpc_config['project_id'] = project_id
        elif is_jupyter:
            if not project_id:
                raise Exception('Set the Project ID as a keyword argument to use the connection in JupyterHub')
            os.environ['__PLAID_RPC_AUTH_TOKEN__'] = os.environ.get('KEYCLOAK_ACCESS_TOKEN', 'NOT SET')
            os.environ['__PLAID_PROJECT_ID__'] = project_id
            os.environ['__PLAID_WORKFLOW_ID__'] = workflow_id
            os.environ['__PLAID_STEP_ID__'] = step_id
            if os.environ.get('JUPYTERHUB_API_URL'):
                rpc_config.setdefault('token_provider', JupyterHubToken())
        Connect.__init__(self, **rpc_config)
        Connection.__init__(self, rpc=self)
        self._logger = Logger(rpc=self)
        self._logger.debug('Connected to host "{0}"'.format(self.hostname))
        if xw and kwargs.get('xl_path') and self.is_local and self.debug:
            self._wb = self.get_workbook(kwargs.get('xl_path'))
        else:
            self._wb = None
        if isinstance(self._project_id, str) and self._project_id != '':
            self._logger.debug('Project ID: {0}'.format(self.project_id))
        if isinstance(self._workflow_id, str) and self._workflow_id != '':
            self._logger.debug('Workflow ID: {0}'.format(self.workflow_id))

    def get_table(self, table_name: str, create_on_missing: bool = True) -> Table:
        return Table(self, table_name, create_on_missing=create_on_missing)

    def get_workbook(self, xl_path):
        xl_path = self.path(xl_path)
        if not os.path.exists(xl_path):
            template_path = self.path('TEMPLATE') + '/template.xlsm'
            if not os.path.exists(template_path):
                raise Exception('Excel template does not exist at {}'.format(template_path))
            shutil.copyfile(template_path, xl_path)
        self._logger.debug('Workbook: {0}'.format(xl_path))
        return xw.Book(xl_path)

    def save_xl(self, wb=None):
        if not xw:
            return
        if wb:
            wb.save()
        elif self._wb:
            self._wb.save()

    def to_xl(self, df, sheet, book=False, wb=None, autofit=True, show_index=False, silent=False, check_debug=False, check_local='', save=False):
        if xw and self.is_local is True and (not check_debug or self.debug is True) and (not check_local or self.local[check_local] is True):
            dh.to_xl(
                df,
                sheet=sheet,
                book=None,
                wb=wb or self._wb,
                autofit=autofit,
                show_index=show_index,
                silent=silent
            )
        if save:
            self.save_xl(wb=wb)

    def to_xl_old(self, table_sheet_tuples=None, df_sheet_tuples=None, save=False):
        if xw and self.is_local is True and self.debug is True and self.local['xl_out'] is True:
            if table_sheet_tuples:
                for tbl, sheet in table_sheet_tuples:
                    dh.to_xl(self.get_dataframe(tbl, clean=True), sheet=sheet, wb=self._wb)
            if df_sheet_tuples:
                for df, sheet in df_sheet_tuples:
                    dh.to_xl(df, sheet=sheet, wb=self._wb)
            if save and self._wb:
                self._wb.save()

    def save(self, df, name, append=False):
        if self.is_local is False or self.write_from_local is True:
            fm.save(df, name, self, append=append)

    @property
    def logger(self):
        return self._logger

    def load_plaidcloud_utility_scripts(self, reload: bool = True):
        """
        Load plaidcloud utility scripts into plaidcloud.utilities.udf_helpers.{module}

        Args:
            reload: reload modules if already present
        """
        utility_scripts = {
            udf['name']: self.rpc.analyze.udf.get_code(
                project_id=self.project_id,
                udf_id=udf['id'],
            )
            for udf in self.rpc.analyze.udf.udfs(project_id=self.project_id)
            if udf['kind'] == 'utility'
        }
        load_utility_scripts(utility_scripts, reload=reload)

    def load_remote_utility_scripts(
            self,
            scripts: dict[str, str],
            reload: bool = True,
    ):
        """
        Load remote utility scripts into plaidcloud.utilities.udf_helpers.{module}

        Args:
            scripts: {module_name: url}
            reload: reload modules if already present
            allowed_imports: optional allowlist of imports
        """
        scripts_to_load = {}
        for module_name, url in scripts.items():
            response = requests.get(url)
            response.raise_for_status()
            code = response.text
            try:
                validate_utility_script(code)
            except ValueError as e:
                raise ValueError(f"Invalid utility script: {module_name}: {e}") from e
            scripts_to_load[module_name] = code

        load_utility_scripts(scripts_to_load, reload=reload)


class PlaidXLConnection(PlaidXLConnect, Connection):

    def __init__(self, *, rpc_uri: str, auth_token: str, workspace_id: str = '', project_id: str = ''):
        PlaidXLConnect.__init__(self, rpc_uri=rpc_uri, auth_token=auth_token, workspace_id=workspace_id, project_id=project_id)
        Connection.__init__(self, rpc=self)
