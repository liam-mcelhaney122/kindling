"""HTTP connection + factory for pulling REST API data into pipelines.

:class:`HttpConnectionFactory` is the intended entry point::

    factory = HttpConnectionFactory()

    auth = factory.create_auth(username="me", password="secret")

    connection = factory.create_connection(
        base_url="https://api.example.com",
        auth=auth,
    )

    records = connection.fetch_records("/v1/users", record_path="data")

Everything is injectable: pass a custom ``session`` for transport control,
a custom :class:`~kindling.http.auth.AuthStrategy` for bespoke auth, or a
custom :class:`~kindling.http.pagination.Paginator` for unusual paging.
"""

import csv
import io
import json

from kindling.http.auth import (
    ApiKeyAuth,
    AuthStrategy,
    BasicAuth,
    BearerAuth,
    NoAuth,
    OAuth2ClientCredentialsAuth,
    TokenProviderAuth,
)
from kindling.http.pagination import PageRequest, Paginator


class HttpConnection:
    """A configured connection to one REST API base URL.

    Handles authentication, transport-level retries with exponential backoff
    (including ``Retry-After`` on 429s), a single credential-refresh retry on
    401, pagination, and parsing of JSON / JSON Lines / CSV payloads into
    records.

    Parameters
    ----------
    base_url : str
        Root URL; relative endpoints are joined onto it.
    auth : AuthStrategy, optional
        Authentication strategy. Defaults to :class:`NoAuth`.
    headers, params : dict, optional
        Default headers / query parameters sent with every request.
    timeout : float
        Per-request timeout in seconds.
    retries : int
        Transport retries for connection errors and ``retry_statuses``.
    backoff_factor : float
        Exponential backoff factor between retries.
    retry_statuses : tuple[int]
        HTTP statuses that trigger a retry.
    verify : bool | str
        TLS verification flag or CA bundle path.
    session : optional
        Injected session (anything with a ``request`` method). When provided
        it is used as-is and retry mounting is skipped — configure it however
        you like.
    """

    def __init__(self, base_url: str, *, auth: AuthStrategy = None, headers: dict = None,
                 params: dict = None, timeout: float = 30, retries: int = 3,
                 backoff_factor: float = 0.5,
                 retry_statuses: tuple = (429, 500, 502, 503, 504),
                 verify=True, session=None):
        if not base_url:
            raise ValueError("HttpConnection requires a non-empty `base_url`.")
        self.base_url = base_url.rstrip("/")
        self.auth = auth or NoAuth()
        self.default_headers = dict(headers or {})
        self.default_params = dict(params or {})
        self.timeout = timeout
        self.verify = verify
        self._session = session
        self._retries = retries
        self._backoff_factor = backoff_factor
        self._retry_statuses = tuple(retry_statuses)

    @property
    def session(self):
        if self._session is None:
            import requests
            from requests.adapters import HTTPAdapter
            from urllib3.util.retry import Retry

            session = requests.Session()
            retry = Retry(
                total=self._retries,
                backoff_factor=self._backoff_factor,
                status_forcelist=self._retry_statuses,
                allowed_methods=("GET", "HEAD", "OPTIONS", "POST", "PUT", "DELETE"),
                respect_retry_after_header=True,
                raise_on_status=False,
            )
            adapter = HTTPAdapter(max_retries=retry)
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            self._session = session
        return self._session

    def _build_url(self, endpoint: str) -> str:
        if endpoint.startswith(("http://", "https://")):
            return endpoint  # absolute URLs (e.g. Link-header pagination)
        return f"{self.base_url}/{endpoint.lstrip('/')}" if endpoint else self.base_url

    def request(self, method: str, endpoint: str = "", *, params: dict = None,
                headers: dict = None, **kwargs):
        """Send an authenticated request; returns the raw response.

        On a 401 the auth strategy is invalidated and the request retried
        once, so expired tokens refresh transparently. Raises for any final
        4xx/5xx status.
        """
        url = self._build_url(endpoint)
        for attempt in (1, 2):
            merged_headers = {**self.default_headers, **(headers or {})}
            merged_params = {**self.default_params, **(params or {})}
            self.auth.apply(merged_headers, merged_params)
            response = self.session.request(
                method, url, params=merged_params, headers=merged_headers,
                timeout=self.timeout, verify=self.verify, **kwargs,
            )
            if response.status_code == 401 and attempt == 1:
                self.auth.invalidate()
                continue
            break
        if response.status_code >= 400:
            raise RuntimeError(
                f"{method} {url} failed with status {response.status_code}: "
                f"{response.text[:500]}"
            )
        return response

    def get(self, endpoint: str = "", **kwargs):
        return self.request("GET", endpoint, **kwargs)

    def post(self, endpoint: str = "", **kwargs):
        return self.request("POST", endpoint, **kwargs)

    def fetch_records(self, endpoint: str = "", *, params: dict = None, method: str = "GET",
                      paginator: Paginator = None, record_path: str = None,
                      format: str = "auto", max_records: int = None, max_pages: int = None,
                      **request_kwargs) -> list:
        """Fetch all pages of an endpoint and return a flat list of records.

        Parameters
        ----------
        endpoint : str
            Path relative to ``base_url`` (or an absolute URL).
        params : dict, optional
            Query parameters for the first request.
        paginator : Paginator, optional
            Pagination strategy; a single request is made when omitted.
        record_path : str, optional
            Dot-separated path to the record list inside a JSON envelope
            (e.g. ``"data.items"``).
        format : str
            ``"json"``, ``"jsonl"``, ``"csv"``, or ``"auto"`` (sniff from the
            Content-Type header, defaulting to JSON).
        max_records, max_pages : int, optional
            Safety limits on how much to pull.
        """
        paginator = paginator or Paginator()
        page = PageRequest(endpoint, dict(params or {}))
        paginator.prepare(page)

        records = []
        pages = 0
        while page is not None:
            response = self.request(method, page.endpoint, params=page.params, **request_kwargs)
            page_records = _parse_records(response, record_path=record_path, format=format)
            records.extend(page_records)
            pages += 1
            if max_records is not None and len(records) >= max_records:
                return records[:max_records]
            if max_pages is not None and pages >= max_pages:
                break
            page = paginator.next(response, page_records, page)
        return records


def _parse_records(response, *, record_path: str = None, format: str = "auto") -> list:
    """Turn a response body into a list of record dicts."""
    if format == "auto":
        content_type = response.headers.get("Content-Type", "") if response.headers else ""
        if "csv" in content_type:
            format = "csv"
        elif "jsonl" in content_type or "x-ndjson" in content_type:
            format = "jsonl"
        else:
            format = "json"

    if format == "csv":
        return list(csv.DictReader(io.StringIO(response.text)))

    if format == "jsonl":
        return [json.loads(line) for line in response.text.splitlines() if line.strip()]

    if format == "json":
        payload = response.json()
        if record_path:
            for key in record_path.split("."):
                if not isinstance(payload, dict) or key not in payload:
                    raise KeyError(
                        f"record_path {record_path!r} not found in response "
                        f"(missing key {key!r})."
                    )
                payload = payload[key]
        if payload is None:
            return []
        if isinstance(payload, dict):
            return [payload]
        if isinstance(payload, list):
            return payload
        raise TypeError(
            f"Expected a JSON object or array of records, got {type(payload).__name__}. "
            "Use `record_path` to point at the record list."
        )

    raise ValueError(f"Unsupported format {format!r}; use 'json', 'jsonl', 'csv', or 'auto'.")


class HttpConnectionFactory:
    """Factory for auth strategies and connections.

    ``create_auth`` picks the right strategy from the keyword arguments you
    supply::

        factory.create_auth(username=..., password=...)          # Basic
        factory.create_auth(token=...)                           # Bearer
        factory.create_auth(api_key=..., api_key_name="X-Key")   # API key
        factory.create_auth(token_url=..., client_id=...,
                            client_secret=..., scope=...)        # OAuth2
        factory.create_auth(token_provider=my_callable)          # injected

    Defaults passed to the factory constructor (headers, timeout, retries,
    ...) apply to every connection it creates, which keeps per-connection
    boilerplate down when talking to several APIs with shared settings.
    """

    def __init__(self, **connection_defaults):
        self.connection_defaults = connection_defaults

    def create_auth(self, *, username: str = None, password: str = None, token: str = None,
                    api_key: str = None, api_key_name: str = "X-API-Key",
                    api_key_location: str = "header", token_url: str = None,
                    client_id: str = None, client_secret: str = None, scope: str = None,
                    audience: str = None, token_provider=None, **kwargs) -> AuthStrategy:
        """Build an :class:`AuthStrategy` from credentials.

        Exactly one credential style should be provided; extra ``kwargs`` are
        forwarded to the selected strategy's constructor.
        """
        provided = {
            "basic": username is not None or password is not None,
            "bearer": token is not None,
            "api_key": api_key is not None,
            "oauth2": token_url is not None,
            "token_provider": token_provider is not None,
        }
        selected = [style for style, given in provided.items() if given]
        if len(selected) > 1:
            raise ValueError(
                f"Ambiguous credentials: {', '.join(selected)} were all provided. "
                "Pass exactly one credential style to create_auth()."
            )

        if token_provider is not None:
            return TokenProviderAuth(token_provider, **kwargs)
        if token_url is not None:
            if not client_id or not client_secret:
                raise ValueError("OAuth2 auth requires token_url, client_id, and client_secret.")
            return OAuth2ClientCredentialsAuth(
                token_url, client_id, client_secret, scope=scope, audience=audience, **kwargs,
            )
        if api_key is not None:
            return ApiKeyAuth(api_key, name=api_key_name, location=api_key_location, **kwargs)
        if token is not None:
            return BearerAuth(token, **kwargs)
        if username is not None or password is not None:
            if username is None or password is None:
                raise ValueError("Basic auth requires both username and password.")
            return BasicAuth(username, password)
        return NoAuth()

    def create_connection(self, base_url: str, *, auth: AuthStrategy = None,
                          **overrides) -> HttpConnection:
        """Build an :class:`HttpConnection`, merging factory defaults with overrides."""
        options = {**self.connection_defaults, **overrides}
        return HttpConnection(base_url, auth=auth, **options)
