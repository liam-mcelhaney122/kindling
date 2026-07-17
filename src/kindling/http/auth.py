"""Authentication strategies for :class:`kindling.http.HttpConnection`.

Every strategy implements the small :class:`AuthStrategy` interface, so custom
schemes can be injected anywhere a built-in one is accepted — pass your own
instance to ``HttpConnectionFactory.create_connection(auth=...)`` or wrap a
token-fetching callable with :class:`TokenProviderAuth`.
"""

import abc
import base64
import time
import typing


class AuthStrategy(abc.ABC):
    """Base class for authentication strategies.

    Subclasses mutate the outgoing request's headers/params in
    :meth:`apply`. Strategies backed by expirable credentials should also
    override :meth:`invalidate`; the connection calls it once on a 401
    response and retries, which gives token-based strategies a chance to
    refresh.
    """

    @abc.abstractmethod
    def apply(self, headers: dict, params: dict) -> None:
        """Attach credentials to the outgoing request (mutates in place)."""

    def invalidate(self) -> None:
        """Drop any cached credentials so the next :meth:`apply` refreshes them."""


class NoAuth(AuthStrategy):
    """No authentication — for public APIs."""

    def apply(self, headers: dict, params: dict) -> None:
        pass


class BasicAuth(AuthStrategy):
    """HTTP Basic authentication (``Authorization: Basic ...``)."""

    def __init__(self, username: str, password: str):
        self.username = username
        self.password = password

    def apply(self, headers: dict, params: dict) -> None:
        credentials = f"{self.username}:{self.password}".encode()
        headers["Authorization"] = "Basic " + base64.b64encode(credentials).decode()


class BearerAuth(AuthStrategy):
    """Static bearer token (``Authorization: Bearer <token>``)."""

    def __init__(self, token: str, scheme: str = "Bearer"):
        self.token = token
        self.scheme = scheme

    def apply(self, headers: dict, params: dict) -> None:
        headers["Authorization"] = f"{self.scheme} {self.token}".strip()


class ApiKeyAuth(AuthStrategy):
    """API key sent as a header (default) or query parameter.

    ::

        ApiKeyAuth("s3cret", name="X-API-Key")                      # header
        ApiKeyAuth("s3cret", name="api_key", location="query")      # ?api_key=...
    """

    def __init__(self, api_key: str, name: str = "X-API-Key", location: str = "header"):
        if location not in ("header", "query"):
            raise ValueError(f"ApiKeyAuth location must be 'header' or 'query', got {location!r}.")
        self.api_key = api_key
        self.name = name
        self.location = location

    def apply(self, headers: dict, params: dict) -> None:
        if self.location == "header":
            headers[self.name] = self.api_key
        else:
            params[self.name] = self.api_key


class TokenProvider(typing.Protocol):
    """Anything that can produce an access token on demand.

    Satisfied by a plain zero-argument callable returning a ``str``, or any
    object with a ``get_token() -> str`` method. This is the dependency
    injection seam for custom authentication logic (Databricks secrets, cloud
    metadata services, internal STS endpoints, ...).
    """

    def get_token(self) -> str: ...


def _resolve_token(provider) -> str:
    if hasattr(provider, "get_token"):
        return provider.get_token()
    if callable(provider):
        return provider()
    raise TypeError(
        "token_provider must be a zero-argument callable or expose get_token(); "
        f"got {type(provider).__name__}."
    )


class TokenProviderAuth(AuthStrategy):
    """Bearer auth whose token comes from an injected :class:`TokenProvider`.

    The token is fetched lazily on first use and cached until
    :meth:`invalidate` is called (the connection does this automatically on a
    401), or until ``cache_ttl`` seconds elapse.
    """

    def __init__(self, token_provider, scheme: str = "Bearer", header: str = "Authorization",
                 cache_ttl: float = None):
        self.token_provider = token_provider
        self.scheme = scheme
        self.header = header
        self.cache_ttl = cache_ttl
        self._token = None
        self._fetched_at = None

    def _expired(self) -> bool:
        if self._token is None:
            return True
        if self.cache_ttl is None:
            return False
        return time.monotonic() - self._fetched_at >= self.cache_ttl

    def apply(self, headers: dict, params: dict) -> None:
        if self._expired():
            self._token = _resolve_token(self.token_provider)
            self._fetched_at = time.monotonic()
        value = f"{self.scheme} {self._token}".strip() if self.scheme else self._token
        headers[self.header] = value

    def invalidate(self) -> None:
        self._token = None
        self._fetched_at = None


class OAuth2ClientCredentialsAuth(AuthStrategy):
    """OAuth2 client-credentials flow with token caching and auto-refresh.

    Fetches a token from ``token_url`` with a standard
    ``grant_type=client_credentials`` POST, caches it until shortly before the
    ``expires_in`` reported by the server, and refreshes transparently. A 401
    from the API also forces a refresh via :meth:`invalidate`.

    Parameters
    ----------
    token_url : str
        Full URL of the token endpoint.
    client_id, client_secret : str
        OAuth2 client credentials.
    scope : str, optional
        Space-separated scopes to request.
    audience : str, optional
        ``audience`` parameter (Auth0 and friends).
    extra_token_params : dict, optional
        Additional form fields for the token request.
    session : optional
        Injected HTTP session (anything with a ``post`` method) — useful for
        testing or custom transports. Defaults to a ``requests.Session``.
    leeway : float
        Seconds subtracted from ``expires_in`` so tokens are refreshed before
        they actually expire.
    """

    def __init__(self, token_url: str, client_id: str, client_secret: str, *,
                 scope: str = None, audience: str = None, extra_token_params: dict = None,
                 session=None, timeout: float = 30, leeway: float = 60):
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope
        self.audience = audience
        self.extra_token_params = extra_token_params or {}
        self.timeout = timeout
        self.leeway = leeway
        self._session = session
        self._token = None
        self._expires_at = None

    @property
    def session(self):
        if self._session is None:
            import requests

            self._session = requests.Session()
        return self._session

    def _fetch_token(self) -> None:
        data = {
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            **self.extra_token_params,
        }
        if self.scope:
            data["scope"] = self.scope
        if self.audience:
            data["audience"] = self.audience

        response = self.session.post(self.token_url, data=data, timeout=self.timeout)
        if response.status_code >= 400:
            raise RuntimeError(
                f"OAuth2 token request to {self.token_url} failed "
                f"with status {response.status_code}: {response.text[:500]}"
            )
        payload = response.json()
        if "access_token" not in payload:
            raise RuntimeError(
                f"OAuth2 token response from {self.token_url} has no 'access_token' field."
            )
        self._token = payload["access_token"]
        expires_in = payload.get("expires_in")
        if expires_in is not None:
            self._expires_at = time.monotonic() + max(float(expires_in) - self.leeway, 0)
        else:
            self._expires_at = None

    def _expired(self) -> bool:
        if self._token is None:
            return True
        return self._expires_at is not None and time.monotonic() >= self._expires_at

    def apply(self, headers: dict, params: dict) -> None:
        if self._expired():
            self._fetch_token()
        headers["Authorization"] = f"Bearer {self._token}"

    def invalidate(self) -> None:
        self._token = None
        self._expires_at = None
