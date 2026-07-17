"""HTTP helpers for turning REST APIs into Spark pipeline sources.

The public surface mirrors the pseudo-code it was designed for::

    from kindling.http import HttpConnectionFactory

    factory = HttpConnectionFactory()

    auth = factory.create_auth(username="me", password="secret")

    connection = factory.create_connection(
        base_url="https://api.example.com",
        auth=auth,
    )

    @dp.api_source(connection=connection, endpoint="/v1/users")
    def users(df):
        return df.select("id", "name", "email")
"""

from kindling.http.auth import (
    ApiKeyAuth,
    AuthStrategy,
    BasicAuth,
    BearerAuth,
    NoAuth,
    OAuth2ClientCredentialsAuth,
    TokenProvider,
    TokenProviderAuth,
)
from kindling.http.connection import HttpConnection, HttpConnectionFactory
from kindling.http.pagination import (
    CursorPaginator,
    LinkHeaderPaginator,
    OffsetPaginator,
    PageNumberPaginator,
    PageRequest,
    Paginator,
)

__all__ = [
    "ApiKeyAuth",
    "AuthStrategy",
    "BasicAuth",
    "BearerAuth",
    "CursorPaginator",
    "HttpConnection",
    "HttpConnectionFactory",
    "LinkHeaderPaginator",
    "NoAuth",
    "OAuth2ClientCredentialsAuth",
    "OffsetPaginator",
    "PageNumberPaginator",
    "PageRequest",
    "Paginator",
    "TokenProvider",
    "TokenProviderAuth",
]
