"""Pagination strategies for :meth:`kindling.http.HttpConnection.fetch_records`.

A paginator describes how to walk a multi-page API. Each strategy implements
two hooks:

- ``prepare(request)`` — mutate the first request (e.g. set ``page=1``).
- ``next(response, records, request)`` — given the last response, return the
  :class:`PageRequest` for the next page, or ``None`` when done.

Custom pagination schemes just subclass :class:`Paginator`.
"""

import dataclasses


@dataclasses.dataclass
class PageRequest:
    """One page fetch: an endpoint (or absolute URL) plus query parameters."""

    endpoint: str
    params: dict = dataclasses.field(default_factory=dict)


class Paginator:
    """Base pagination strategy: a single request, no follow-up pages."""

    def prepare(self, request: PageRequest) -> None:
        """Adjust the initial request in place (add page/limit params, ...)."""

    def next(self, response, records: list, request: PageRequest):
        """Return the next :class:`PageRequest`, or ``None`` to stop."""
        return None


class PageNumberPaginator(Paginator):
    """``?page=1&per_page=100`` style. Stops when a page returns no records
    (or fewer than ``page_size`` when a size is set)."""

    def __init__(self, page_param: str = "page", start_page: int = 1,
                 size_param: str = None, page_size: int = None):
        self.page_param = page_param
        self.start_page = start_page
        self.size_param = size_param
        self.page_size = page_size
        self._page = start_page

    def prepare(self, request: PageRequest) -> None:
        self._page = self.start_page
        request.params.setdefault(self.page_param, self._page)
        if self.size_param and self.page_size:
            request.params.setdefault(self.size_param, self.page_size)

    def next(self, response, records, request):
        if not records or (self.page_size and len(records) < self.page_size):
            return None
        self._page += 1
        params = {**request.params, self.page_param: self._page}
        return PageRequest(request.endpoint, params)


class OffsetPaginator(Paginator):
    """``?offset=0&limit=100`` style. Stops when a page comes back short."""

    def __init__(self, offset_param: str = "offset", limit_param: str = "limit",
                 limit: int = 100, start_offset: int = 0):
        self.offset_param = offset_param
        self.limit_param = limit_param
        self.limit = limit
        self.start_offset = start_offset
        self._offset = start_offset

    def prepare(self, request: PageRequest) -> None:
        self._offset = self.start_offset
        request.params.setdefault(self.offset_param, self._offset)
        request.params.setdefault(self.limit_param, self.limit)

    def next(self, response, records, request):
        if not records or len(records) < self.limit:
            return None
        self._offset += self.limit
        params = {**request.params, self.offset_param: self._offset}
        return PageRequest(request.endpoint, params)


class CursorPaginator(Paginator):
    """Cursor/token pagination: read the next cursor out of the response body
    (dot-separated ``cursor_path``) and send it back as ``cursor_param``.

    ::

        # {"data": [...], "meta": {"next_cursor": "abc"}}
        CursorPaginator(cursor_param="cursor", cursor_path="meta.next_cursor")
    """

    def __init__(self, cursor_param: str, cursor_path: str):
        self.cursor_param = cursor_param
        self.cursor_path = cursor_path

    def next(self, response, records, request):
        try:
            payload = response.json()
        except ValueError:
            return None
        cursor = payload
        for key in self.cursor_path.split("."):
            if not isinstance(cursor, dict) or key not in cursor:
                return None
            cursor = cursor[key]
        if not cursor:
            return None
        params = {**request.params, self.cursor_param: cursor}
        return PageRequest(request.endpoint, params)


class LinkHeaderPaginator(Paginator):
    """RFC 5988 ``Link: <...>; rel="next"`` pagination (GitHub style).

    The next page arrives as an absolute URL, which the connection follows
    directly.
    """

    def next(self, response, records, request):
        next_link = getattr(response, "links", {}).get("next", {}).get("url")
        if not next_link:
            return None
        # The URL already encodes the query string; don't re-send old params.
        return PageRequest(next_link, {})
