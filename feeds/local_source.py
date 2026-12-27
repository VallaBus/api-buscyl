"""Identify this program to the local service, so its client limit does not apply."""
import ipaddress
import json
import os
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener, urlopen


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _is_service(url):
    """Whether the URL is exactly where the service that started this run listens."""
    try:
        where = json.loads(os.environ['LINE_SOURCE_AUTHORITY'])
        target = urlsplit(url)
        if target.scheme != 'http' or (target.port or 80) != where['port']:
            return False
        # A name, even localhost, may lead to another listener: only addresses count.
        host = ipaddress.ip_address(target.hostname)
        return host in {ipaddress.ip_address(address) for address in where['addresses']}
    except (KeyError, TypeError, ValueError, AttributeError):
        return False


def identified(url):
    """The service gives its scheduler a token for this run. Never send it elsewhere."""
    token = os.environ.get('LINE_SOURCE_TOKEN', '')
    if not token or not _is_service(url):
        return url
    request = Request(url)
    request.add_unredirected_header('X-Buscyl-Internal', token)
    return request


def open_source(url, timeout):
    """Like urlopen, but a request with the token never goes through a proxy."""
    request = identified(url)
    if isinstance(request, str):
        return urlopen(request, timeout=timeout)
    return build_opener(ProxyHandler({}), _NoRedirect()).open(request, timeout=timeout)
