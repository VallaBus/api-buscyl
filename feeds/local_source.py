"""Identify this program to the local service, so its client limit does not apply."""
import os
from urllib.parse import urlparse
from urllib.request import Request


def identified(url):
    """The service gives its scheduler a token for this run. Never send it elsewhere."""
    token = os.environ.get('LINE_SOURCE_TOKEN', '')
    if not token or urlparse(url).hostname not in ('127.0.0.1', '::1', 'localhost'):
        return url
    request = Request(url)
    request.add_unredirected_header('X-Buscyl-Internal', token)
    return request
