"""URL normalisation, same-site check and SSRF protection."""
import ipaddress, socket
from urllib.parse import urlsplit, urlunsplit, urldefrag


def normalize(url: str) -> str:
    u, _ = urldefrag(url.strip())
    p = urlsplit(u)
    scheme, host = p.scheme.lower(), (p.hostname or "").lower()
    try:
        port = p.port
    except ValueError:
        port = None
    default = (scheme == "http" and port == 80) or (scheme == "https" and port == 443)
    netloc = host if port is None or default else f"{host}:{port}"
    return urlunsplit((scheme, netloc, p.path or "/", p.query, ""))


def host_of(url: str) -> str:
    return (urlsplit(url).hostname or "").lower()


def same_site(a: str, b: str) -> bool:
    strip = lambda h: h[4:] if h.startswith("www.") else h
    return strip(host_of(a)) == strip(host_of(b))


def validate_start_url(url: str) -> str:
    p = urlsplit(url.strip())
    if p.scheme not in ("http", "https") or not p.hostname:
        raise ValueError("URL must start with http:// or https:// and include a host")
    return normalize(url)


def assert_public_host(host: str) -> None:
    """Raise ValueError if host resolves to a private/loopback/reserved address."""
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        raise ValueError(f"cannot resolve host: {host}")
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast or ip.is_unspecified:
            raise ValueError(f"blocked non-public address for host {host}")
