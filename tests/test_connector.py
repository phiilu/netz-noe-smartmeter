"""Tests for the connector that completes an incomplete certificate chain, against local TLS servers."""

from __future__ import annotations

import asyncio
import socket
import ssl
from collections.abc import AsyncGenerator, Callable, Generator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import cycle
from pathlib import Path
from threading import Event, Thread
from typing import ClassVar, cast, override
from unittest.mock import Mock

import aiohttp
import pytest
import pytest_socket
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat
from cryptography.x509.oid import AuthorityInformationAccessOID, NameOID
from homeassistant.core import HomeAssistant
from yarl import URL

from custom_components.netz_noe_smartmeter import connector as connector_module
from custom_components.netz_noe_smartmeter.connector import IssuerFetchingConnector, async_create_connector

HOST = "localhost"
IS_PUBLIC = connector_module._is_public


@pytest.fixture(autouse=True)
def allow_localhost(socket_enabled: None) -> None:
    """Allow both addresses of localhost, asyncio tries them in turn."""
    pytest_socket.socket_allow_hosts(["127.0.0.1", "::1"])


@pytest.fixture
def local_issuer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let the connector download from the local issuer site."""
    monkeypatch.setattr(connector_module, "_is_public", lambda _address: True)


@dataclass
class Signed:
    """A certificate with its key."""

    cert: x509.Certificate
    key: ec.EllipticCurvePrivateKey

    @property
    def der(self) -> bytes:
        """Return the certificate as CAs publish it."""
        return self.cert.public_bytes(Encoding.DER)


def _sign(
    name: str,
    issuer: Signed | None = None,
    *,
    ca: bool = True,
    issuer_url: str | None = None,
    key: ec.EllipticCurvePrivateKey | None = None,
) -> Signed:
    """Create a certificate signed by `issuer`, self-signed without one."""
    key = key or ec.generate_private_key(ec.SECP256R1())
    signing_key = issuer.key if issuer else key
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.now(UTC)
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer.cert.subject if issuer else subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(signing_key.public_key()), critical=False)
        .add_extension(
            x509.KeyUsage(
                digital_signature=not ca,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=ca,
                crl_sign=ca,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
    )
    if not ca:
        builder = builder.add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]), critical=False)
    if issuer_url:
        access = [
            x509.AccessDescription(method, x509.UniformResourceIdentifier(url))
            for method, url in (
                (AuthorityInformationAccessOID.OCSP, "http://ocsp.invalid/"),
                (AuthorityInformationAccessOID.CA_ISSUERS, issuer_url),
            )
        ]
        builder = builder.add_extension(x509.AuthorityInformationAccess(access), critical=False)
    return Signed(builder.sign(signing_key, hashes.SHA256()), key)


class LocalServer(ThreadingHTTPServer):
    """Web server in a thread, so handshakes the client aborts don't surface in Home Assistant's event loop."""

    daemon_threads: bool = False
    body: bytes = b"ok"
    requests: int = 0
    endless_headers: bool = False
    last_request: tuple[str, str] | None = None
    silent: Event | None = None

    def __init__(self) -> None:
        """Initialize on a free port."""
        super().__init__(("127.0.0.1", 0), _Handler)

    @override
    def handle_error(self, request: object, client_address: object) -> None:
        """Ignore aborted handshakes."""


class _Handler(BaseHTTPRequestHandler):
    """Answers every GET with the server's body."""

    timeout: ClassVar[float | None] = 5  # so a handshake nobody finishes doesn't block the teardown

    @override
    def log_message(self, format: str, *args: object) -> None:
        """Log nothing."""

    def do_GET(self) -> None:
        """Send the body."""
        server = cast(LocalServer, self.server)
        server.requests += 1
        server.last_request = (self.path, self.headers["Host"])
        if server.silent:
            _ = server.silent.wait(30)
            return
        self.send_response(200)
        while server.endless_headers:
            self.send_header("X-Padding", "x" * 8000)
            self.flush_headers()
        self.send_header("Content-Length", str(len(server.body)))
        self.end_headers()
        _ = self.wfile.write(server.body)


@contextmanager
def _running(server: LocalServer) -> Generator[LocalServer]:
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def issuer_site(local_issuer: None) -> Generator[LocalServer]:
    """Serve the CA's web server on plain HTTP."""
    with _running(LocalServer()) as server:
        yield server


def _url(portal: LocalServer) -> str:
    return f"https://{HOST}:{portal.server_port}/"


def _issuer_url(site: LocalServer) -> str:
    return f"http://127.0.0.1:{site.server_port}/issuer.crt"


def _portal(tmp_path: Path, *leaves: Signed) -> LocalServer:
    """Return a TLS server that sends only its certificate, one of `leaves` per connection in turn."""
    contexts: list[ssl.SSLContext] = []
    for leaf in leaves:
        pem = tmp_path / "portal.pem"
        key = leaf.key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
        _ = pem.write_bytes(key + leaf.cert.public_bytes(Encoding.PEM))
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(pem)
        contexts.append(context)
    turns = cycle(contexts)

    def next_certificate(
        connection: ssl.SSLSocket | ssl.SSLObject, _name: str | None, _context: ssl.SSLContext
    ) -> None:
        connection.context = next(turns)

    contexts[0].sni_callback = next_certificate
    server = LocalServer()
    server.socket = contexts[0].wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    return server


@pytest.fixture
def start_portal(tmp_path: Path) -> Generator[Callable[[Signed], str]]:
    """Return a function that starts a TLS server sending only the given certificate, and returns its URL."""
    with ExitStack() as stack:

        def start(leaf: Signed) -> str:
            return _url(stack.enter_context(_running(_portal(tmp_path, leaf))))

        yield start


@pytest.fixture(scope="module")
def root() -> Signed:
    """Return the root the client trusts."""
    return _sign("Trusted Root")


@pytest.fixture
async def session(root: Signed) -> AsyncGenerator[aiohttp.ClientSession]:
    """Return a session on the connector that trusts only the root."""
    context = ssl.create_default_context(cadata=root.der)
    async with aiohttp.ClientSession(connector=IssuerFetchingConnector(context)) as session:
        yield session


async def _get(session: aiohttp.ClientSession, url: str) -> str:
    async with session.get(url) as resp:
        return await resp.text()


async def test_missing_intermediate_is_downloaded_once(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """Parallel and later requests succeed with a single download."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))

    results = await asyncio.gather(*(_get(session, url) for _ in range(4)), return_exceptions=True)
    assert results == ["ok"] * 4
    assert await _get(session, url) == "ok"
    assert issuer_site.requests == 1
    assert issuer_site.last_request == ("/issuer.crt", f"127.0.0.1:{issuer_site.server_port}")


@pytest.mark.parametrize("self_signed", [True, False])
async def test_untrusted_issuer_is_rejected(
    session: aiohttp.ClientSession, issuer_site: LocalServer, start_portal: Callable[[Signed], str], self_signed: bool
) -> None:
    """An attacker's CA behind the URL never becomes trusted, neither as a root nor as an intermediate."""
    attacker = _sign("Attacker", None if self_signed else _sign("Trusted Root"))
    issuer_site.body = attacker.der
    url = start_portal(_sign(HOST, attacker, ca=False, issuer_url=_issuer_url(issuer_site)))

    for _ in range(2):
        with pytest.raises(aiohttp.ClientConnectorCertificateError):
            _ = await _get(session, url)
    assert issuer_site.requests == 2


async def test_untrusted_issuer_is_rejected_after_a_recovery(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """The intermediate added earlier doesn't vouch for whatever the next download returns.

    An attacker on the network can fail the verified handshake, pass the unverified
    one through to the real portal and answer the download with their own CA.
    """
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))
    assert await _get(session, url) == "ok"
    connector = cast(IssuerFetchingConnector, session.connector)

    attacker = _sign("Attacker", _sign("Intermediate"))  # claims to be issued by the real intermediate
    issuer_site.body = attacker.der

    assert not await connector._add_issuer(connector._last_attempt, HOST, URL(url).port or 0)
    evil_url = start_portal(_sign(HOST, attacker, ca=False))
    with pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, evil_url)


async def test_ca_below_an_added_intermediate_is_rejected(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """Only the roots trusted from the start count, even for a CA the added intermediate really signed."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))
    assert await _get(session, url) == "ok"

    below = _sign("Below", intermediate)
    issuer_site.body = below.der
    url = start_portal(_sign(HOST, below, ca=False, issuer_url=_issuer_url(issuer_site)))
    with pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, url)
    assert issuer_site.requests == 2


async def test_second_connection_is_verified(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, tmp_path: Path
) -> None:
    """A successful download doesn't let an attacker take over the connection that follows."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    real = _sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site))
    attacker = _sign(HOST, _sign("Attacker"), ca=False)

    portal = _portal(tmp_path, attacker, real, attacker)
    with _running(portal), pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, _url(portal))
    attempt = cast(IssuerFetchingConnector, session.connector)._last_attempt
    assert attempt
    assert attempt.succeeded is True
    assert portal.requests == 0


async def test_nothing_is_sent_without_verification(
    session: aiohttp.ClientSession, issuer_site: LocalServer, tmp_path: Path
) -> None:
    """A server that can't be verified gets no request, so no password and no cookie."""
    attacker = _sign("Attacker")
    issuer_site.body = attacker.der
    leaf = _sign(HOST, attacker, ca=False, issuer_url=_issuer_url(issuer_site))

    portal = _portal(tmp_path, leaf)
    with _running(portal), pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, _url(portal))
    assert issuer_site.requests == 1
    assert portal.requests == 0


@pytest.mark.parametrize("forged", ["issuer", "server certificate"])
def test_forged_certificates_skip_the_chain_verification(
    root: Signed, monkeypatch: pytest.MonkeyPatch, forged: str
) -> None:
    """Verifying a chain made to be slow would block the event loop, so a wrong signature ends it before."""
    connector = Mock(_roots=[root.der])
    policy_builder = Mock()
    monkeypatch.setattr(connector_module, "PolicyBuilder", policy_builder)
    issuer = _sign("Intermediate", _sign("Trusted Root") if forged == "issuer" else root)
    leaf = _sign(HOST, _sign("Intermediate") if forged == "server certificate" else issuer, ca=False)

    with pytest.raises(ValueError, match="trusted root"):
        IssuerFetchingConnector._verify_issuer(connector, leaf.cert, issuer.cert, HOST)
    policy_builder.assert_not_called()


async def test_issuer_outside_the_chain_is_rejected(root: Signed) -> None:
    """A chain that is valid without the download, here another certificate for the root's key, doesn't vouch for it."""
    downloaded = _sign("Trusted Root", root, key=root.key)
    leaf = _sign(HOST, root, ca=False)
    connector = IssuerFetchingConnector(ssl.create_default_context(cadata=root.der))

    with pytest.raises(ValueError, match="not part of"):
        connector._verify_issuer(leaf.cert, downloaded.cert, HOST)
    await connector.close()


async def test_unrelated_issuer_is_rejected(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A server certificate that is valid without the download doesn't vouch for it."""
    issuer_site.body = _sign("Attacker", _sign("Trusted Root")).der
    url = start_portal(_sign(HOST, root, ca=False, issuer_url=_issuer_url(issuer_site)))
    connector = cast(IssuerFetchingConnector, session.connector)

    assert not await connector._add_issuer(None, HOST, URL(url).port or 0)
    assert issuer_site.requests == 1


async def test_wrong_host_is_rejected(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A valid chain for another host adds nothing."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    url = start_portal(_sign("other.example", intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))

    with pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, url)
    assert issuer_site.requests == 1
    attempt = cast(IssuerFetchingConnector, session.connector)._last_attempt
    assert attempt
    assert attempt.succeeded is False


async def test_complete_chain_downloads_nothing(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A server that sends everything the client needs is connected to directly."""
    url = start_portal(_sign(HOST, root, ca=False, issuer_url=_issuer_url(issuer_site)))

    assert await _get(session, url) == "ok"
    assert issuer_site.requests == 0


async def test_other_certificate_errors_download_nothing(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A complete chain for the wrong host fails without looking for an issuer."""
    url = start_portal(_sign("other.example", root, ca=False, issuer_url=_issuer_url(issuer_site)))

    with pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, url)
    assert issuer_site.requests == 0


@pytest.mark.parametrize(
    "case", ["no url", "https url", "not a certificate", "unknown version", "too large", "endless headers"]
)
async def test_unusable_issuer_keeps_the_original_error(
    session: aiohttp.ClientSession,
    root: Signed,
    issuer_site: LocalServer,
    start_portal: Callable[[Signed], str],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """Whatever goes wrong with the download, the request fails with the certificate error."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_url: str | None = _issuer_url(issuer_site)
    match case:
        case "no url":
            issuer_url = None
        case "https url":
            issuer_url = "https://localhost/issuer.crt"
        case "not a certificate":
            issuer_site.body = b"<html>"
        case "unknown version":
            issuer_site.body = intermediate.der.replace(b"\xa0\x03\x02\x01\x02", b"\xa0\x03\x02\x01\x07", 1)
        case "too large":
            monkeypatch.setattr(connector_module, "_ISSUER_MAX_BYTES", len(intermediate.der))
        case _:
            issuer_site.endless_headers = True
            monkeypatch.setattr(connector_module, "_ISSUER_TIMEOUT", 60)
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=issuer_url))

    async with asyncio.timeout(5):
        with pytest.raises(aiohttp.ClientConnectorCertificateError):
            _ = await _get(session, url)


async def test_parallel_requests_share_a_failed_download(
    session: aiohttp.ClientSession,
    root: Signed,
    issuer_site: LocalServer,
    start_portal: Callable[[Signed], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An issuer that never answers costs a poll one timeout, not one per request. The next poll tries again."""
    monkeypatch.setattr(connector_module, "_ISSUER_TIMEOUT", 0.5)
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_site.silent = Event()
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))

    try:
        async with asyncio.timeout(5):
            first = [asyncio.ensure_future(_get(session, url)) for _ in range(3)]
            await asyncio.sleep(0.2)
            late = asyncio.ensure_future(_get(session, url))
            results = await asyncio.gather(*first, late, return_exceptions=True)
    finally:
        issuer_site.silent.set()
    assert [type(result) for result in results] == [aiohttp.ClientConnectorCertificateError] * 4
    assert issuer_site.requests == 1

    issuer_site.silent = None
    assert await _get(session, url) == "ok"


async def test_cancelled_download_is_repeated_by_the_next_request(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A request cancelled during the download doesn't fail the ones waiting for it."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_site.silent = silent = Event()
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))

    try:
        async with asyncio.timeout(5):
            first = asyncio.ensure_future(_get(session, url))
            while not issuer_site.requests:
                await asyncio.sleep(0.01)
            waiting = asyncio.ensure_future(_get(session, url))
            await asyncio.sleep(0.2)
            issuer_site.silent = None
            _ = first.cancel()
            assert await waiting == "ok"
    finally:
        silent.set()


async def test_renewal_under_another_intermediate(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """A portal that changes its CA and still sends no intermediate recovers without a restart."""
    for name in ("Intermediate", "Next Intermediate"):
        intermediate = _sign(name, root)
        issuer_site.body = intermediate.der
        url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=_issuer_url(issuer_site)))
        assert await _get(session, url) == "ok"
    assert issuer_site.requests == 2


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::1]"])
async def test_issuer_url_cannot_reach_the_local_network(
    session: aiohttp.ClientSession,
    root: Signed,
    issuer_site: LocalServer,
    start_portal: Callable[[Signed], str],
    monkeypatch: pytest.MonkeyPatch,
    host: str,
) -> None:
    """An address or a name that resolves to a local one gets no request, even with a valid intermediate."""
    monkeypatch.setattr(connector_module, "_is_public", IS_PUBLIC)
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_url = f"http://{host}:{issuer_site.server_port}/issuer.crt"
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=issuer_url))

    with pytest.raises(aiohttp.ClientConnectorCertificateError):
        _ = await _get(session, url)
    assert issuer_site.requests == 0


async def test_issuer_is_downloaded_from_the_checked_address(
    session: aiohttp.ClientSession,
    root: Signed,
    issuer_site: LocalServer,
    start_portal: Callable[[Signed], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The name is looked up once, a second answer could be a local address."""
    lookups: list[object] = []
    getaddrinfo = socket.getaddrinfo

    def lookup(host: str | None, *args: int, **kwargs: int) -> object:
        if host == "issuer.example":
            lookups.append(host)
            host = "127.0.0.1"
        return getaddrinfo(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", lookup)
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_url = f"http://issuer.example:{issuer_site.server_port}/issuer.crt"
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=issuer_url))

    assert await _get(session, url) == "ok"
    assert issuer_site.last_request == ("/issuer.crt", f"issuer.example:{issuer_site.server_port}")
    assert len(lookups) == 1


async def test_issuer_url_cannot_inject_headers(
    session: aiohttp.ClientSession, root: Signed, issuer_site: LocalServer, start_portal: Callable[[Signed], str]
) -> None:
    """Encoded line breaks in the URL stay encoded in the request."""
    intermediate = _sign("Intermediate", root)
    issuer_site.body = intermediate.der
    issuer_url = _issuer_url(issuer_site) + "%0D%0AX-Injected:1"
    url = start_portal(_sign(HOST, intermediate, ca=False, issuer_url=issuer_url))

    assert await _get(session, url) == "ok"
    assert issuer_site.last_request == (
        "/issuer.crt%0D%0AX-Injected:1",
        f"127.0.0.1:{issuer_site.server_port}",
    )


@pytest.mark.parametrize(
    ("address", "public"),
    [
        ("104.18.20.226", True),
        ("10.0.0.1", False),
        ("100.64.0.1", False),
        ("127.0.0.1", False),
        ("169.254.169.254", False),
        ("192.168.1.1", False),
        ("0.0.0.0", False),
    ],
)
def test_public_addresses(address: str, public: bool) -> None:
    """Only addresses on the internet count as public."""
    assert connector_module._is_public(address) is public


async def test_connector_does_not_share_its_context(hass: HomeAssistant) -> None:
    """Certificates added for one meter's session reach no other session."""
    first, second = await async_create_connector(hass), await async_create_connector(hass)

    assert first._context is not second._context
    assert first._context.verify_mode is ssl.CERT_REQUIRED
    assert first._context.check_hostname
