"""aiohttp connector that completes a certificate chain sent without its intermediate."""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
from collections.abc import Iterable
from dataclasses import dataclass
from ipaddress import IPv4Address
from typing import TYPE_CHECKING, cast, override

import aiohttp
from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import AuthorityInformationAccessOID
from cryptography.x509.verification import PolicyBuilder, Store
from homeassistant.core import HomeAssistant
from homeassistant.util.ssl import create_client_context, get_default_no_verify_context
from yarl import URL

if TYPE_CHECKING:
    from aiohttp import ClientRequest, ClientTimeout
    from aiohttp.connector import Connection
    from aiohttp.tracing import Trace

_LOGGER = logging.getLogger(__name__)

_ISSUER_MAX_BYTES = 64 * 1024
_ISSUER_TIMEOUT = 10

# OpenSSL's X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY, how a missing intermediate shows up
_VERIFY_CODE_MISSING_ISSUER = 20


async def async_create_connector(hass: HomeAssistant) -> IssuerFetchingConnector:
    """Return a connector with an SSL context of its own, because it adds certificates to it."""
    return IssuerFetchingConnector(await hass.async_add_executor_job(create_client_context))


@dataclass(frozen=True, eq=False)
class _Attempt:
    """A finished attempt to add the intermediate. Each one is distinct, also with the same outcome."""

    succeeded: bool


class IssuerFetchingConnector(aiohttp.TCPConnector):
    """Connector that downloads a missing intermediate certificate, like browsers do.

    A server has to send its intermediate certificate along. When it doesn't,
    browsers download it from the URL in the server's certificate (Authority
    Information Access), while Python fails the connection.
    """

    _context: ssl.SSLContext
    _issuer_lock: asyncio.Lock
    _last_attempt: _Attempt | None
    _roots: list[bytes]

    def __init__(self, context: ssl.SSLContext) -> None:
        """Initialize the connector with an SSL context that nothing else uses."""
        super().__init__(ssl=context)  # pyright: ignore[reportUnknownMemberType]
        self._context = context
        self._issuer_lock = asyncio.Lock()
        self._last_attempt = None
        self._roots = context.get_ca_certs(binary_form=True)

    @override
    async def connect(self, req: ClientRequest, traces: list[Trace], timeout: ClientTimeout) -> Connection:
        """Connect, and try once more with the intermediate if the server didn't send it."""
        seen = self._last_attempt
        try:
            return await super().connect(req, traces, timeout)
        except aiohttp.ClientConnectorCertificateError as err:
            cause = err.certificate_error
            if (
                not isinstance(cause, ssl.SSLCertVerificationError)
                or cause.verify_code != _VERIFY_CODE_MISSING_ISSUER
                or not await self._add_issuer(seen, err.host, err.port or 443)
            ):
                raise
        return await super().connect(req, traces, timeout)

    async def _add_issuer(self, seen: _Attempt | None, host: str, port: int) -> bool:
        """Add the server's intermediate and return whether that worked.

        Requests waiting for the same attempt share its outcome: `seen` is the last
        attempt that was finished when the request started.
        """
        async with self._issuer_lock:
            attempt = self._last_attempt
            if attempt is None or attempt is seen:
                attempt = self._last_attempt = _Attempt(await self._try_to_add_issuer(host, port))
            return attempt.succeeded

    async def _try_to_add_issuer(self, host: str, port: int) -> bool:
        """Download, verify and add the server's intermediate. Return False if any of it fails."""
        try:
            async with asyncio.timeout(_ISSUER_TIMEOUT):
                leaf = await _fetch_server_certificate(host, port)
                issuer = await _download_issuer(leaf)
            self._verify_issuer(leaf, issuer, host)
            self._context.load_verify_locations(cadata=issuer.public_bytes(Encoding.DER))
        except Exception as err:  # untrusted input, and the caller raises the original error
            _LOGGER.debug("Could not get the intermediate certificate of %s: %s", host, type(err).__name__)
            return False
        _LOGGER.debug("%s did not send its intermediate certificate, downloaded it", host)
        return True

    def _verify_issuer(self, leaf: x509.Certificate, issuer: x509.Certificate, host: str) -> None:
        """Raise unless `issuer` itself links the server's certificate to a root trusted from the start.

        Neither certificate came over a verified connection, and the context trusts
        whatever is added to it. A valid chain alone isn't enough: it has to be
        valid because of `issuer`, not because of an intermediate added earlier.

        The signatures are checked on their own first. Verifying the chain can block
        the event loop for a noticeable time if the certificates are made for it (a
        thread wouldn't help, cryptography holds the GIL), so forged ones don't get there.
        """
        # Only the matching root is parsed, some of the others violate RFC 5280 and cryptography will reject them
        name = issuer.issuer.public_bytes()
        candidates = [x509.load_der_x509_certificate(root) for root in self._roots if name in root]
        roots = [root for root in candidates if _is_signed_by(issuer, root)]
        if not roots or not _is_signed_by(leaf, issuer):
            raise ValueError("Downloaded certificate does not link the server's certificate to a trusted root")
        chain = PolicyBuilder().store(Store(roots)).build_server_verifier(x509.DNSName(host)).verify(leaf, [issuer])
        if issuer not in chain[1:]:
            raise ValueError("Downloaded certificate is not part of the server's chain")


async def _download_issuer(leaf: x509.Certificate) -> x509.Certificate:
    """Download the certificate that signed `leaf`.

    The URL comes from an unverified certificate, so anyone may be behind it. The
    request only goes to a public address, to keep it out of the local network.
    IPv4 is enough, the portal has no other address.

    The request is written by hand instead of using aiohttp, because this way
    - the whole response is limited, headers included (aiohttp before 3.13.4,
      which Home Assistant before 2026.4 ships, reads endless headers)
    - it goes to the address that was checked, without a second DNS lookup that
      could return a local one
    - redirects, which could lead into the local network, are not followed
    - nothing is decompressed, so a small response can't grow past the limit
    """
    url = _issuer_url(leaf)
    port = url.port or 80
    found = await asyncio.get_running_loop().getaddrinfo(url.raw_host, port, family=socket.AF_INET)
    address = str(found[0][4][0])
    if not _is_public(address):
        raise ValueError("Issuer URL does not point to a public address")
    reader, writer = await asyncio.open_connection(address, port)
    try:
        request = f"GET {url.raw_path_qs} HTTP/1.0\r\nHost: {url.host_port_subcomponent}\r\nConnection: close\r\n\r\n"
        writer.write(request.encode("ascii"))
        response = b""
        while chunk := await reader.read(_ISSUER_MAX_BYTES):
            response += chunk
            if len(response) > _ISSUER_MAX_BYTES:
                raise ValueError("Issuer response is too large")
    finally:
        writer.transport.abort()
    # The status doesn't matter: only the right certificate passes the verification
    return x509.load_der_x509_certificate(response.partition(b"\r\n\r\n")[2])


def _is_public(address: str) -> bool:
    """Return whether an IPv4 address is on the internet."""
    return IPv4Address(address).is_global


async def _fetch_server_certificate(host: str, port: int) -> x509.Certificate:
    """Return the server's certificate without verifying it. Nothing is sent over the connection."""
    _, writer = await asyncio.open_connection(host, port, ssl=get_default_no_verify_context(), server_hostname=host)
    try:
        tls = cast(ssl.SSLObject, writer.get_extra_info("ssl_object"))
        return x509.load_der_x509_certificate(tls.getpeercert(binary_form=True) or b"")
    finally:
        writer.transport.abort()


def _is_signed_by(certificate: x509.Certificate, issuer: x509.Certificate) -> bool:
    """Return whether `issuer` signed `certificate`. Says nothing about whether either is valid."""
    try:
        certificate.verify_directly_issued_by(issuer)
    except (InvalidSignature, TypeError, ValueError):
        return False
    return True


def _issuer_url(leaf: x509.Certificate) -> URL:
    """Return the URL of the certificate that signed `leaf`, plain HTTP as CAs publish it."""
    access = leaf.extensions.get_extension_for_class(x509.AuthorityInformationAccess).value
    for description in cast(Iterable[x509.AccessDescription], access):
        location = description.access_location
        if (
            description.access_method == AuthorityInformationAccessOID.CA_ISSUERS
            and isinstance(location, x509.UniformResourceIdentifier)
            and location.value.startswith("http://")
        ):
            return URL(location.value)
    raise ValueError("Certificate names no issuer URL")
