"""O-5: an AI client's document -- the address, the request, the document,
the redirect_uri (app/oauth/cimd.py).

The request runs against LOCAL servers over TLS: an authority made here
signs a certificate for `client.test` (and one for `other.test`), the
client trusts that authority through TLS_TRUST, the name is resolved by
the test (socket.getaddrinfo replaced for the test's names alone), the
port is the server's (DIAL_PORT) and address_allowed lets the server's
loopback address through. The tests of internal addresses keep the real
rule AND the suite's network tripwire: a connection attempted after the
rule refused would raise there.

Mutations of the gate, each red here:
  M1  a host outside the list accepted         -> TestTheAddress
  M2  redirects followed                       -> TestTheRequest redirect
  M3  the bound of the size after the read     -> TestTheRequest too large
  M4a/b/c/d an internal address accepted (IPv4, IPv6, ::ffff:, one of
      several)                                 -> TestTheRule, TestInternal
  M5  the connection to the name resolved again -> TestTheRequest rebinding
  M7  the document's client_id not compared    -> TestTheDocument
  M8  the host compared with its case          -> TestTheAddress
  M9  the certificate not checked by the name  -> TestTheRequest tls
  M13 the per-phase timeouts alone             -> TestTheRequest timeout
  M14 a loopback's port freedom given to https -> TestTheRedirectUri
  Mr3 a NUL in the name taken, Mr3b a mark of bidi taken, Mr3c a name of
      any length, Mr3d a logo of any length   -> TestTheDocument
"""

import asyncio
import datetime
import gzip
import ipaddress
import json
import socket
import ssl
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from app.oauth import cimd
from app.oauth.cimd import (
    BODY_MAX_BYTES,
    CLIENT_ID_MAX,
    CLIENT_NAME_MAX,
    Client,
    NotAClient,
    address_allowed,
    check_client_id,
    fetch_document,
    read_document,
    redirect_uri_allowed,
)

# Taken at import, before the suite's tripwire replaces it (tests/
# conftest.py http_network_tripwire patches it after collection).
_REAL_TRANSPORT = httpx.AsyncHTTPTransport.handle_async_request
_REAL_RULE = cimd.address_allowed

HOST = "client.test"
CLIENT_ID = "https://client.test/oauth/client.json"
HOSTS = ["claude.test", "client.test"]


def _document(**changes: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "client_id": CLIENT_ID,
        "client_name": "Test client",
        "redirect_uris": ["https://client.test/callback"],
        "token_endpoint_auth_method": "none",
    }
    document.update(changes)
    return {key: value for key, value in document.items() if value is not ...}


# -----------------------------------------------------------------------------
# 1 -- the address
# -----------------------------------------------------------------------------


class TestTheAddress:
    @pytest.mark.parametrize(("client_id", "word"), [
        ("https://client.test/" + "a" * 2048, NotAClient.TOO_LONG),
        ("", NotAClient.CHARACTERS),
        ("https://client.test/a b", NotAClient.CHARACTERS),
        ("https://client.test\\@evil.test/x", NotAClient.CHARACTERS),
        ("https://client.test/\u043a", NotAClient.CHARACTERS),
        ("https://client.test/x\n", NotAClient.CHARACTERS),
        ("http://client.test/x", NotAClient.SCHEME),
        ("ftp://client.test/x", NotAClient.SCHEME),
        ("https://client.test/x#part", NotAClient.FRAGMENT),
        ("https://client.test/x?a=1", NotAClient.QUERY),
        ("https://client.test/x?", NotAClient.QUERY),
        ("https://user@client.test/x", NotAClient.USERINFO),
        ("https://user:pw@client.test/x", NotAClient.USERINFO),
        ("https://@client.test/x", NotAClient.USERINFO),
        ("https://client.test:8443/x", NotAClient.PORT),
        ("https://client.test:80/x", NotAClient.PORT),
        ("https://client.test", NotAClient.PATH),
        ("https://client.test/", NotAClient.PATH),
        ("https://client.test/a/../x", NotAClient.DOT_SEGMENT),
        ("https://client.test/./x", NotAClient.DOT_SEGMENT),
        ("https://client.test/a/%2E%2e/x", NotAClient.DOT_SEGMENT),
        ("https://client.test/a/.%2E", NotAClient.DOT_SEGMENT),
        ("https://evil.test/x", NotAClient.HOST),
        ("https://sub.client.test/x", NotAClient.HOST),
        ("https://client.test.evil.test/x", NotAClient.HOST),
        ("https://client.test./x", NotAClient.HOST),
        ("https://127.0.0.1/x", NotAClient.HOST),
        ("https://[::1]/x", NotAClient.HOST),
    ])
    def test_each_refusal_is_its_word(self, client_id: str, word: NotAClient) -> None:
        assert check_client_id(client_id, HOSTS) is word

    @pytest.mark.parametrize("client_id", [
        CLIENT_ID,
        "https://client.test:443/oauth/client.json",
        "https://Client.TEST/oauth/client.json",
        "HTTPS://client.test/x",
        "https://client.test/a%20b",
        "https://client.test/x/",
    ])
    def test_the_good_ones_pass(self, client_id: str) -> None:
        """The pair: the rules refuse what they name and nothing more. The
        host's case does not matter (M8); the port 443 is the port."""
        url = check_client_id(client_id, HOSTS)
        assert isinstance(url, httpx.URL)
        assert url.host == HOST

    def test_the_list_is_read_without_case_and_space(self) -> None:
        assert isinstance(check_client_id(CLIENT_ID, [" Client.Test "]), httpx.URL)
        assert check_client_id(CLIENT_ID, []) is NotAClient.HOST
        assert check_client_id(CLIENT_ID, ["", " "]) is NotAClient.HOST

    def test_the_bound_is_2048(self) -> None:
        head = "https://client.test/"
        assert isinstance(
            check_client_id(head + "a" * (2048 - len(head)), HOSTS), httpx.URL,
        )
        assert check_client_id(
            head + "a" * (2049 - len(head)), HOSTS,
        ) is NotAClient.TOO_LONG

    def test_the_value_is_not_in_the_refusal(self) -> None:
        mark = "kumquat4471"
        for client_id in (
            f"https://{mark}.test/x", f"https://client.test/{mark}?q",
            f"https://{mark}@client.test/x",
        ):
            word = check_client_id(client_id, HOSTS)
            assert isinstance(word, NotAClient)
            assert mark not in str(word) and mark not in repr(word)


# -----------------------------------------------------------------------------
# 2 -- the rule of an address
# -----------------------------------------------------------------------------

_INTERNAL = [
    # IPv4
    "127.0.0.1", "127.8.8.8", "10.0.0.1", "172.16.0.1", "192.168.1.1",
    "169.254.169.254", "100.64.0.1", "0.0.0.0", "192.0.0.1", "192.0.2.1",
    "198.18.0.1", "224.0.0.1", "239.255.255.250", "240.0.0.1",
    "255.255.255.255",
    # IPv6
    "::1", "::", "fe80::1", "fe80::1%1", "fc00::1", "fd12:3456::1",
    "ff02::1", "ff0e::1", "fec0::1", "2001:db8::1", "64:ff9b::a00:1",
    "64:ff9b::808:808", "64:ff9b:1::1", "2002:808:808::1", "2001:0:4136::1",
    "::127.0.0.1",
    # IPv4-mapped
    "::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254",
    "::ffff:224.0.0.1",
    # not an address
    "client.test", "",
]
_PUBLIC = ["8.8.8.8", "1.1.1.1", "2606:4700::1111", "2a00:1450:4001::1",
           "::ffff:8.8.8.8"]


class TestTheRule:
    @pytest.mark.parametrize("address", _INTERNAL)
    def test_internal_is_refused(self, address: str) -> None:
        assert address_allowed(address) is False

    @pytest.mark.parametrize("address", _PUBLIC)
    def test_public_is_allowed(self, address: str) -> None:
        """The pair: the rule lets the internet through."""
        assert address_allowed(address) is True

    def test_the_kinds_are_all_here(self) -> None:
        """Each kind of the form has an IPv4 and an IPv6 case above."""
        parsed = [
            ipaddress.ip_address(a.split("%")[0]) for a in _INTERNAL
            if a and a != "client.test"
        ]
        for kind in ("is_private", "is_loopback", "is_link_local",
                     "is_multicast", "is_reserved"):
            versions = {ip.version for ip in parsed if getattr(ip, kind)}
            assert versions == {4, 6}, kind


# -----------------------------------------------------------------------------
# 3 -- the document and the redirect_uri
# -----------------------------------------------------------------------------


class TestTheDocument:
    def test_a_good_one(self) -> None:
        client = read_document(CLIENT_ID, _document(logo_uri="https://client.test/l.png"))
        assert client == Client(
            client_id=CLIENT_ID,
            redirect_uris=("https://client.test/callback",),
            client_name="Test client",
            logo_uri="https://client.test/l.png",
        )

    def test_the_least_one(self) -> None:
        """No name, no logo, no method: a client all the same."""
        client = read_document(CLIENT_ID, {
            "client_id": CLIENT_ID, "redirect_uris": ["http://localhost/cb"],
        })
        assert isinstance(client, Client)
        assert client.client_name is None and client.logo_uri is None

    @pytest.mark.parametrize("value", [
        ..., None, "", "https://client.test/oauth/other.json",
        "https://Client.test/oauth/client.json", CLIENT_ID + "/", 5,
    ])
    def test_the_client_id_is_the_address_byte_for_byte(self, value: Any) -> None:
        assert read_document(
            CLIENT_ID, _document(client_id=value),
        ) is NotAClient.CLIENT_ID

    @pytest.mark.parametrize("value", [
        "none", "private_key_jwt", "client_secret_basic", "", "None",
        None, 5, [], {}, ["none", "private_key_jwt"],
    ], ids=repr)
    def test_the_method_is_not_read(self, value: Any) -> None:
        """O-5b (A1-A3): what the document says of its way into /token is
        no reason to refuse it -- any value, of any type, gives the very
        Client of the document without the field. Was "a public client
        only" (O-5) until the form's ed. 7, section 3: comms lets only
        `none` with PKCE in at /token, the client chooses."""
        without = read_document(
            CLIENT_ID, _document(token_endpoint_auth_method=...),
        )
        assert isinstance(without, Client)
        assert read_document(
            CLIENT_ID, _document(token_endpoint_auth_method=value),
        ) == without

    def test_chatgpts_document_is_read(self) -> None:
        """O-5b: a document of ChatGPT's form -- `private_key_jwt`, `none`
        among its methods, its own keys and grants -- read on its host;
        what comms does not read stays out of the Client."""
        client_id = "https://chatgpt.com/oauth/o5b7f3c2a9d14e/client.json"
        callback = "https://chatgpt.com/connector/oauth/o5b7f3c2a9d14e"
        url = check_client_id(client_id, ["chatgpt.com"])
        assert isinstance(url, httpx.URL)
        assert read_document(client_id, {
            "client_id": client_id,
            "client_uri": "https://chatgpt.com/",
            "redirect_uris": [callback],
            "token_endpoint_auth_method": "private_key_jwt",
            "token_endpoint_auth_methods_supported": ["none", "private_key_jwt"],
            "token_endpoint_auth_signing_alg": "RS256",
            "grant_types": ["authorization_code", "refresh_token"],
            "response_types": ["code"],
            "jwks_uri": "https://chatgpt.com/oauth/jwks.json",
        }) == Client(
            client_id=client_id, redirect_uris=(callback,),
            client_name=None, logo_uri=None,
        )

    @pytest.mark.parametrize("value", [
        ..., None, [], "https://client.test/cb", [5], [None],
        ["https://client.test/cb", "http://client.test/cb"],
        ["http://evil.test/cb"], ["https://client.test/cb#f"],
        ["ftp://client.test/cb"], ["https://user@client.test/cb"],
        ["https:///cb"], ["client.test/cb"], ["http://localhost:port/cb"],
        ["http://127.0.0.2/cb"], ["http://localhost.evil.test/cb"],
        ["https://client.test/c b"],
    ])
    def test_the_redirect_uris(self, value: Any) -> None:
        assert read_document(
            CLIENT_ID, _document(redirect_uris=value),
        ) is NotAClient.REDIRECT_URIS

    @pytest.mark.parametrize("value", [
        ["https://client.test/cb"],
        ["https://other.test:8443/cb?x=1"],
        ["http://localhost/cb"], ["http://LOCALHOST:1234/cb"],
        ["http://127.0.0.1:65535/cb"], ["http://[::1]:3000/cb"],
        ["https://client.test/cb", "http://127.0.0.1/cb"],
    ])
    def test_the_good_redirect_uris(self, value: list[str]) -> None:
        client = read_document(CLIENT_ID, _document(redirect_uris=value))
        assert isinstance(client, Client)
        assert client.redirect_uris == tuple(value)

    @pytest.mark.parametrize("value", [None, "", 5, ["a"]])
    def test_the_name_if_any_is_a_string(self, value: Any) -> None:
        assert read_document(
            CLIENT_ID, _document(client_name=value),
        ) is NotAClient.CLIENT_NAME

    @pytest.mark.parametrize("value", [
        None, "", 5, "http://client.test/l.png", "client.test/l.png",
        "https://client.test/l.png#x", "data:image/png;base64,AAAA",
        "https://client.test/" + "l" * (CLIENT_ID_MAX - 19),
    ])
    def test_the_logo_if_any_is_https(self, value: Any) -> None:
        """Mr3d. And at most CLIENT_ID_MAX characters, as an address of
        comms' -- bounded until R-C by the document's 64 KB alone."""
        assert read_document(
            CLIENT_ID, _document(logo_uri=value),
        ) is NotAClient.LOGO_URI

    def test_the_longest_logo(self) -> None:
        """The pair of the bound: a logo of CLIENT_ID_MAX characters."""
        logo = "https://client.test/" + "l" * (CLIENT_ID_MAX - 20)
        assert len(logo) == CLIENT_ID_MAX
        client = read_document(CLIENT_ID, _document(logo_uri=logo))
        assert isinstance(client, Client) and client.logo_uri == logo

    @pytest.mark.parametrize("value", [
        "Unit\x00Client", "Unit\x07", "Unit\x1bClient", "Unit\x7f",
        "Unit\x85Client", "Unit\u200eClient", "Unit\u202eClient",
        "\u2066Unit\u2069", "Unit\u061c", "Unit\u200bClient", "\ufeffUnit",
        "Unit\U000e0041", "Unit\u2028Client", "Unit\u2029", "Unit\ud800",
        "Unit\nClient", "x" * (CLIENT_NAME_MAX + 1),
    ], ids=repr)
    def test_the_name_is_text_to_show(self, value: str) -> None:
        """Mr3, Mr3b, Mr3c. The name is shown on comms' page and in the
        product's listing: no control (Cc: NUL among them, which the
        database refuses -- a 500 of every /authorize), no format character
        (Cf: the marks, embeddings and isolates of bidi, the zero-width
        ones, the BOM, the tags), no surrogate (Cs: the database refuses it
        too), no line or paragraph separator; at most CLIENT_NAME_MAX code
        points -- bounded until R-C by the document's 64 KB alone. The
        client is refused, as for a name that is no string."""
        assert read_document(
            CLIENT_ID, _document(client_name=value),
        ) is NotAClient.CLIENT_NAME

    @pytest.mark.parametrize("value", [
        "Claude", "ChatGPT", "Test client", "Клиент «Юнит»", "客户端",
        "Unit Client 🤖", "Unit\u00a0Client", "x" * CLIENT_NAME_MAX, "x",
    ], ids=repr)
    def test_a_name_to_show(self, value: str) -> None:
        """The pair: a name of any script, a space of its own, an emoji, 1
        and CLIENT_NAME_MAX code points -- read as it is."""
        client = read_document(CLIENT_ID, _document(client_name=value))
        assert isinstance(client, Client) and client.client_name == value


_LOOPBACK = (
    "http://localhost/cb", "http://127.0.0.1:8000/cb", "http://[::1]/cb?a=1",
)
_CLIENT = Client(
    client_id=CLIENT_ID,
    redirect_uris=("https://client.test/callback", *_LOOPBACK),
    client_name=None,
    logo_uri=None,
)


class TestTheRedirectUri:
    @pytest.mark.parametrize("requested", [
        "https://client.test/callback", *_LOOPBACK,
        "http://localhost:51234/cb", "http://127.0.0.1/cb",
        "http://127.0.0.1:9/cb", "http://[::1]:7777/cb?a=1",
    ])
    def test_allowed(self, requested: str) -> None:
        assert redirect_uri_allowed(_CLIENT, requested) is True

    @pytest.mark.parametrize("requested", [
        "https://client.test/callback/", "https://client.test/other",
        "https://client.test:8443/callback", "https://client.test/callback?x",
        "https://client.test/callback#f", "https://CLIENT.test/callback",
        "http://client.test/callback",
        "http://localhost:51234/other", "http://localhost:51234/cb?x",
        "http://127.0.0.1:8000/cb#f", "http://localhost:x/cb",
        "http://127.0.0.2:8000/cb", "http://[::1]:7777/cb",
        "https://localhost/cb", "http://user@localhost/cb", "",
    ])
    def test_refused(self, requested: str) -> None:
        assert redirect_uri_allowed(_CLIENT, requested) is False

    def test_the_hosts_of_loopback_are_not_one_another(self) -> None:
        only_localhost = Client(CLIENT_ID, ("http://localhost/cb",), None, None)
        assert redirect_uri_allowed(only_localhost, "http://localhost:5/cb")
        assert not redirect_uri_allowed(only_localhost, "http://127.0.0.1:5/cb")
        assert not redirect_uri_allowed(only_localhost, "http://[::1]:5/cb")


# -----------------------------------------------------------------------------
# 4 -- the request, against local servers
# -----------------------------------------------------------------------------


def _certificates(directory: Path) -> dict[str, Any]:
    """An authority, and certificates for client.test and other.test signed
    by it: their files and the authority's PEM."""
    now = datetime.datetime.now(datetime.UTC)
    authority_key = ec.generate_private_key(ec.SECP256R1())
    authority_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "O-5 test")])
    authority = (
        x509.CertificateBuilder()
        .subject_name(authority_name).issuer_name(authority_name)
        .public_key(authority_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.KeyUsage(
            digital_signature=False, content_commitment=False,
            key_encipherment=False, data_encipherment=False, key_agreement=False,
            key_cert_sign=True, crl_sign=True, encipher_only=False,
            decipher_only=False,
        ), critical=True)
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(authority_key.public_key()),
            critical=False,
        )
        .sign(authority_key, hashes.SHA256())
    )
    found: dict[str, Any] = {
        "authority": authority.public_bytes(serialization.Encoding.PEM).decode(),
    }
    for name in ("client.test", "other.test"):
        key = ec.generate_private_key(ec.SECP256R1())
        certificate = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]))
            .issuer_name(authority_name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(days=1))
            .not_valid_after(now + datetime.timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(name)]),
                           critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None),
                           critical=True)
            .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),
                           critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(
                    authority_key.public_key(),
                ),
                critical=False,
            )
            .sign(authority_key, hashes.SHA256())
        )
        cert_file = directory / f"{name}.crt"
        key_file = directory / f"{name}.key"
        cert_file.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
        key_file.write_bytes(key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ))
        found[name] = (cert_file, key_file)
    return found


@pytest.fixture(scope="module")
def certificates(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    return _certificates(tmp_path_factory.mktemp("o5_tls"))


Request = tuple[str, dict[str, str]]
Answer = Callable[[asyncio.StreamWriter, Request], Awaitable[None]]


class Server:
    """A local HTTPS server: one answer per connection; it records each
    request's path and headers."""

    def __init__(self, address: str, answer: Answer, certificate: tuple[Path, Path]):
        self.address = address
        self.answer = answer
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(*certificate)
        self.requests: list[Request] = []
        self.connections = 0
        self.server: asyncio.Server | None = None
        self.handlers: set[asyncio.Task[Any]] = set()

    async def handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
    ) -> None:
        self.connections += 1
        task = asyncio.current_task()
        assert task is not None
        self.handlers.add(task)
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.decode("latin-1").split("\r\n")
            path = lines[0].split(" ")[1]
            pairs = (line.partition(":") for line in lines[1:] if line)
            headers = {
                name.strip().lower(): value.strip() for name, _, value in pairs
            }
            self.requests.append((path, headers))
            await self.answer(writer, (path, headers))
        except (ConnectionError, asyncio.IncompleteReadError, ssl.SSLError,
                asyncio.CancelledError):
            pass
        finally:
            writer.close()

    async def start(self, port: int) -> int:
        self.server = await asyncio.start_server(
            self.handle, self.address, port, ssl=self.context,
        )
        port_taken: int = self.server.sockets[0].getsockname()[1]
        return port_taken

    async def stop(self) -> None:
        assert self.server is not None
        self.server.close()
        for task in self.handlers:
            task.cancel()
        # Python 3.12's wait_closed waits for the handlers too.
        await asyncio.wait_for(self.server.wait_closed(), 10)


def _respond(
    body: bytes, status: int = 200, headers: str = "",
) -> Answer:
    async def answer(writer: asyncio.StreamWriter, request: Request) -> None:
        writer.write(
            f"HTTP/1.1 {status} X\r\nContent-Length: {len(body)}\r\n"
            f"Connection: close\r\n{headers}\r\n".encode() + body,
        )
        await writer.drain()
    return answer


def _json(document: dict[str, Any]) -> Answer:
    return _respond(json.dumps(document).encode())


class Names:
    """socket.getaddrinfo for the test's names: each call to a name takes
    the next of its answers (the last one stays); other names go to the
    real resolver."""

    def __init__(self) -> None:
        self.answers: dict[str, list[list[str] | Exception]] = {}
        self.calls: dict[str, int] = {}
        self.real = socket.getaddrinfo

    def __call__(self, host: Any, port: Any, *args: Any, **kwargs: Any) -> Any:
        name = host.decode() if isinstance(host, bytes) else host
        if name not in self.answers:
            return self.real(host, port, *args, **kwargs)
        count = self.calls.get(name, 0)
        self.calls[name] = count + 1
        answers = self.answers[name]
        answer = answers[min(count, len(answers) - 1)]
        if isinstance(answer, Exception):
            raise answer
        return [
            (socket.AF_INET6, socket.SOCK_STREAM, 6, "", (a, int(port), 0, 0))
            if ":" in a else
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", (a, int(port)))
            for a in answer
        ]


class World:
    """The servers, the names and the seams of one test."""

    def __init__(self, certificates: dict[str, Any], monkeypatch: pytest.MonkeyPatch):
        self.certificates = certificates
        self.monkeypatch = monkeypatch
        self.names = Names()
        self.allowed: set[str] = set()
        self.servers: list[Server] = []
        self.port: int | None = None
        monkeypatch.setattr(socket, "getaddrinfo", self.names)

    def real_network(self) -> None:
        """The real transport, the test's authority and the rule that lets
        the test's own addresses through."""
        self.monkeypatch.setattr(
            httpx.AsyncHTTPTransport, "handle_async_request", _REAL_TRANSPORT,
        )
        self.monkeypatch.setattr(
            cimd, "TLS_TRUST",
            ssl.create_default_context(cadata=self.certificates["authority"]),
        )
        self.monkeypatch.setattr(
            cimd, "address_allowed", lambda a: a in self.allowed or _REAL_RULE(a),
        )

    async def serve(
        self, answer: Answer, address: str = "127.0.0.1", name: str = HOST,
    ) -> Server:
        server = Server(address, answer, self.certificates[name])
        self.port = await server.start(self.port or 0)
        self.monkeypatch.setattr(cimd, "DIAL_PORT", self.port)
        self.servers.append(server)
        self.allowed.add(address)
        return server

    async def stop(self) -> None:
        for server in self.servers:
            await server.stop()


@pytest.fixture
async def world(
    certificates: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
) -> Any:
    built = World(certificates, monkeypatch)
    built.names.answers[HOST] = [["127.0.0.1"]]
    yield built
    await built.stop()


async def _fetch() -> dict[str, Any] | NotAClient:
    url = check_client_id(CLIENT_ID, HOSTS)
    assert isinstance(url, httpx.URL)
    return await fetch_document(url)


class TestTheRequest:
    async def test_a_document(self, world: World) -> None:
        """The pair of every refusal below: the server is reached, over TLS
        checked by the name, with the name as the Host, `identity` asked
        for, the name resolved once (M9: a certificate checked against the
        address would fail here)."""
        world.real_network()
        server = await world.serve(_json(_document()))
        assert await _fetch() == _document()
        assert len(server.requests) == 1
        path, headers = server.requests[0]
        assert path == "/oauth/client.json"
        assert headers["host"] == HOST
        assert headers["accept-encoding"] == "identity"
        assert world.names.calls == {HOST: 1}

    async def test_a_certificate_of_another_name(self, world: World) -> None:
        """M9: the certificate is checked against the name."""
        world.real_network()
        await world.serve(_json(_document()), name="other.test")
        assert await _fetch() is NotAClient.UNREACHABLE

    async def test_the_client_takes_nothing_from_the_environment(self) -> None:
        async with cimd.new_client() as built:
            assert built.timeout == httpx.Timeout(5.0)
            assert built.trust_env is False
            assert built.follow_redirects is False

    @pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
    async def test_a_redirect_is_not_followed(self, world: World, status: int) -> None:
        """M2: the place it points to serves a document; nobody asks."""
        world.real_network()
        good = _json(_document())
        moved = _respond(b"", status, "Location: /oauth/elsewhere.json\r\n")

        async def answer(writer: asyncio.StreamWriter, request: Request) -> None:
            await (good if request[0] == "/oauth/elsewhere.json" else moved)(
                writer, request,
            )
        server = await world.serve(answer)
        assert await _fetch() is NotAClient.REDIRECT
        assert [path for path, _ in server.requests] == ["/oauth/client.json"]

    @pytest.mark.parametrize("status", [204, 201, 404, 410, 500, 503])
    async def test_not_200(self, world: World, status: int) -> None:
        world.real_network()
        await world.serve(_respond(json.dumps(_document()).encode(), status))
        assert await _fetch() is NotAClient.STATUS

    async def test_the_whole_request_is_bounded(self, world: World) -> None:
        """M13: a byte every half second for six -- no phase of the
        client's ever times out, the whole of it does, at five."""
        world.real_network()

        async def drip(writer: asyncio.StreamWriter, request: Request) -> None:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n")
            for _ in range(12):
                writer.write(b" ")
                await writer.drain()
                await asyncio.sleep(0.5)
        await world.serve(drip)
        started = time.monotonic()
        assert await _fetch() is NotAClient.TIMEOUT
        assert 4.8 <= time.monotonic() - started < 5.8

    async def test_too_large_is_refused_at_the_bound(self, world: World) -> None:
        """M3: one byte past the bound, then the server holds the
        connection open; the refusal comes at once, not at the timeout."""
        world.real_network()

        async def big(writer: asyncio.StreamWriter, request: Request) -> None:
            writer.write(b"HTTP/1.1 200 OK\r\n\r\n" + b" " * (BODY_MAX_BYTES + 1))
            await writer.drain()
            await asyncio.sleep(30)
        await world.serve(big)
        started = time.monotonic()
        assert await _fetch() is NotAClient.TOO_LARGE
        assert time.monotonic() - started < 2.0

    async def test_65_kb_is_too_large(self, world: World) -> None:
        world.real_network()
        await world.serve(_respond(b" " * 65 * 1024))
        assert await _fetch() is NotAClient.TOO_LARGE

    async def test_the_bound_itself_is_read(self, world: World) -> None:
        """The pair: exactly BODY_MAX_BYTES is a document."""
        world.real_network()
        body = json.dumps(_document()).encode()
        await world.serve(_respond(body + b" " * (BODY_MAX_BYTES - len(body))))
        assert await _fetch() == _document()

    @pytest.mark.parametrize("coding", ["gzip", "deflate", "br", "identity, gzip"])
    async def test_only_identity(self, world: World, coding: str) -> None:
        world.real_network()
        body = gzip.compress(json.dumps(_document()).encode())
        await world.serve(_respond(body, headers=f"Content-Encoding: {coding}\r\n"))
        assert await _fetch() is NotAClient.ENCODING

    @pytest.mark.parametrize(("body", "word"), [
        (b"", NotAClient.NOT_JSON),
        (b"not json", NotAClient.NOT_JSON),
        (b"{\"client_id\": ", NotAClient.NOT_JSON),
        (b"\xff\xfe", NotAClient.NOT_JSON),
        (b"[" * 12_000 + b"]" * 12_000, NotAClient.NOT_JSON),
        (b"[]", NotAClient.NOT_OBJECT),
        (b"\"https://client.test/x\"", NotAClient.NOT_OBJECT),
        (b"null", NotAClient.NOT_OBJECT),
    ])
    async def test_not_a_json_object(
        self, world: World, body: bytes, word: NotAClient,
    ) -> None:
        world.real_network()
        await world.serve(_respond(body))
        assert await _fetch() is word

    async def test_a_cut_answer_is_the_network(self, world: World) -> None:
        world.real_network()

        async def cut(writer: asyncio.StreamWriter, request: Request) -> None:
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n{\"a\"")
            await writer.drain()
        await world.serve(cut)
        assert await _fetch() is NotAClient.UNREACHABLE

    async def test_nobody_listens(self, world: World) -> None:
        world.real_network()
        await world.serve(_json(_document()))
        world.names.answers[HOST] = [["127.0.0.3"]]
        world.allowed.add("127.0.0.3")
        assert await _fetch() is NotAClient.UNREACHABLE

    async def test_the_next_checked_address(self, world: World) -> None:
        """Nobody at the first address: the second, checked with it."""
        world.real_network()
        await world.serve(_json(_document()))
        world.names.answers[HOST] = [["127.0.0.3", "127.0.0.1"]]
        world.allowed.add("127.0.0.3")
        assert await _fetch() == _document()

    async def test_the_name_is_not_resolved_again(self, world: World) -> None:
        """M5 (DNS rebinding): the name answers the checked address once,
        then another; the connection goes to the first, and nothing
        resolves the name a second time."""
        world.real_network()
        good = await world.serve(_json(_document()))
        evil = await world.serve(
            _json(_document(redirect_uris=["https://evil.test/cb"])),
            address="127.0.0.2",
        )
        world.allowed.discard("127.0.0.2")
        world.names.answers[HOST] = [["127.0.0.1"], ["127.0.0.2"]]
        assert await _fetch() == _document()
        assert len(good.requests) == 1
        assert evil.connections == 0
        assert world.names.calls == {HOST: 1}

    @pytest.mark.parametrize("error", [
        socket.gaierror(socket.EAI_NONAME, "unknown"),
        socket.gaierror(socket.EAI_AGAIN, "again"),
        OSError("down"),
    ])
    async def test_a_name_that_does_not_resolve(
        self, world: World, error: Exception,
    ) -> None:
        world.names.answers[HOST] = [error]
        assert await _fetch() is NotAClient.UNRESOLVED

    async def test_a_name_of_no_address(self, world: World) -> None:
        world.names.answers[HOST] = [[]]
        assert await _fetch() is NotAClient.UNRESOLVED


class TestInternal:
    """The REAL rule and the suite's tripwire: refused before any
    connection (the tripwire raises at the transport)."""

    @pytest.mark.parametrize("address", [
        a for a in _INTERNAL if a and a != "client.test"
    ])
    async def test_refused_before_connecting(
        self, world: World, address: str,
    ) -> None:
        world.names.answers[HOST] = [[address]]
        assert await _fetch() is NotAClient.INTERNAL_ADDRESS

    @pytest.mark.parametrize("addresses", [
        ["8.8.8.8", "10.0.0.1"], ["10.0.0.1", "8.8.8.8"],
        ["2606:4700::1111", "::ffff:127.0.0.1"], ["8.8.8.8", "fe80::1"],
    ])
    async def test_one_internal_among_public(
        self, world: World, addresses: list[str],
    ) -> None:
        """M4d: every address must be public, not one of them."""
        world.names.answers[HOST] = [addresses]
        assert await _fetch() is NotAClient.INTERNAL_ADDRESS

    async def test_the_pair_a_public_address_goes_on(self, world: World) -> None:
        """The pair: a public address passes the rule and reaches the
        transport -- the tripwire's -- so the refusals above are the
        rule's."""
        world.names.answers[HOST] = [["8.8.8.8"]]
        with pytest.raises(RuntimeError, match="network tripwire"):
            await _fetch()
