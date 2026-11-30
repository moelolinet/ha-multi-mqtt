"""Certificate helpers: validation and on-disk bundles for paho.

Certificates are pasted into the UI (or uploaded) and stored in the config
entry as PEM text.  paho wants file names, so the hub materialises the PEM
text into short-lived private files with mode ``0600`` and removes them when
the client goes away.  Nothing ever logs the content of a key.
"""

from __future__ import annotations

import contextlib
import os
import ssl
import stat
import tempfile
from dataclasses import dataclass

from homeassistant.exceptions import HomeAssistantError

CONF_CA_CERT = "ca_cert"
CONF_CLIENT_CERT = "client_cert"
CONF_CLIENT_KEY = "client_key"


def _is_pem(text: str, marker: str) -> bool:
    """Return True when *text* holds a PEM block delimited by *marker*.

    A plain substring check is enough here: the real structural check happens
    when the blob is handed to OpenSSL below.
    """
    return f"-----{marker}-----" in text


def validate_ca_certificate(text: str) -> None:
    """Raise :class:`ValueError` when *text* is not usable as a CA bundle.

    The blob is written to a private temporary file and loaded with OpenSSL;
    that catches malformed PEM, empty files and binary garbage the same way
    regardless of the ``cryptography`` package being installed.
    """
    if not text.strip():
        raise ValueError("empty certificate")
    if not _is_pem(text, "BEGIN CERTIFICATE"):
        raise ValueError("not a PEM certificate")
    fd, path = tempfile.mkstemp(prefix="mm_ca_")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        try:
            context.load_verify_locations(cafile=path)
        except ssl.SSLError as err:
            raise ValueError(f"invalid CA certificate: {err}") from err
    finally:
        with contextlib.suppress(OSError):
            os.unlink(path)


def validate_client_certificate_pair(cert_text: str, key_text: str) -> None:
    """Raise :class:`ValueError` when the client certificate/key pair is bad.

    Both blobs are written next to each other and loaded through
    :meth:`ssl.SSLContext.load_cert_chain`, which fails when the key does not
    belong to the certificate, when the key is encrypted (no passphrase is
    supported by the UI) or when either blob is malformed.
    """
    if not cert_text.strip() or not key_text.strip():
        raise ValueError("empty certificate or key")
    if not _is_pem(cert_text, "BEGIN CERTIFICATE"):
        raise ValueError("client certificate is not PEM")
    looks_like_key = (
        _is_pem(key_text, "BEGIN RSA PRIVATE KEY")
        or _is_pem(key_text, "BEGIN PRIVATE KEY")
        or _is_pem(key_text, "BEGIN EC PRIVATE KEY")
        or _is_pem(key_text, "BEGIN ENCRYPTED PRIVATE KEY")
    )
    if not looks_like_key:
        raise ValueError("client key is not a PEM private key")
    directory = tempfile.mkdtemp(prefix="mm_pair_")
    cert_path = os.path.join(directory, "client.pem")
    key_path = os.path.join(directory, "client.key")
    try:
        for path, blob in ((cert_path, cert_text), (key_path, key_text)):
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(blob)
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        try:
            context.load_cert_chain(certfile=cert_path, keyfile=key_path)
        except (ssl.SSLError, OSError) as err:
            raise ValueError(f"invalid client certificate pair: {err}") from err
    finally:
        for path in (cert_path, key_path):
            with contextlib.suppress(OSError):
                os.unlink(path)
        with contextlib.suppress(OSError):
            os.rmdir(directory)


class CertificateError(HomeAssistantError):
    """Raised when pasted TLS material cannot be written or loaded."""


@dataclass
class CertificateBundle:
    """Private temporary files holding one hub TLS material.

    :class:`MqttClient` creates an empty bundle and calls :meth:`add` for every
    PEM blob (``kind`` is ``ca``, ``cert`` or ``key``); the bundle picks a file
    name and file mode itself so the client never has to care about paths.
    """

    directory: str | None = None
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None

    def add(self, kind: str, text: str) -> None:
        """Write one PEM blob into the bundle, remembering its path."""
        if kind not in _KINDS:
            raise CertificateError(f"unknown certificate kind {kind!r}")
        if not text.strip():
            raise CertificateError(f"empty {kind} certificate material")
        if kind in ("ca", "cert") and not _is_pem(text, "BEGIN CERTIFICATE"):
            raise CertificateError(f"{kind} material is not a PEM certificate")
        if kind == "key" and not _looks_like_private_key(text):
            raise CertificateError("key material is not a PEM private key")
        self._ensure_directory()
        assert self.directory is not None
        name, private = _KINDS[kind]
        path = os.path.join(self.directory, name)
        try:
            _write_private(path, text)
        except OSError as err:
            raise CertificateError(f"cannot write {kind} material: {err}") from err
        if not private:
            validate_ca_certificate(text)
        if kind == "ca":
            self.ca_file = path
        elif kind == "cert":
            self.cert_file = path
        else:
            self.key_file = path

    @classmethod
    def from_config(cls, config: dict) -> CertificateBundle | None:
        """Return a bundle filled with the PEM blobs of *config* (or ``None``)."""
        bundle = cls()
        added = False
        for kind, key in (
            ("ca", CONF_CA_CERT),
            ("cert", CONF_CLIENT_CERT),
            ("key", CONF_CLIENT_KEY),
        ):
            value = config.get(key)
            if value:
                bundle.add(kind, str(value))
                added = True
        if not added:
            bundle.close()
            return None
        return bundle

    def _ensure_directory(self) -> None:
        """Create (once) the private directory backing this bundle."""
        if self.directory is None:
            self.directory = tempfile.mkdtemp(prefix="mm_hub_certs_")
            os.chmod(self.directory, stat.S_IRWXU)

    def close(self) -> None:
        """Remove the files (and directory) backing this bundle."""
        for path in (self.ca_file, self.cert_file, self.key_file):
            if path is not None:
                with contextlib.suppress(OSError):
                    os.unlink(path)
        self.ca_file = self.cert_file = self.key_file = None
        if self.directory is not None:
            with contextlib.suppress(OSError):
                os.rmdir(self.directory)
            self.directory = None

    # ``cleanup`` reads better at some call sites; keep both spellings.
    cleanup = close


_KINDS: dict[str, tuple[str, bool]] = {
    # kind -> (file name, is a private key)
    "ca": ("ca.pem", False),
    "cert": ("cert.pem", False),
    "key": ("client.key", True),
}


def _looks_like_private_key(text: str) -> bool:
    """Return True when *text* carries any of the usual PEM key headers."""
    return any(
        _is_pem(text, marker)
        for marker in (
            "BEGIN RSA PRIVATE KEY",
            "BEGIN PRIVATE KEY",
            "BEGIN EC PRIVATE KEY",
            "BEGIN ENCRYPTED PRIVATE KEY",
            "BEGIN DSA PRIVATE KEY",
        )
    )


def _write_private(path: str, text: str) -> None:
    """Write *text* to *path* with owner-only permissions."""
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
