"""Generate the self-signed TLS material of the integration tests.

Run from the repository root:

    python tests/gen_cert.py

The certificate is throwaway test material for the TLS listener of the local
Mosquitto (see ``tests/tls/README.md``); it is valid for ten years and covers
``localhost``, ``127.0.0.1`` and ``::1``, so both the hostname-verified and the
``tls_insecure`` connection cases work.  Regenerate it before a release round.
"""

from __future__ import annotations

import datetime
import ipaddress
import pathlib

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

HERE = pathlib.Path(__file__).parent
TLS_DIR = HERE / "tls"


def main() -> None:
    """Write ``tests/tls/server.key`` and the PEM material for Mosquitto."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=3650))
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    x509.IPAddress(ipaddress.ip_address("::1")),
                ]
            ),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    TLS_DIR.mkdir(exist_ok=True)
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )
    (TLS_DIR / "server.crt").write_bytes(cert_pem)
    (TLS_DIR / "server.key").write_bytes(key_pem)
    (TLS_DIR / "server.pem").write_bytes(cert_pem + key_pem)
    print(f"wrote {TLS_DIR / 'server.crt'}, server.key and server.pem")


if __name__ == "__main__":
    main()
