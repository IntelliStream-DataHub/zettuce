#!/usr/bin/env python3
"""
Generate ephemeral self-signed X.509 certificates for Zettuce TLS/mTLS tests.

Outputs into <out_dir>:
  - ca.crt, ca.key          (trusted test CA)
  - server.crt, server.key  (signed by ca, SAN=IP:127.0.0.1,DNS:localhost, PKCS#8 key)
  - client.crt, client.key  (signed by ca, CN=zettuce-client, PKCS#8 key)
  - other_ca.crt            (unrelated CA for negative trust tests)
"""

from __future__ import annotations

import os
import subprocess
import sys


def _run(cmd: list[str]) -> None:
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"openssl failed ({res.returncode}): {' '.join(cmd)}\n{res.stderr}")


def generate_certs(out_dir: str) -> dict[str, str]:
    os.makedirs(out_dir, exist_ok=True)
    ca_key = os.path.join(out_dir, "ca.key")
    ca_crt = os.path.join(out_dir, "ca.crt")
    srv_key = os.path.join(out_dir, "server.key")
    srv_csr = os.path.join(out_dir, "server.csr")
    srv_crt = os.path.join(out_dir, "server.crt")
    srv_ext = os.path.join(out_dir, "server.ext")
    cli_key = os.path.join(out_dir, "client.key")
    cli_csr = os.path.join(out_dir, "client.csr")
    cli_crt = os.path.join(out_dir, "client.crt")
    cli_ext = os.path.join(out_dir, "client.ext")
    other_ca_key = os.path.join(out_dir, "other_ca.key")
    other_ca_crt = os.path.join(out_dir, "other_ca.crt")

    # Trusted CA (ECDSA P-256 for fast generation)
    _run(["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", ca_key])
    _run([
        "openssl", "req", "-x509", "-new", "-nodes",
        "-key", ca_key, "-sha256", "-days", "2",
        "-subj", "/CN=ZettuceTestCA",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-out", ca_crt,
    ])

    # Unrelated CA (negative test)
    _run(["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", other_ca_key])
    _run([
        "openssl", "req", "-x509", "-new", "-nodes",
        "-key", other_ca_key, "-sha256", "-days", "2",
        "-subj", "/CN=ZettuceUntrustedCA",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-out", other_ca_crt,
    ])

    # Server key (PKCS#8 so both OpenSSL and Java KeyFactory load it directly)
    _run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", srv_key])
    _run([
        "openssl", "req", "-new", "-key", srv_key,
        "-subj", "/CN=localhost", "-out", srv_csr,
    ])
    with open(srv_ext, "w", encoding="utf-8") as f:
        f.write(
            "basicConstraints=CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectAltName=IP:127.0.0.1,DNS:localhost\n"
        )
    _run([
        "openssl", "x509", "-req", "-in", srv_csr,
        "-CA", ca_crt, "-CAkey", ca_key, "-CAcreateserial",
        "-out", srv_crt, "-days", "2", "-sha256", "-extfile", srv_ext,
    ])

    # Client key (PKCS#8 for mTLS)
    _run(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", cli_key])
    _run([
        "openssl", "req", "-new", "-key", cli_key,
        "-subj", "/CN=zettuce-client", "-out", cli_csr,
    ])
    with open(cli_ext, "w", encoding="utf-8") as f:
        f.write(
            "basicConstraints=CA:FALSE\n"
            "keyUsage=critical,digitalSignature\n"
            "extendedKeyUsage=clientAuth\n"
        )
    _run([
        "openssl", "x509", "-req", "-in", cli_csr,
        "-CA", ca_crt, "-CAkey", ca_key, "-CAcreateserial",
        "-out", cli_crt, "-days", "2", "-sha256", "-extfile", cli_ext,
    ])

    return {
        "ca_cert": ca_crt,
        "ca_key": ca_key,
        "server_cert": srv_crt,
        "server_key": srv_key,
        "client_cert": cli_crt,
        "client_key": cli_key,
        "other_ca_cert": other_ca_crt,
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(f"Usage: {sys.argv[0]} <out_dir>", file=sys.stderr)
        sys.exit(2)
    generate_certs(sys.argv[1])
