"""The miner checks every server certificate against the system's CA certificates."""

import asyncio
import ssl
import subprocess
import sys

import pytest
import truststore

from src import __main__ as entry
from tests.test_helper_ca_file import (
    ROOT,
    needs_openssl,
    private_ca_chain,
    self_signed,
    tls_instance,
)


CLIENT = """
import asyncio, sys
from src.__main__ import trust_system_certificates
trust_system_certificates()
import aiohttp

async def main():
    async with aiohttp.ClientSession() as session:
        for _ in range(2):
            try:
                async with session.post(sys.argv[1], headers={"Connection": "close"}) as response:
                    print(response.status)
            except aiohttp.ClientConnectorCertificateError as error:
                print(error.certificate_error.verify_message)

asyncio.run(main())
"""


async def _answers(url: str, ca_file) -> list[str]:
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-c", CLIENT, url, cwd=ROOT, stdout=subprocess.PIPE,
        env={"PATH": "", "PYTHONPATH": ":".join(sys.path), "SSL_CERT_FILE": str(ca_file)})
    output, _ = await process.communicate()
    assert process.returncode == 0
    return output.decode().splitlines()


@pytest.mark.skipif(sys.platform != "linux", reason="SSL_CERT_FILE names the system's CA file on Linux")
@needs_openssl
@pytest.mark.asyncio
async def test_only_a_trusted_certificate_for_the_right_host_is_accepted(tmp_path):
    ca, cert, key = private_ca_chain(tmp_path)
    other, other_key = self_signed(tmp_path, "other", san="DNS:other.example.test")
    async with tls_instance(cert, key) as server:
        url = f"{server.url}/api/helper/connect"
        assert await _answers(url, ca) == ["200", "200"]
        (untrusted, again) = await _answers(url, other)
        assert "unable to get local issuer certificate" in untrusted and again == untrusted
    async with tls_instance(other, other_key) as server:
        (wrong_host, again) = await _answers(f"{server.url}/api/helper/connect", other)
        assert "IP address mismatch" in wrong_host and again == wrong_host


@pytest.mark.parametrize(("platform", "ca_file", "through_truststore"), [
    ("linux", "/etc/ssl/cert.pem", False),
    ("linux", None, True),  # truststore also looks in places OpenSSL does not know
    ("win32", None, True),
    ("darwin", "/etc/ssl/cert.pem", True),
])
def test_truststore_is_used_where_openssl_does_not_know_the_system_store(
        monkeypatch, platform, ca_file, through_truststore):
    calls = []
    monkeypatch.setattr(sys, "platform", platform)
    monkeypatch.setattr(ssl, "get_default_verify_paths", lambda: ssl.DefaultVerifyPaths(ca_file, None, "", "", "", ""))
    monkeypatch.setattr(truststore, "inject_into_ssl", lambda: calls.append(True))
    entry.trust_system_certificates()
    assert bool(calls) is through_truststore
