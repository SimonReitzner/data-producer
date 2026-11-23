"""Verify Schema Registry client authentication over HTTPS."""

import json
import ssl
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from data_producer.schema import Registry


def run_openssl(*args: str) -> None:
    subprocess.run(
        ["openssl", *args], check=True, capture_output=True, text=True
    )


def sign_certificate(directory: Path, name: str, *, is_server: bool = False) -> None:
    run_openssl(
        "req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", str(directory / f"{name}.key"),
        "-out", str(directory / f"{name}.csr"),
        "-subj", f"/CN={'localhost' if is_server else name}",
    )
    extensions = directory / f"{name}.ext"
    extensions.write_text(
        "subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n"
        if is_server else "extendedKeyUsage=clientAuth\n",
        encoding="utf-8",
    )
    run_openssl(
        "x509", "-req", "-in", str(directory / f"{name}.csr"),
        "-CA", str(directory / "ca.pem"),
        "-CAkey", str(directory / "ca.key"),
        "-CAcreateserial", "-out", str(directory / f"{name}.pem"),
        "-days", "1", "-sha256", "-extfile", str(extensions),
    )


@pytest.mark.integration
def test_schema_registry_requires_and_accepts_client_certificate(tmp_path, monkeypatch):
    run_openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-keyout", str(tmp_path / "ca.key"),
        "-out", str(tmp_path / "ca.pem"),
        "-subj", "/CN=Data Producer Test CA",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
    )
    sign_certificate(tmp_path, "server", is_server=True)
    sign_certificate(tmp_path, "client")

    peers = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/subjects/secure-value/versions/latest":
                self.send_error(404)
                return
            peers.append(self.connection.getpeercert())
            body = json.dumps(
                {
                    "id": 42,
                    "schema": json.dumps({"type": "record", "name": "Secure", "fields": []}),
                }
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(str(tmp_path / "server.pem"), str(tmp_path / "server.key"))
    context.load_verify_locations(cafile=str(tmp_path / "ca.pem"))
    context.verify_mode = ssl.CERT_REQUIRED
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        monkeypatch.setenv(
            "SCHEMA_REGISTRY_SSL_CERTIFICATE_LOCATION", str(tmp_path / "client.pem")
        )
        monkeypatch.setenv(
            "SCHEMA_REGISTRY_SSL_KEY_LOCATION", str(tmp_path / "client.key")
        )
        monkeypatch.setenv("SCHEMA_REGISTRY_SSL_CA_LOCATION", str(tmp_path / "ca.pem"))
        url = f"https://localhost:{server.server_port}"
        loaded = Registry(url).load("secure-value")
        assert loaded.schema_id == 42
        assert len(peers) == 1
        assert peers[0]["subject"][0][0] == ("commonName", "client")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
