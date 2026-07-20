"""
Real FTPS connection to Krystal — FTP over explicit TLS, confirmed supported
on port 21 with your existing cPanel FTP account (Krystal's own docs: "FTP/S
is explicit SSL/TLS FTP and can be accessed on port 21"). Same credentials as
krystal_client.py, same .env file — only the protocol changes.

Unlike the local FTPS testing (ftps_client.py), which used a self-signed cert
and had verification deliberately disabled, this uses REAL certificate
verification by default — Krystal should be presenting a legitimate
Let's Encrypt certificate, and there's no good reason to skip checking it on
a real server carrying real order data.

KNOWN GOTCHA: Krystal's own knowledge base has an article literally called
"Cannot Verify Server Identity" SSL error — on shared hosting the certificate
sometimes covers the *server's* hostname rather than your own domain, which
can fail strict hostname verification even though the cert itself is
legitimate. If you hit that specific error, see KRYSTAL_TLS_CHECK_HOSTNAME
below rather than disabling verification entirely.

Setup: same .env as krystal_client.py — KRYSTAL_HOST/PORT/USERNAME/PASSWORD/
REMOTE_ROOT. Port should stay 21.

Run:
    python3 krystal_ftps_client.py
"""

import os
import socket
import ssl
from ftplib import FTP_TLS, error_perm, all_errors
from dotenv import load_dotenv

load_dotenv()

HOST = os.environ.get("KRYSTAL_HOST")
PORT = int(os.environ.get("KRYSTAL_PORT", 21))
USERNAME = os.environ.get("KRYSTAL_USERNAME")
PASSWORD = os.environ.get("KRYSTAL_PASSWORD")
REMOTE_ROOT = os.environ.get("KRYSTAL_REMOTE_ROOT", "/order_exports")
LOCAL_CACHE = "krystal_ftps_downloads"

# Only set this to "false" in .env if you hit the specific "Cannot Verify
# Server Identity" error from Krystal's own KB and have confirmed via their
# support that it's the known shared-hosting hostname mismatch, not a real
# problem. Don't disable this pre-emptively "just to make it work."
CHECK_HOSTNAME = os.environ.get("KRYSTAL_TLS_CHECK_HOSTNAME", "true").lower() != "false"


class FTPConnectionError(Exception):
    pass


def _check_config():
    missing = [k for k, v in [("KRYSTAL_HOST", HOST), ("KRYSTAL_USERNAME", USERNAME), ("KRYSTAL_PASSWORD", PASSWORD)] if not v]
    if missing:
        raise FTPConnectionError(f"Missing config: {', '.join(missing)}. Check your .env file.")


def connect(timeout=10):
    _check_config()
    try:
        ctx = ssl.create_default_context()
        if not CHECK_HOSTNAME:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            print("    ⚠ TLS hostname verification is DISABLED (KRYSTAL_TLS_CHECK_HOSTNAME=false in .env)")

        ftp = FTP_TLS(context=ctx)
        ftp.connect(HOST, PORT, timeout=timeout)
        ftp.login(USERNAME, PASSWORD)
        ftp.prot_p()  # encrypt the data channel too, not just login — same
                       # mistake class we deliberately tested against locally
        return ftp
    except error_perm as e:
        raise FTPConnectionError(f"authentication failed: {e}")
    except socket.timeout:
        raise FTPConnectionError(f"connection timed out after {timeout}s")
    except ConnectionRefusedError:
        raise FTPConnectionError(f"connection refused on port {PORT} — confirm Krystal's FTPS port (should be 21, per their docs)")
    except socket.gaierror as e:
        raise FTPConnectionError(f"couldn't resolve KRYSTAL_HOST: {e}")
    except ssl.SSLCertVerificationError as e:
        raise FTPConnectionError(
            f"TLS certificate verification failed: {e}\n"
            f"    This may be Krystal's known 'Cannot Verify Server Identity' issue (shared hosting "
            f"cert covering the server's hostname, not yours). Check their KB article of that exact "
            f"name before disabling verification."
        )
    except ssl.SSLError as e:
        raise FTPConnectionError(f"TLS handshake failed: {e}")
    except all_errors as e:
        raise FTPConnectionError(f"connection failed: {e}")


def list_remote_files(ftp, remote_dir):
    """Identical logic to krystal_client.py's version — MLSD-based, no
    heuristics, proven against the real server's response shape."""
    files = []
    try:
        ftp.cwd(remote_dir)
    except error_perm as e:
        print(f"    ⚠ couldn't change to directory {remote_dir!r}: {e}")
        return files

    normalized_dir = remote_dir.rstrip("/")
    try:
        entries = list(ftp.mlsd())
    except all_errors as e:
        print(f"    ⚠ MLSD failed for {remote_dir!r}: {e}")
        return files

    for name, facts in entries:
        if name in (".", ".."):
            continue
        full_path = f"{normalized_dir}/{name}" if normalized_dir else f"/{name}"
        entry_type = facts.get("type")
        if entry_type == "file":
            if name.startswith("."):
                continue
            files.append(full_path)
        elif entry_type == "dir":
            files.extend(list_remote_files(ftp, full_path))
    return files


def download_file(ftp, remote_path):
    os.makedirs(LOCAL_CACHE, exist_ok=True)
    local_path = os.path.join(LOCAL_CACHE, remote_path.replace("/", "_").lstrip("_"))
    try:
        with open(local_path, "wb") as f:
            ftp.retrbinary(f"RETR {remote_path}", f.write)
        return local_path
    except all_errors as e:
        if os.path.exists(local_path):
            os.remove(local_path)
        raise FTPConnectionError(f"transfer failed for {remote_path}: {e}")


def fetch_new_files(remote_root, processed_remote_paths, timeout=10):
    ftp = connect(timeout=timeout)
    try:
        all_remote = list_remote_files(ftp, remote_root)
        new_remote = [p for p in all_remote if p not in processed_remote_paths]

        local_paths, ok_remote_paths = [], []
        for remote_path in new_remote:
            try:
                local_path = download_file(ftp, remote_path)
                local_paths.append(local_path)
                ok_remote_paths.append(remote_path)
            except FTPConnectionError as e:
                print(f"    ⚠ download failed for {remote_path}, will retry next cycle: {e}")
        return local_paths, ok_remote_paths
    finally:
        try:
            ftp.quit()
        except all_errors:
            ftp.close()


if __name__ == "__main__":
    print(f"Connecting to {HOST or '(not set — check .env)'} via FTPS (explicit TLS) on port {PORT} ...")
    try:
        ftp = connect()
        print("✅ Connected, TLS handshake OK, authenticated.")
        print(f"Listing {REMOTE_ROOT} ...")
        files = list_remote_files(ftp, REMOTE_ROOT)
        if not files:
            print(f"⚠ No files found in {REMOTE_ROOT}.")
        else:
            print(f"Found {len(files)} file(s):")
            for f in files:
                print(f"  {f}")
            print(f"\nDownloading first one as a test: {files[0]}")
            local = download_file(ftp, files[0])
            print(f"✅ Downloaded (encrypted transfer) to {local}")
        ftp.quit()
    except FTPConnectionError as e:
        print(f"❌ {e}")
