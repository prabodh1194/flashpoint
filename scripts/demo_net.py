"""Network, HTTP, and terminal output helpers for the local e2e demo."""

import json
import os
import socket
import sys
import time
import urllib.error
import urllib.request
from typing import NoReturn

YELLOW = '\033[93m'
GREEN = '\033[92m'
RED = '\033[91m'
DIM = '\033[90m'
BOLD = '\033[1m'
RESET = '\033[0m'

CONNECT_TIMEOUT_S = 1
HTTP_TIMEOUT_S = 300
ERR_DETAIL_LEN = 500


def read_env(key: str, fallback: str) -> str:
    if key in os.environ:
        return os.environ[key]
    return fallback


def say(step: str, msg: str) -> None:
    print(f'\n{YELLOW}{BOLD}── {step}{RESET} {DIM}{msg}{RESET}')


def die(msg: str) -> NoReturn:
    print(f'{RED}error: {msg}{RESET}')
    sys.exit(1)


def warn(msg: str) -> None:
    print(f'{YELLOW}warning: {msg}{RESET}')


def ok(msg: str) -> None:
    print(f'{GREEN}ok: {msg}{RESET}')


def port_open(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(CONNECT_TIMEOUT_S)
        return sock.connect_ex((host, port)) == 0


def _poll_port(host: str, port: int, timeout_s: int) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if port_open(host, port):
            return True
        time.sleep(CONNECT_TIMEOUT_S)
    return False


def wait_port(port: int, timeout_s: int, host: str = '127.0.0.1') -> None:
    if not _poll_port(host, port, timeout_s):
        die(f'{host}:{port} did not come up within {timeout_s}s')


def _send_request(req: urllib.request.Request, url: str) -> dict:
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            return json.loads(resp.read() or b'{}')
    except urllib.error.HTTPError as exc:
        die(f'HTTP {exc.code} from {url}: {exc.read().decode()[:ERR_DETAIL_LEN]}')
    except urllib.error.URLError as exc:
        die(f'could not reach {url}: {exc.reason}')


def http_json(method: str, url: str, payload: bytes = b'') -> dict:
    data = payload if payload else None
    req = urllib.request.Request(
        url, data=data, method=method, headers={'Content-Type': 'application/json'}
    )
    return _send_request(req, url)
