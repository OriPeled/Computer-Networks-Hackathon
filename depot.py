import json
import time
import urllib.error, urllib.request, urllib.parse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import socket
import threading
import queue
import select
import os

from protocol import (
    UDP_PORT,
    RESULT_GRANTED,
    RESULT_DENIED,
    RESULT_UNAVAILABLE,
    recv_petition, pack_verdict, pack_offer
)

OVERSEER_IP = "172.30.0.1"
OVERSEER_URL = os.environ.get("OVERSEER_URL", "http://172.30.0.1:8000/adjudicate")
#OVERSEER_URL = "http://172.30.0.1:8000/adjudicate"
DEPOT_NAME = "OfficeDepot"
# Fake rival configuration
RIVAL_TIMEOUT = 30.0
FAKE_RIVAL_NAME = "LazyCitizen"
WORST_PETITION_FILE = "worst-petition.txt"
TCP_TIMEOUT = 10.0
# don't sleep longer than terminals wanna wait
OVERSEER_TIMEOUT = 10.0
MAX_OVERSEER_TOTAL = 25.0
MAX_OVERSEER_ATTEMPTS = 3
# HTTP status codes
PERMANENT_REDIRECT = 308
TOO_MANY_REQUESTS = 429
INTERNAL_SERVER_ERROR = 500
BAD_GATEWAY = 502
SERVICE_UNAVAILABLE = 503
GATEWAY_TIMEOUT = 504


def parse_retry_after(value):
    """Parse HTTP Retry-After header (seconds or HTTP-date) into delay in seconds."""
    if not value:
        return None
    try:
        return max(0.0, float(value.strip()))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None

def extract_error_message(http_err):
    """Read {"error": "..."} from an HTTPError body if present."""
    try:
        raw = http_err.read().decode("utf-8", errors="replace")
        data = json.loads(raw)
        if isinstance(data, dict) and "error" in data:
            return str(data["error"])
        return raw.strip()
    except Exception:
        return str(http_err)

def get_local_ip():
    """Find the container's outbound IPv4 address (falls back to 0.0.0.0)."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((OVERSEER_IP, 8000))
            return s.getsockname()[0]
    except OSError:
        return "0.0.0.0"


def broadcast_offers(tcp_port, depot_name, stop_event):
    packet = pack_offer(tcp_port, depot_name)

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

        while not stop_event.is_set():
            try:
                sock.sendto(packet, ("255.255.255.255", UDP_PORT))
            except OSError as e:
                print(f"Broadcast error: {e}")

            stop_event.wait(1.0)


def handle_terminal(conn, addr, pending_queue):
    try:
        # not waiting for a stalled client
        conn.settimeout(TCP_TIMEOUT)
        citizen_name, petition_text = recv_petition(conn)
        conn.settimeout(None)  # wait while pairing/judging

        print(f"Petition from {citizen_name} ({addr[0]}): {petition_text}")
        pending_queue.put((conn, citizen_name, petition_text))
    except (OSError, ValueError) as e:
        print(f"Invalid or dropped connection from {addr}: {e}")
        conn.close()

def accept_terminals(tcp_sock, pending_queue, stop_event):
    while not stop_event.is_set():
        try:
            conn, addr = tcp_sock.accept()
        except OSError as e:
            if stop_event.is_set():
                break
            print(f"Accept error: {e}")
            stop_event.wait(0.1)  # avoids busy-waiting if an error repeats
            continue

        t = threading.Thread(
            target=handle_terminal,
            args=(conn, addr, pending_queue),
            daemon=True,
        )
        t.start()


def is_socket_alive(conn):
    """Return False if the Terminal already closed or reset the TCP connection."""
    try:
        readable, _, _ = select.select([conn], [], [], 0)
        if readable:
            return conn.recv(1, socket.MSG_PEEK) != b""
        return True
    except OSError:
        return False
def create_fake_rival():
    """Create a fake rival using the worst petition file."""

    file_path = os.path.join(
        os.path.dirname(os.path.abspath(__file__)),
        WORST_PETITION_FILE
    )

    with open(file_path, "r", encoding="utf-8") as file:
        petition_text = file.read().strip()

    if not 1 <= len(petition_text.encode("utf-8")) <= 1024:
        raise ValueError("Invalid fake rival petition length")

    return None, FAKE_RIVAL_NAME, petition_text

def pair_petitions(pending_queue, stop_event):
    """Pair real citizens or create a fake rival after a timeout."""

    waiting = None
    deadline = None

    while not stop_event.is_set():
        try:
            if waiting is None:
                item = pending_queue.get(timeout=1.0)
            else:
                remaining = max(0, deadline - time.monotonic())
                item = pending_queue.get(timeout=remaining)

        except queue.Empty:
            if waiting is None:
                continue

            if is_socket_alive(waiting[0]):
                try:
                    fake_rival = create_fake_rival()

                    print(f"Creating fake rival for {waiting[1]}")

                    threading.Thread(
                        target=adjudicate_pair,
                        args=(waiting, fake_rival, stop_event),
                        daemon=True
                    ).start()

                except (OSError, ValueError) as e:
                    print(f"Failed to create fake rival: {e}")
                    send_and_close(
                        waiting[0],
                        pack_verdict(
                            RESULT_UNAVAILABLE,
                            FAKE_RIVAL_NAME,
                            "Fake rival unavailable."
                        ),
                        waiting[1]
                    )
            else:
                waiting[0].close()

            waiting = None
            deadline = None
            continue

        if not is_socket_alive(item[0]):
            item[0].close()
            continue

        if waiting is not None and not is_socket_alive(waiting[0]):
            waiting[0].close()
            waiting = None
            deadline = None

        if waiting is None:
            waiting = item
            deadline = time.monotonic() + RIVAL_TIMEOUT
            print(f"Waiting for a rival for {item[1]}")

        else:
            first, second = waiting, item
            waiting = None
            deadline = None

            threading.Thread(
                target=adjudicate_pair,
                args=(first, second, stop_event),
                daemon=True
            ).start()

def adjudicate_pair(first, second, stop_event):
    conn0, name0, text0 = first
    conn1, name1, text1 = second

    try:
        winner, rationale = judge(name0, text0, name1, text1, stop_event)
        res0 = RESULT_GRANTED if winner == 0 else RESULT_DENIED
        res1 = RESULT_GRANTED if winner == 1 else RESULT_DENIED
        winner_name = name0 if winner == 0 else name1
        print(f"Verdict ({name0} vs {name1}): GRANTED to {winner_name}")
    except Exception as e:
        print(f"Overseer error for ({name0}, {name1}): {e}")
        res0 = RESULT_UNAVAILABLE
        res1 = RESULT_UNAVAILABLE
        rationale = "Overseer unavailable."

    pkt0 = pack_verdict(res0, name1, rationale)
    pkt1 = pack_verdict(res1, name0, rationale)

    send_and_close(conn0, pkt0, name0)
    send_and_close(conn1, pkt1, name1)


def wait_before_retry(delay, deadline, stop_event, err):
    """Sleep up to delay if within deadline; raise err if out of time or shutting down."""
    remaining = deadline - time.monotonic()
    if delay >= remaining:
        raise err
    if stop_event.wait(delay):
        raise RuntimeError(f"{DEPOT_NAME} shutting down")

def http_error_handler(err, url, attempt, deadline, stop_event):
    """Inspect HTTPError, wait/redirect if retryable, and return (next_url, last_err)."""
    err_msg = extract_error_message(err)
    retry_after = parse_retry_after(err.headers.get("Retry-After"))
    location = err.headers.get("Location")
    print(
        f"Overseer HTTP {err.code} (attempt {attempt + 1}/{MAX_OVERSEER_ATTEMPTS}): "
        f"{err_msg} | headers={dict(err.headers)}"
    )
    last_err = RuntimeError(f"HTTP {err.code}: {err_msg}")

    if err.code == PERMANENT_REDIRECT and location:
        return urllib.parse.urljoin(url, location), last_err

    if (err.code in (TOO_MANY_REQUESTS, INTERNAL_SERVER_ERROR, BAD_GATEWAY, SERVICE_UNAVAILABLE, GATEWAY_TIMEOUT)
            and attempt + 1 < MAX_OVERSEER_ATTEMPTS):
        delay = retry_after if retry_after is not None else float(2 ** attempt)
        wait_before_retry(delay, deadline, stop_event, last_err)
        return url, last_err

    raise last_err

def url_error_handler(err, attempt, deadline, stop_event):
    """Log network/timeout error, back off if retries remain, and return last_err."""
    print(f"Overseer network error (attempt {attempt + 1}/{MAX_OVERSEER_ATTEMPTS}): {err}")
    if attempt + 1 < MAX_OVERSEER_ATTEMPTS:
        wait_before_retry(float(2 ** attempt), deadline, stop_event, err)
        return err
    raise err

def judge(name0, petition0, name1, petition1, stop_event):
    url = OVERSEER_URL
    deadline = time.monotonic() + MAX_OVERSEER_TOTAL
    body = json.dumps({
        "petitions": [
            {"citizen": name0, "text": petition0},
            {"citizen": name1, "text": petition1},
        ]
    }).encode()

    last_err = None

    for attempt in range(MAX_OVERSEER_ATTEMPTS):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break

        req = urllib.request.Request(url, body, {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=min(OVERSEER_TIMEOUT, remaining)) as resp:
                verdict = json.load(resp)

            winner = verdict["winner"]
            rationale = verdict["rationale"]
            if winner not in (0, 1) or not isinstance(rationale, str):
                raise ValueError(f"Unexpected Overseer response: {verdict}")

            rationale_bytes = rationale.encode("utf-8")[:65535]     # prevent pack_verdict from crashing
            return winner, rationale_bytes.decode("utf-8", errors="ignore")

        except urllib.error.HTTPError as e:
            url, last_err = http_error_handler(e, url, attempt, deadline, stop_event)

        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last_err = url_error_handler(e, attempt, deadline, stop_event)

    raise last_err or RuntimeError("Overseer request failed")

def send_and_close(conn, packet, citizen_name):
    """Send a verdict and close the TCP connection."""

    # A fake rival has no TCP connection.
    if conn is None:
        return

    try:
        conn.settimeout(TCP_TIMEOUT)    # if client stalled kill its thread
        conn.sendall(packet)
    except OSError as e:
        print(f"Failed to send verdict to {citizen_name}: {e}")
    finally:
        conn.close()


def startup():
    print(f"Using Overseer: {OVERSEER_URL}")

    pending_queue = queue.Queue()
    stop_event = threading.Event()

    tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    tcp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    tcp_sock.bind(("", 0))
    tcp_sock.listen()
    tcp_port = tcp_sock.getsockname()[1]

    print(f"{DEPOT_NAME} started, listening on IP address {get_local_ip()} (TCP port {tcp_port})")

    threading.Thread(
        target=broadcast_offers,
        args=(tcp_port, DEPOT_NAME, stop_event),
        daemon=True,
    ).start()

    threading.Thread(
        target=pair_petitions,
        args=(pending_queue, stop_event),
        daemon=True,
    ).start()

    try:
        accept_terminals(tcp_sock, pending_queue, stop_event)
    finally:
        stop_event.set()
        tcp_sock.close()


if __name__ == '__main__':
    try:
        startup()
    except KeyboardInterrupt:
        print(f"\n{DEPOT_NAME} shutting down.")