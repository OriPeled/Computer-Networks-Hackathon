"""Terminal client for discovering a Depot and submitting petitions."""

import socket
from protocol import (
    UDP_PORT,
    RESULT_GRANTED,
    RESULT_DENIED,
    RESULT_UNAVAILABLE,
    unpack_offer,
    pack_petition,
    recv_verdict,
)

# Network timeout configuration (in seconds)
TCP_TIMEOUT = 10.0
VERDICT_TIMEOUT = 70.0


def get_petition_payload():
    """Prompt for valid petition details and return their encoded packet.

    Returns:
        bytes: A binary petition packet accepted by the protocol.
    """
    while True:
        name = input("Enter citizen name: ").strip()
        petition = input("Enter petition: ").strip()
        if not name or not petition:
            print("Both citizen name and petition are required.")
            continue
        try:
            return pack_petition(name, petition)
        except ValueError as e:
            print(f"Invalid input: {e}")

def look_for_depot():
    """Wait for and decode a UDP broadcast offer from a Depot.

    Returns:
        tuple[str, int]: Server IP address and advertised TCP port.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)

        # Bind to the local UDP discovery port to receive broadcast offers.
        sock.bind(("", UDP_PORT))
        print(f"Listening for UDP offers on port {UDP_PORT}...")

        while True:
            # UDP datagrams preserve packet boundaries, unlike TCP streams.
            data, (server_ip, _) = sock.recvfrom(4096)
            try:
                tcp_port, depot_name = unpack_offer(data)
            except ValueError:
                continue

            print(f"Received offer from {depot_name} at {server_ip}:{tcp_port}")
            return server_ip, tcp_port

def wait_for_verdict(server_ip, tcp_port, payload):
    """Send a petition over TCP and wait for one complete verdict.

    Args:
        server_ip: IP address advertised by the Depot.
        tcp_port: TCP port advertised by the Depot.
        payload: Encoded petition packet.

    Returns:
        tuple[int, str, str] | None: Decoded verdict, or ``None`` on failure.
    """
    try:
        with socket.create_connection((server_ip, tcp_port), TCP_TIMEOUT) as sock:
            sock.sendall(payload)
            sock.settimeout(VERDICT_TIMEOUT)
            return recv_verdict(sock)
    except (OSError, ValueError, EOFError) as e:
        print(f"Failed while waiting for verdict: {e}")
        return None

def print_verdict(result, rival_name, rationale):
    """Print a single verdict in the user-facing Terminal format.

    Args:
        result: Granted, denied, or unavailable result code.
        rival_name: Name of the petition's rival.
        rationale: Human-readable rationale.
    """
    if result == RESULT_GRANTED:
        print(f"GRANTED (against {rival_name})\nRationale: {rationale}")
    elif result == RESULT_DENIED:
        print(f"DENIED (against {rival_name})\nRationale: {rationale}")
    elif result == RESULT_UNAVAILABLE:
        print(f"UNAVAILABLE\nRationale: {rationale}")

def print_statistics(granted, denied, unavailable):
    """Display cumulative session statistics and win rate.

    Args:
        granted: Number of granted petitions.
        denied: Number of denied petitions.
        unavailable: Number of unavailable petitions.
    """

    total = granted + denied + unavailable
    decided = granted + denied

    # The win rate excludes unavailable verdicts from its denominator.
    win_rate = (granted / decided * 100) if decided > 0 else 0

    print("\n--- Session Statistics ---")
    print(f"Total petitions: {total}")
    print(f"Granted: {granted}")
    print(f"Denied: {denied}")
    print(f"Unavailable: {unavailable}")
    print(f"Win rate: {win_rate:.2f}%")
    print("--------------------------\n")

def startup():
    """Run the interactive Terminal loop until interrupted.

    Each iteration discovers a Depot, submits one petition, prints its verdict,
    and updates cumulative session statistics.
    """

    # Session statistics
    granted = 0
    denied = 0
    unavailable = 0

    while True:
        payload = get_petition_payload()
        print("Terminal started, listening for offers...")

        server_ip, tcp_port = look_for_depot()
        verdict = wait_for_verdict(server_ip, tcp_port, payload)

        if verdict is not None:
            print_verdict(*verdict)
            # Update session statistics
            result = verdict[0]

            if result == RESULT_GRANTED:
                granted += 1

            elif result == RESULT_DENIED:
                denied += 1

            elif result == RESULT_UNAVAILABLE:
                unavailable += 1

            print_statistics(granted, denied, unavailable)
if __name__ == '__main__':
    try:
        startup()
    except KeyboardInterrupt:
        print("\nTerminal shutting down.")