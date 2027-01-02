
"""Binary protocol helpers for the Hackathon petition application.

Packets use fixed-width structs and network byte order ("!") throughout.
"""

import struct

# Protocol identification
MAGIC_COOKIE = 0xabcddcba

# Network configuration
UDP_PORT = 13137

# Message types
OFFER_TYPE = 0x2
PETITION_TYPE = 0x3
VERDICT_TYPE = 0x4

# Field size limits (in bytes)
NAME_SIZE = 32
MAX_PETITION_SIZE = 1024

# Verdict result codes
RESULT_GRANTED = 0x1
RESULT_DENIED = 0x0
RESULT_UNAVAILABLE = 0xF

# Binary packet formats
# Struct fields are encoded in network byte order (big-endian).
OFFER_FORMAT = "!IBH32s"
PETITION_FORMAT = "!IB32sH"
VERDICT_FORMAT = "!IBB32sH"

def pack_offer(tcp_port, depot_name):
    """Encode a Depot TCP port and name into an offer packet.

    Args:
        tcp_port: TCP port on which the Depot is listening.
        depot_name: Human-readable Depot name.

    Returns:
        bytes: The encoded offer packet.
    """

    name_bytes = encode_name(depot_name)

    return struct.pack(
        OFFER_FORMAT,
        MAGIC_COOKIE,
        OFFER_TYPE,
        tcp_port,
        name_bytes
    )


def unpack_offer(data):
    """Decode and validate an offer packet.

    Args:
        data: Raw UDP payload containing an offer.

    Returns:
        tuple[int, str]: The advertised TCP port and Depot name.

    Raises:
        ValueError: If the packet size, cookie, or message type is invalid.
    """

    if len(data) != struct.calcsize(OFFER_FORMAT):
        raise ValueError("Invalid offer packet size")

    cookie, msg_type, tcp_port, name_bytes = struct.unpack(
        OFFER_FORMAT, data
    )

    if cookie != MAGIC_COOKIE:
        raise ValueError("Invalid magic cookie")

    if msg_type != OFFER_TYPE:
        raise ValueError("Invalid message type")

    depot_name = name_bytes.rstrip(b"\x00").decode("utf-8")

    return tcp_port, depot_name


def pack_petition(citizen_name, petition_text):
    """Encode a citizen petition into a binary packet.

    Args:
        citizen_name: Name of the petitioning citizen.
        petition_text: Petition text to encode.

    Returns:
        bytes: The encoded petition packet.

    Raises:
        ValueError: If the petition is outside the permitted byte length.
    """

    name_bytes = encode_name(citizen_name)
    text_bytes = petition_text.encode("utf-8")

    if not 1 <= len(text_bytes) <= MAX_PETITION_SIZE:
        raise ValueError("Invalid petition length")

    header = struct.pack(
        PETITION_FORMAT,
        MAGIC_COOKIE,
        PETITION_TYPE,
        name_bytes,
        len(text_bytes)
    )

    return header + text_bytes


def unpack_petition(data):
    """Decode and validate a petition packet.

    Args:
        data: Raw TCP data containing one complete petition.

    Returns:
        tuple[str, str]: The citizen name and petition text.

    Raises:
        ValueError: If the packet is malformed or has inconsistent lengths.
    """

    header_size = struct.calcsize(PETITION_FORMAT)

    if len(data) < header_size:
        raise ValueError("Invalid petition header size")

    cookie, msg_type, name_bytes, text_length = struct.unpack(
        PETITION_FORMAT, data[:header_size]
    )

    if cookie != MAGIC_COOKIE:
        raise ValueError("Invalid magic cookie")

    if msg_type != PETITION_TYPE:
        raise ValueError("Invalid message type")

    if not 1 <= text_length <= MAX_PETITION_SIZE:
        raise ValueError("Invalid petition length")

    text_bytes = data[header_size:]

    if len(text_bytes) != text_length:
        raise ValueError("Petition length mismatch")

    citizen_name = name_bytes.rstrip(b"\x00").decode("utf-8")
    petition_text = text_bytes.decode("utf-8")

    return citizen_name, petition_text


def pack_verdict(result, rival_name, rationale):
    """Encode a verdict into a binary packet.

    Args:
        result: Granted, denied, or unavailable result code.
        rival_name: Name of the rival citizen or fake rival.
        rationale: Overseer rationale text.

    Returns:
        bytes: The encoded verdict packet.

    Raises:
        ValueError: If the result or rationale length is invalid.
    """

    if result not in (RESULT_GRANTED, RESULT_DENIED,
                      RESULT_UNAVAILABLE):
        raise ValueError("Invalid verdict result")

    name_bytes = encode_name(rival_name)
    rationale_bytes = rationale.encode("utf-8")

    if len(rationale_bytes) > 65535:
        raise ValueError("Rationale is too long")

    header = struct.pack(
        VERDICT_FORMAT,
        MAGIC_COOKIE,
        VERDICT_TYPE,
        result,
        name_bytes,
        len(rationale_bytes)
    )

    return header + rationale_bytes


def unpack_verdict(data):
    """Decode and validate a verdict packet.

    Args:
        data: Raw TCP data containing one complete verdict.

    Returns:
        tuple[int, str, str]: Result code, rival name, and rationale.

    Raises:
        ValueError: If the packet is malformed or has inconsistent lengths.
    """

    header_size = struct.calcsize(VERDICT_FORMAT)

    if len(data) < header_size:
        raise ValueError("Invalid verdict header size")

    cookie, msg_type, result, name_bytes, rationale_length = struct.unpack(
        VERDICT_FORMAT, data[:header_size]
    )

    if cookie != MAGIC_COOKIE:
        raise ValueError("Invalid magic cookie")

    if msg_type != VERDICT_TYPE:
        raise ValueError("Invalid message type")

    if result not in (RESULT_GRANTED, RESULT_DENIED,
                      RESULT_UNAVAILABLE):
        raise ValueError("Invalid verdict result")

    rationale_bytes = data[header_size:]

    if len(rationale_bytes) != rationale_length:
        raise ValueError("Rationale length mismatch")

    rival_name = name_bytes.rstrip(b"\x00").decode("utf-8")
    rationale = rationale_bytes.decode("utf-8")

    return result, rival_name, rationale


def recv_exact(sock, size):
    """Receive exactly ``size`` bytes from a TCP stream.

    TCP preserves byte order but not message boundaries, so the function loops
    until the requested number of bytes is received.

    Args:
        sock: Connected TCP socket.
        size: Exact number of bytes to receive.

    Returns:
        bytes: The requested bytes.

    Raises:
        ValueError: If ``size`` is negative.
        ConnectionError: If the peer closes before enough bytes arrive.
    """

    if size < 0:
        raise ValueError("Invalid receive size")

    data = bytearray()

    while len(data) < size:

        remaining = size - len(data)

        chunk = sock.recv(remaining)

        if not chunk:
            raise ConnectionError("Connection closed unexpectedly")

        data.extend(chunk)

    return bytes(data)


def recv_petition(sock):
    """Receive and decode one complete petition from a TCP stream.

    Args:
        sock: Connected TCP socket.

    Returns:
        tuple[str, str]: The citizen name and petition text.

    Raises:
        ConnectionError: If the peer closes before the packet is complete.
        ValueError: If the received packet is malformed.
    """

    header_size = struct.calcsize(PETITION_FORMAT)

    header = recv_exact(sock, header_size)

    cookie, msg_type, name_bytes, text_length = struct.unpack(
        PETITION_FORMAT, header
    )

    if cookie != MAGIC_COOKIE:
        raise ValueError("Invalid magic cookie")

    if msg_type != PETITION_TYPE:
        raise ValueError("Invalid message type")

    if not 1 <= text_length <= MAX_PETITION_SIZE:
        raise ValueError("Invalid petition length")

    payload = recv_exact(sock, text_length)

    return unpack_petition(header + payload)


def recv_verdict(sock):
    """Receive and decode one complete verdict from a TCP stream.

    Args:
        sock: Connected TCP socket.

    Returns:
        tuple[int, str, str]: Result code, rival name, and rationale.

    Raises:
        ConnectionError: If the peer closes before the packet is complete.
        ValueError: If the received packet is malformed.
    """

    header_size = struct.calcsize(VERDICT_FORMAT)

    header = recv_exact(sock, header_size)

    cookie, msg_type, result, name_bytes, rationale_length = struct.unpack(
        VERDICT_FORMAT, header
    )

    if cookie != MAGIC_COOKIE:
        raise ValueError("Invalid magic cookie")

    if msg_type != VERDICT_TYPE:
        raise ValueError("Invalid message type")

    if result not in (RESULT_GRANTED, RESULT_DENIED,
                      RESULT_UNAVAILABLE):
        raise ValueError("Invalid verdict result")

    payload = recv_exact(sock, rationale_length)

    return unpack_verdict(header + payload)


def encode_name(name):
    """Encode a name and truncate it without splitting a UTF-8 character.

    Args:
        name: Human-readable name to encode.

    Returns:
        bytes: UTF-8 bytes truncated to the protocol name limit.
    """

    name_bytes = name.encode("utf-8")

    truncated = name_bytes[:NAME_SIZE]

    return truncated.decode("utf-8", errors="ignore").encode("utf-8")
